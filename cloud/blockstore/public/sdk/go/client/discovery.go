package client

import (
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"time"

	protos "github.com/ydb-platform/nbs/cloud/blockstore/public/api/protos"
	"golang.org/x/net/context"
)

////////////////////////////////////////////////////////////////////////////////

// The balancing algorithm of the discovery client.
//
// Every request is executed within hardTimeout:
//
//  1. Discover: ask a balancer for up to `discoverInstancesLimit` instances.
//     By default it's the chosen balancer: if it fails (or none is chosen
//     yet), all balancers are pinged and the first one to answer is chosen
//     and asked. With UseRand2Balancing, two random balancers are pinged
//     instead, each within pingTimeout, and the less loaded one is asked; the
//     next discovery of the same request (a retry or the hedged shot) asks
//     the other one, then a new pair is picked. If a picked balancer fails,
//     the chosen balancer is used as above. Each discovery request to a
//     balancer is limited by softTimeout.
//     See "Choosing a balancer" below.
//
//  2. Main shot: try the instances in order until one succeeds or fails with
//     a non-retriable error. If they all fail with retriable errors, wait
//     retryDelay and go back to step 1. A discovery error ends the request.
//
//  3. Hedged shot: if there is no answer after softTimeout, discover again and
//     send the request to the first instance, in parallel with the main shot.
//     The first final result (success, non-retriable error or discovery
//     error) of the two shots wins and the other one is cancelled. A hedged
//     shot with nothing final to report just gives up.
//

////////////////////////////////////////////////////////////////////////////////

const (
	defaultDiscoverInstancesLimit = 3 // a reasonable default
	defaultHardTimeout            = 8 * time.Minute
	defaultSoftTimeout            = 15 * time.Second
	defaultRetryDelay             = 200 * time.Millisecond
	defaultPingTimeout            = time.Second
)

////////////////////////////////////////////////////////////////////////////////

type CreateClientFunc func(host string, port uint32) (ClientIface, error)

type DiscoveryClientOpts struct {
	Limit       uint32
	HardTimeout time.Duration
	SoftTimeout time.Duration
	RetryDelay  time.Duration

	// Choose a balancer for every request by "power of two choices": ping
	// two random balancers and ask the less loaded one. Otherwise the
	// balancer that answers a ping first is chosen and kept until it fails.
	UseRand2Balancing bool

	// Timeout of each ping in rand2 balancing. 1s by default.
	PingTimeout time.Duration
}

////////////////////////////////////////////////////////////////////////////////

func wrapError(err error) error {
	switch err {
	case context.Canceled:
		return &ClientError{
			Code:    E_CANCELLED,
			Message: "context canceled",
		}
	case context.DeadlineExceeded:
		return &ClientError{
			Code:    E_TIMEOUT,
			Message: "context deadline exceeded",
		}
	}
	return err
}

func orDefault[T comparable](value T, defaultValue T) T {
	var zero T
	if value == zero {
		return defaultValue
	}

	return value
}

////////////////////////////////////////////////////////////////////////////////

// balancerCache holds the chosen balancer.
type balancerCache struct {
	mutex    sync.Mutex
	balancer ClientIface
}

func (c *balancerCache) get() ClientIface {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	return c.balancer
}

// remember keeps the balancer, unless another one is already remembered.
func (c *balancerCache) remember(balancer ClientIface) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if c.balancer == nil {
		c.balancer = balancer
	}
}

// forget drops the balancer, unless another one has replaced it.
func (c *balancerCache) forget(balancer ClientIface) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if c.balancer == balancer {
		c.balancer = nil
	}
}

func (c *balancerCache) reset() {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	c.balancer = nil
}

////////////////////////////////////////////////////////////////////////////////

type instanceAddress = protos.TDiscoveredInstance

type discoveryClient struct {
	balancers              []ClientIface
	balancersMutex         sync.Mutex
	chosenBalancer         balancerCache
	clientFactory          CreateClientFunc
	logger                 Logger
	discoverInstancesLimit uint32
	portFilter             protos.EDiscoveryPortFilter
	hardTimeout            time.Duration
	softTimeout            time.Duration
	retryDelay             time.Duration
	useRand2Balancing      bool
	pingTimeout            time.Duration
	randIntn               func(n int) int
}

func newDiscoveryClient(
	balancers []ClientIface,
	opts *DiscoveryClientOpts,
	factory CreateClientFunc,
	log Logger,
	secure bool,
) ClientIface {

	portFilter := protos.EDiscoveryPortFilter_DISCOVERY_INSECURE_PORT
	if secure {
		portFilter = protos.EDiscoveryPortFilter_DISCOVERY_SECURE_PORT
	}

	return &discoveryClient{
		balancers:     balancers,
		clientFactory: factory,
		logger:        log,
		portFilter:    portFilter,
		hardTimeout:   orDefault(opts.HardTimeout, defaultHardTimeout),
		softTimeout:   orDefault(opts.SoftTimeout, defaultSoftTimeout),
		retryDelay:    orDefault(opts.RetryDelay, defaultRetryDelay),
		discoverInstancesLimit: orDefault(
			opts.Limit,
			defaultDiscoverInstancesLimit,
		),

		useRand2Balancing: opts.UseRand2Balancing,
		pingTimeout:       orDefault(opts.PingTimeout, defaultPingTimeout),
		randIntn:          rand.Intn,
	}
}

// currentBalancers returns the balancers, or nil once the client is closed.
// Callers keep working with the returned slice, so a concurrent Close can't
// change it under them.
func (client *discoveryClient) currentBalancers() []ClientIface {
	client.balancersMutex.Lock()
	defer client.balancersMutex.Unlock()

	return client.balancers
}

func (client *discoveryClient) Close() error {
	client.balancersMutex.Lock()
	balancers := client.balancers
	client.balancers = nil
	client.balancersMutex.Unlock()

	var res error

	for _, balancer := range balancers {
		if err := balancer.Close(); err != nil {
			res = err
		}
	}

	client.chosenBalancer.reset()

	return res
}

////////////////////////////////////////////////////////////////////////////////

type operation func(ctx context.Context, impl ClientIface) (response, error)

type shootResult struct {
	resp response
	addr *instanceAddress
	err  error
}

// final reports whether the result ends the request: a success or an error
// that retrying won't fix.
func (r shootResult) final() bool {
	if r.err == nil {
		return true
	}

	cerr := GetClientError(r.err)
	return !cerr.IsRetriable()
}

func (client *discoveryClient) createImpl(
	addr *instanceAddress,
) (ClientIface, error) {

	client.logger.Debugf("create client %s:%d", addr.Host, addr.Port)

	impl, err := client.clientFactory(addr.Host, addr.Port)
	if err != nil {
		client.logger.Errorf(
			"can't create client for %s:%d, error '%v'",
			addr.Host,
			addr.Port,
			err,
		)

		return nil, &ClientError{
			Code:    E_REJECTED,
			Message: "can't create client",
		}
	}

	return impl, nil
}

func (client *discoveryClient) closeImpl(
	impl ClientIface,
	addr *instanceAddress,
) {

	client.logger.Debugf(
		"calling client.Close for %v, %s:%d",
		impl,
		addr.Host,
		addr.Port,
	)

	if err := impl.Close(); err != nil {
		client.logger.Debugf(
			"error on client.Close: %v for %s:%d",
			err,
			addr.Host,
			addr.Port,
		)
	}
}

// shoot runs op on the instance, through a client created just for this shot.
func (client *discoveryClient) shoot(
	ctx context.Context,
	addr *instanceAddress,
	op operation,
) shootResult {

	impl, err := client.createImpl(addr)
	if err != nil {
		return shootResult{addr: addr, err: err}
	}
	defer client.closeImpl(impl, addr)

	client.logger.Debugf("shooting for %v, %s:%d", impl, addr.Host, addr.Port)

	resp, err := op(ctx, impl)
	if err != nil {
		client.logger.Debugf(
			"%s:%d request error: %v",
			addr.Host,
			addr.Port,
			err,
		)
	}

	return shootResult{resp, addr, err}
}

////////////////////////////////////////////////////////////////////////////////

// Choosing a balancer.
//
// To get instances, call discoverViaBalancer. By default it uses
// discoverViaChosenBalancer: it keeps using the chosen balancer and calls
// findClosestBalancer to choose a new one only when none is chosen yet or the
// chosen one has failed. Don't use findClosestBalancer on its own: it doesn't
// remember its choice, so every request would ping every balancer. With
// UseRand2Balancing it uses discoverViaRand2Balancer, which picks two
// balancers for every request and lets the request's retries and hedged shot
// take turns between them.
//
// findClosestBalancer pings all balancers in parallel and returns the first
// one to answer. Pings still in flight are cancelled on return. If all pings
// fail, it returns the last error.
func findClosestBalancer(
	ctx context.Context,
	balancers []ClientIface,
) (ClientIface, error) {

	if len(balancers) == 0 {
		return nil, errors.New("no clients specified")
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type pong struct {
		balancer ClientIface
		err      error
	}

	pongs := make(chan pong, len(balancers))

	for _, balancer := range balancers {
		go func(balancer ClientIface) {
			_, err := balancer.Ping(ctx, &protos.TPingRequest{})
			pongs <- pong{balancer, err}
		}(balancer)
	}

	var err error

	for range balancers {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()

		case p := <-pongs:
			if p.err == nil {
				return p.balancer, nil
			}
			err = p.err
		}
	}

	return nil, err
}

// discoverVia asks one particular balancer, within softTimeout.
func (client *discoveryClient) discoverVia(
	ctx context.Context,
	balancer ClientIface,
	req *protos.TDiscoverInstancesRequest,
) (*protos.TDiscoverInstancesResponse, error) {

	ctx, cancel := context.WithTimeout(ctx, client.softTimeout)
	defer cancel()

	return balancer.DiscoverInstances(ctx, req)
}

// discoverViaChosenBalancer sends req to the chosen balancer. If none is chosen
// yet, or the chosen one fails, it chooses the closest one with
// findClosestBalancer and sends req there. Each request to a balancer is
// limited by softTimeout.
//
// An error means no balancer answered the ping, or the newly chosen one failed
// too. In the latter case it stays chosen until it fails on a later call.
func (client *discoveryClient) discoverViaChosenBalancer(
	ctx context.Context,
	req *protos.TDiscoverInstancesRequest,
) (*protos.TDiscoverInstancesResponse, error) {

	if balancer := client.chosenBalancer.get(); balancer != nil {
		resp, err := client.discoverVia(ctx, balancer, req)
		if err == nil {
			client.chosenBalancer.remember(balancer)
			return resp, nil
		}

		client.chosenBalancer.forget(balancer)
	}

	balancer, err := findClosestBalancer(ctx, client.currentBalancers())
	if err != nil {
		return nil, err
	}

	client.chosenBalancer.remember(balancer)

	return client.discoverVia(ctx, balancer, req)
}

// pickRand2Balancers pings two random balancers, each within pingTimeout, and
// returns those that answered, the less loaded first, by the LastByteCount
// they report. A single balancer is returned without a ping.
func (client *discoveryClient) pickRand2Balancers(
	ctx context.Context,
) []ClientIface {

	balancers := client.currentBalancers()

	n := len(balancers)
	switch n {
	case 0:
		return nil
	case 1:
		return balancers
	}

	i := client.randIntn(n)
	j := client.randIntn(n - 1)
	if j >= i {
		j++
	}
	candidates := []ClientIface{balancers[i], balancers[j]}

	ctx, cancel := context.WithTimeout(ctx, client.pingTimeout)
	defer cancel()

	type pong struct {
		load uint64
		err  error
	}

	var pongs [2]pong
	var wg sync.WaitGroup

	for k, balancer := range candidates {
		wg.Add(1)
		go func(k int, balancer ClientIface) {
			defer wg.Done()

			resp, err := balancer.Ping(ctx, &protos.TPingRequest{})
			pongs[k] = pong{resp.GetLastByteCount(), err}
		}(k, balancer)
	}
	wg.Wait()

	switch {
	case pongs[0].err == nil && pongs[1].err == nil:
		if pongs[1].load < pongs[0].load {
			return []ClientIface{candidates[1], candidates[0]}
		}
		return candidates
	case pongs[0].err == nil:
		return candidates[:1]
	case pongs[1].err == nil:
		return candidates[1:]
	}

	return nil
}

// rand2Candidates holds the balancers rand2 picked for one request. The
// request's discoveries (its retries and its hedged shot) take them in turn,
// the less loaded first, so a balancer whose instances keep failing doesn't
// get every attempt. Once each has had its turn, a new pair is picked.
type rand2Candidates struct {
	mutex     sync.Mutex
	balancers []ClientIface
	used      int
}

func (c *rand2Candidates) next(pick func() []ClientIface) ClientIface {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if c.used == len(c.balancers) {
		c.balancers = pick()
		c.used = 0
	}

	if len(c.balancers) == 0 {
		return nil
	}

	balancer := c.balancers[c.used]
	c.used++

	return balancer
}

// discoverViaRand2Balancer sends req to the request's next candidate. If
// there is none, or it fails, it falls back to discoverViaChosenBalancer.
func (client *discoveryClient) discoverViaRand2Balancer(
	ctx context.Context,
	req *protos.TDiscoverInstancesRequest,
	candidates *rand2Candidates,
) (*protos.TDiscoverInstancesResponse, error) {

	balancer := candidates.next(func() []ClientIface {
		return client.pickRand2Balancers(ctx)
	})

	if balancer != nil {
		resp, err := client.discoverVia(ctx, balancer, req)
		if err == nil {
			return resp, nil
		}

		client.logger.Debugf("rand2 balancer failed: %v", err)
	}

	return client.discoverViaChosenBalancer(ctx, req)
}

func (client *discoveryClient) discoverViaBalancer(
	ctx context.Context,
	req *protos.TDiscoverInstancesRequest,
	candidates *rand2Candidates,
) (*protos.TDiscoverInstancesResponse, error) {

	if client.useRand2Balancing {
		return client.discoverViaRand2Balancer(ctx, req, candidates)
	}

	return client.discoverViaChosenBalancer(ctx, req)
}

// discoverInstances asks a balancer for up to `discoverInstancesLimit`
// instances.
func (client *discoveryClient) discoverInstances(
	ctx context.Context,
	candidates *rand2Candidates,
) ([]*instanceAddress, error) {

	req := &protos.TDiscoverInstancesRequest{
		Limit:          client.discoverInstancesLimit,
		InstanceFilter: client.portFilter,
	}

	resp, err := client.discoverViaBalancer(ctx, req, candidates)
	if err != nil {
		client.logger.Errorf("discovery error: %v", err)
		return nil, err
	}

	client.logger.Debugf("discovered instances: %v", resp.Instances)
	return resp.Instances, nil
}

////////////////////////////////////////////////////////////////////////////////

func (client *discoveryClient) mainShoot(
	ctx context.Context,
	op operation,
	candidates *rand2Candidates,
) shootResult {

	for {
		instances, err := client.discoverInstances(ctx, candidates)
		if err != nil {
			return shootResult{err: err}
		}

		for _, addr := range instances {
			if r := client.shoot(ctx, addr, op); r.final() {
				return r
			}
		}

		select {
		case <-ctx.Done():
			return shootResult{err: ctx.Err()}
		case <-time.After(client.retryDelay):
		}
	}
}

// hedgedShoot discovers instances again and sends the request to the first
// one, once. The bool tells whether the result is final and should be
// returned to the caller (if it comes before the main shot's): true for a
// success, a non-retriable error or a discovery error; false if there were no
// instances or the shot failed with a retriable error. In the latter case the
// result must be ignored and the request is left to the main shot.
func (client *discoveryClient) hedgedShoot(
	ctx context.Context,
	op operation,
	candidates *rand2Candidates,
) (shootResult, bool) {

	instances, err := client.discoverInstances(ctx, candidates)
	if err != nil {
		return shootResult{err: err}, true
	}

	if len(instances) == 0 {
		return shootResult{}, false
	}

	r := client.shoot(ctx, instances[0], op)
	return r, r.final()
}

func (client *discoveryClient) shootWithHedging(
	ctx context.Context,
	op operation,
) shootResult {

	var wg sync.WaitGroup
	defer wg.Wait() // deferred before cancel(), so it runs after it

	ctx, cancel := context.WithTimeout(ctx, client.hardTimeout)
	defer cancel()

	results := make(chan shootResult, 2)
	candidates := &rand2Candidates{} // shared by both shots
	wg.Add(2)

	go func() {
		defer wg.Done()
		results <- client.mainShoot(ctx, op, candidates)
	}()

	go func() {
		defer wg.Done()
		select {
		case <-ctx.Done():
		case <-time.After(client.softTimeout):
			if r, final := client.hedgedShoot(ctx, op, candidates); final {
				results <- r
			}
		}
	}()

	return <-results
}

////////////////////////////////////////////////////////////////////////////////

// connectToLiveInstance runs Ping through the balancing algorithm (discovery,
// retries, hedging) and returns a client connected to the instance that
// answered, and its host.
func (client *discoveryClient) connectToLiveInstance(
	ctx context.Context,
) (*Client, string, error) {

	r := client.shootWithHedging(
		ctx,
		func(ctx context.Context, impl ClientIface) (response, error) {
			return impl.Ping(ctx, &protos.TPingRequest{})
		},
	)
	if r.err != nil {
		return nil, "", wrapError(r.err)
	}

	impl, err := client.createImpl(r.addr)
	if err != nil {
		return nil, "", err
	}

	return &Client{safeClient{impl}}, r.addr.Host, nil
}

type DiscoveryClient struct {
	safeClient
}

// Returns (client, host, error).
func (client *DiscoveryClient) DiscoverInstance(
	ctx context.Context,
) (*Client, string, error) {

	balancer := client.Impl.(*discoveryClient)

	return balancer.connectToLiveInstance(ctx)
}

////////////////////////////////////////////////////////////////////////////////

func createDurableClient(
	endpoint string,
	grpcOpts *GrpcClientOpts,
	durableOpts *DurableClientOpts,
	log Logger,
) (ClientIface, error) {

	newGrpcOpts := *grpcOpts
	newGrpcOpts.Endpoint = endpoint

	grpcClient, err := NewGrpcClient(&newGrpcOpts, log)
	if err != nil {
		return nil, err
	}

	durableClient := NewDurableClient(grpcClient, durableOpts, log)
	return durableClient, nil
}

func NewDiscoveryClient(
	endpoints []string,
	grpcOpts *GrpcClientOpts,
	durableOpts *DurableClientOpts,
	discoveryOpts *DiscoveryClientOpts,
	logger Logger,
) (*DiscoveryClient, error) {

	newClient := func(endpoint string, log Logger) (ClientIface, error) {
		return createDurableClient(endpoint, grpcOpts, durableOpts, log)
	}

	balancers := make([]ClientIface, len(endpoints))
	errorLog := NewLog(nil, LOG_ERROR)

	for i, endpoint := range endpoints {
		balancer, err := newClient(endpoint, errorLog)
		if err != nil {
			return nil, err
		}
		balancers[i] = balancer
	}

	factory := func(host string, port uint32) (ClientIface, error) {
		return newClient(fmt.Sprintf("%s:%d", host, port), logger)
	}

	impl := newDiscoveryClient(
		balancers,
		discoveryOpts,
		factory,
		logger,
		grpcOpts.Credentials != nil,
	)

	return &DiscoveryClient{
		safeClient{impl},
	}, nil
}
