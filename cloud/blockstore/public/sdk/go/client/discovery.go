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
//  1. Discover: ask the chosen balancer for up to `discoverInstancesLimit`
//     instances. If it fails (or none is chosen yet), all balancers are
//     pinged and the first one to answer is chosen and asked. Each discovery
//     request to a balancer is limited by softTimeout.
//     See "Choosing a balancer" below.
//
//     With UseRand2Balancing, all balancers are pinged in the background
//     every Rand2PingPeriod, and the less loaded of two random ones among
//     those that answered their last ping is asked. If it fails, another one
//     is picked the same way. If no balancer is available, the chosen
//     balancer is used as above. No balancer is pinged during a discovery.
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
	defaultRand2PingPeriod        = time.Second
	defaultRand2PingTimeout       = time.Second
)

////////////////////////////////////////////////////////////////////////////////

type CreateClientFunc func(host string, port uint32) (ClientIface, error)

type DiscoveryClientOpts struct {
	Limit       uint32
	HardTimeout time.Duration
	SoftTimeout time.Duration
	RetryDelay  time.Duration

	// Choose a balancer for every discovery by "power of two choices": ask
	// the less loaded of two random available balancers. To know which
	// balancers are available and how loaded they are, all of them are pinged
	// in the background until the client is closed. Otherwise the balancer
	// that answers a ping first is chosen and kept until it fails.
	UseRand2Balancing bool

	// How long to wait between two pings of a balancer in rand2 balancing.
	// 1s by default.
	Rand2PingPeriod time.Duration

	// Timeout of each ping in rand2 balancing. 1s by default.
	Rand2PingTimeout time.Duration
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

// balancerCache holds the client's balancers and remembers the chosen one.
// For rand2 balancing it also remembers which balancers are available and how
// loaded they are.
type balancerCache struct {
	mutex     sync.Mutex
	balancers []ClientIface // nil once closed
	chosen    ClientIface
	loads     map[ClientIface]uint64 // of the available balancers
}

// all returns all balancers, or nil once the cache is closed. The returned
// slice is never modified, so it stays valid if the cache gets closed.
func (c *balancerCache) all() []ClientIface {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	return c.balancers
}

// get returns the chosen balancer, or nil if there is none.
func (c *balancerCache) get() ClientIface {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	return c.chosen
}

// remember keeps the balancer, unless another one is already remembered.
func (c *balancerCache) remember(balancer ClientIface) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if c.chosen == nil {
		c.chosen = balancer
	}
}

// forget drops the balancer, unless another one has replaced it.
func (c *balancerCache) forget(balancer ClientIface) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if c.chosen == balancer {
		c.chosen = nil
	}
}

// available returns the available balancers and their loads.
func (c *balancerCache) available() ([]ClientIface, []uint64) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	var balancers []ClientIface
	var loads []uint64

	for _, balancer := range c.balancers {
		if load, ok := c.loads[balancer]; ok {
			balancers = append(balancers, balancer)
			loads = append(loads, load)
		}
	}

	return balancers, loads
}

// markAvailable remembers that the balancer is available and how loaded it is.
func (c *balancerCache) markAvailable(balancer ClientIface, load uint64) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	c.loads[balancer] = load
}

// markUnavailable remembers that the balancer is not available.
func (c *balancerCache) markUnavailable(balancer ClientIface) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	delete(c.loads, balancer)
}

// close closes all balancers and forgets them.
func (c *balancerCache) close() error {
	c.mutex.Lock()
	balancers := c.balancers
	c.balancers = nil
	c.chosen = nil
	c.mutex.Unlock()

	var res error

	for _, balancer := range balancers {
		if err := balancer.Close(); err != nil {
			res = err
		}
	}

	return res
}

////////////////////////////////////////////////////////////////////////////////

type instanceAddress = protos.TDiscoveredInstance

type discoveryClient struct {
	balancerCache          balancerCache
	clientFactory          CreateClientFunc
	logger                 Logger
	discoverInstancesLimit uint32
	portFilter             protos.EDiscoveryPortFilter
	hardTimeout            time.Duration
	softTimeout            time.Duration
	retryDelay             time.Duration
	useRand2Balancing      bool
	rand2PingPeriod        time.Duration
	rand2PingTimeout       time.Duration
	randPerm               func(n int) []int
	stopPingingBalancers   context.CancelFunc // nil without rand2 balancing
	pingingBalancers       sync.WaitGroup
}

// pingBalancers pings all balancers, each within rand2PingTimeout. Those that
// answer are marked available, with the load (LastByteCount) they report; the
// others are marked unavailable.
func (client *discoveryClient) pingBalancers(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, client.rand2PingTimeout)
	defer cancel()

	var wg sync.WaitGroup

	for _, balancer := range client.balancerCache.all() {
		wg.Add(1)
		go func(balancer ClientIface) {
			defer wg.Done()

			resp, err := balancer.Ping(ctx, &protos.TPingRequest{})
			if err != nil {
				client.balancerCache.markUnavailable(balancer)
				return
			}

			load := resp.GetLastByteCount()
			client.balancerCache.markAvailable(balancer, load)
		}(balancer)
	}

	wg.Wait()
}

// pingBalancersPeriodically calls pingBalancers again and again, waiting
// rand2PingPeriod in between, until ctx is cancelled.
func (client *discoveryClient) pingBalancersPeriodically(ctx context.Context) {
	defer client.pingingBalancers.Done()

	for ctx.Err() == nil {
		client.pingBalancers(ctx)

		select {
		case <-ctx.Done():
		case <-time.After(client.rand2PingPeriod):
		}
	}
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

	client := &discoveryClient{
		balancerCache: balancerCache{
			balancers: balancers,
			loads:     map[ClientIface]uint64{},
		},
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
		randPerm:          rand.Perm,
		rand2PingPeriod: orDefault(
			opts.Rand2PingPeriod,
			defaultRand2PingPeriod,
		),
		rand2PingTimeout: orDefault(
			opts.Rand2PingTimeout,
			defaultRand2PingTimeout,
		),
	}

	if client.useRand2Balancing {
		ctx, cancel := context.WithCancel(context.Background())
		client.stopPingingBalancers = cancel

		client.pingingBalancers.Add(1)
		go client.pingBalancersPeriodically(ctx)
	}

	return client
}

func (client *discoveryClient) Close() error {
	if client.stopPingingBalancers != nil {
		client.stopPingingBalancers()
		// the balancers are closed only after the last ping has ended
		client.pingingBalancers.Wait()
	}

	return client.balancerCache.close()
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
// To get instances, call discoverViaBalancer: with UseRand2Balancing it asks
// the less loaded of two random available balancers
// (pickLessLoadedOfTwoBalancers); otherwise, or if no balancer is available,
// it calls discoverViaChosenBalancer.
//
// With UseRand2Balancing, pingBalancersPeriodically runs in the background
// until the client is closed. It's the one to find out which balancers are
// available and how loaded they are: a discovery doesn't ping anybody.
//
// discoverViaChosenBalancer keeps using the chosen balancer and calls
// findClosestBalancer to choose a new one only when none is chosen yet or the
// chosen one has failed. Don't use findClosestBalancer on its own: it doesn't
// remember its choice, so every request would ping every balancer.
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

	if balancer := client.balancerCache.get(); balancer != nil {
		resp, err := client.discoverVia(ctx, balancer, req)
		if err == nil {
			client.balancerCache.remember(balancer)
			return resp, nil
		}

		client.balancerCache.forget(balancer)
	}

	balancer, err := findClosestBalancer(ctx, client.balancerCache.all())
	if err != nil {
		return nil, err
	}

	client.balancerCache.remember(balancer)

	return client.discoverVia(ctx, balancer, req)
}

// pickLessLoadedOfTwoBalancers returns the less loaded of two random available
// balancers. If only one balancer is available, it returns that one; if none
// is, nil. It doesn't ping anybody: availability and loads are what
// pingBalancersPeriodically has found out.
func (client *discoveryClient) pickLessLoadedOfTwoBalancers() ClientIface {
	balancers, loads := client.balancerCache.available()

	switch len(balancers) {
	case 0:
		return nil
	case 1:
		return balancers[0]
	}

	order := client.randPerm(len(balancers))
	first, second := order[0], order[1]

	if loads[second] < loads[first] {
		return balancers[second]
	}

	return balancers[first]
}

// discoverViaBalancer sends req to a balancer. With UseRand2Balancing it's the
// less loaded of two random available balancers; if it fails, it's marked
// unavailable (until it answers a ping) and another one is picked. Otherwise,
// or if no balancer is available, it's the chosen balancer. No balancer is
// available until the first pings are answered.
func (client *discoveryClient) discoverViaBalancer(
	ctx context.Context,
	req *protos.TDiscoverInstancesRequest,
) (*protos.TDiscoverInstancesResponse, error) {

	if !client.useRand2Balancing {
		return client.discoverViaChosenBalancer(ctx, req)
	}

	for {
		balancer := client.pickLessLoadedOfTwoBalancers()
		if balancer == nil {
			return client.discoverViaChosenBalancer(ctx, req)
		}

		resp, err := client.discoverVia(ctx, balancer, req)
		if err == nil {
			return resp, nil
		}

		if ctx.Err() != nil {
			// the request is over, the balancer is not to blame
			return nil, err
		}

		cerr := GetClientError(err)
		if !cerr.IsRetriable() {
			// another balancer would fail this request too
			return nil, err
		}

		client.logger.Debugf("balancer failed, picking another: %v", err)
		client.balancerCache.markUnavailable(balancer)
	}
}

// discoverInstances asks a balancer for up to `discoverInstancesLimit`
// instances.
func (client *discoveryClient) discoverInstances(
	ctx context.Context,
) ([]*instanceAddress, error) {

	req := &protos.TDiscoverInstancesRequest{
		Limit:          client.discoverInstancesLimit,
		InstanceFilter: client.portFilter,
	}

	resp, err := client.discoverViaBalancer(ctx, req)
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
) shootResult {

	for {
		instances, err := client.discoverInstances(ctx)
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
) (shootResult, bool) {

	instances, err := client.discoverInstances(ctx)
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
	wg.Add(2)

	go func() {
		defer wg.Done()
		results <- client.mainShoot(ctx, op)
	}()

	go func() {
		defer wg.Done()
		select {
		case <-ctx.Done():
		case <-time.After(client.softTimeout):
			if r, final := client.hedgedShoot(ctx, op); final {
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
