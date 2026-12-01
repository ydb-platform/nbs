package client

import (
	"errors"
	"fmt"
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
// Declarations below go bottom-up: everything is declared before it is used,
// so the algorithm itself (mainShoot, hedgedShoot, tryExecuteWithHedging)
// comes near the end. ClientIface methods live in discovery_methods.go.

////////////////////////////////////////////////////////////////////////////////

const (
	defaultRetryLimit  = 3 // a reasonable default
	defaultHardTimeout = 8 * time.Minute
	defaultSoftTimeout = 15 * time.Second
	defaultRetryDelay  = 200 * time.Millisecond
)

////////////////////////////////////////////////////////////////////////////////

type CreateClientFunc func(host string, port uint32) (ClientIface, error)

type DiscoveryClientOpts struct {
	Limit       uint32
	HardTimeout time.Duration
	SoftTimeout time.Duration
	RetryDelay  time.Duration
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
	chosenBalancer         balancerCache
	clientFactory          CreateClientFunc
	logger                 Logger
	discoverInstancesLimit uint32
	portFilter             protos.EDiscoveryPortFilter
	hardTimeout            time.Duration
	softTimeout            time.Duration
	retryDelay             time.Duration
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
		balancers:              balancers,
		clientFactory:          factory,
		logger:                 log,
		discoverInstancesLimit: orDefault(opts.Limit, defaultRetryLimit),
		portFilter:             portFilter,
		hardTimeout:            orDefault(opts.HardTimeout, defaultHardTimeout),
		softTimeout:            orDefault(opts.SoftTimeout, defaultSoftTimeout),
		retryDelay:             orDefault(opts.RetryDelay, defaultRetryDelay),
	}
}

func (client *discoveryClient) Close() error {
	var res error

	for _, balancer := range client.balancers {
		if err := balancer.Close(); err != nil {
			res = err
		}
	}
	client.balancers = nil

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
// To get instances, call discoverViaChosenBalancer: it keeps using the chosen
// balancer and calls findClosestBalancer to choose a new one only when none is
// chosen yet or the chosen one has faiP1+r4632=1B5B32347E\P0+r2531\P0+r2638\P1+r6B62=7F\P0+r6B49\P1+r6B44=1B5B337E\P1+r6B68=1B4F48\P1+r4037=1B4F46\P1+r6B50=1B5B357E\P1+r6B4E=1B5B367E\led. Don't use findClosestBalancer on its
// own: it doesn't remember its choice, so every request would ping every
// balancer.
//
// Both are safe for concurrent use: the main and the hedged shot call them at
// the same time. ctx bounds the whole call.

// findClosestBalancer pings all balancers in parallel and returns the first
// one to answer. Pings still in flight are cancelled on return. If all pings
// fail, it returns the last error; if ctx is done first, ctx.Err().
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

	balancer, err := findClosestBalancer(ctx, client.balancers)
	if err != nil {
		return nil, err
	}

	client.chosenBalancer.remember(balancer)

	return client.discoverVia(ctx, balancer, req)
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

	resp, err := client.discoverViaChosenBalancer(ctx, req)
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

func (client *discoveryClient) tryExecuteWithHedging(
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
			if r, ok := client.hedgedShoot(ctx, op); ok {
				results <- r
			}
		}
	}()

	return <-results
}

////////////////////////////////////////////////////////////////////////////////

func (client *discoveryClient) discoverInstance(
	ctx context.Context,
) (*Client, string, error) {

	r := client.tryExecuteWithHedging(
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

	return balancer.discoverInstance(ctx)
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
