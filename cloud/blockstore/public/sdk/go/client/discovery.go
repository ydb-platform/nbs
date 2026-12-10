package client

import (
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
//     See balancers in discovery_balancers.go.
//
//     With UseRand2Balancing, all balancers are pinged in the background
//     every Rand2PingPeriod, and the less loaded of two random ones among
//     those that answered their last ping is asked. If it fails, another one
//     is picked the same way. If no balancer is available, the chosen
//     balancer is used as above: that's the only case when a discovery pings
//     the balancers.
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

	// Timeout of each ping in rand2 balancing. 2s by default.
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

type instanceAddress = protos.TDiscoveredInstance

type discoveryClient struct {
	balancers              *balancers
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
		balancers:     newBalancers(balancers, opts, log),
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
	}
}

func (client *discoveryClient) Close() error {
	return client.balancers.close()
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

// discoverInstances asks a balancer for up to `discoverInstancesLimit`
// instances.
func (client *discoveryClient) discoverInstances(
	ctx context.Context,
) ([]*instanceAddress, error) {

	req := &protos.TDiscoverInstancesRequest{
		Limit:          client.discoverInstancesLimit,
		InstanceFilter: client.portFilter,
	}

	resp, err := client.balancers.discover(ctx, req)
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
