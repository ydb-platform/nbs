package client

import (
	"fmt"
	"sync"
	"time"

	protos "github.com/ydb-platform/nbs/cloud/blockstore/public/api/protos"
	"golang.org/x/net/context"
)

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

type instanceAddress = protos.TDiscoveredInstance

type discoveryClient struct {
	balancers      []ClientIface
	chosenBalancer balancerCache
	clientFactory  CreateClientFunc
	logger         Logger
	limit          uint32
	portFilter     protos.EDiscoveryPortFilter
	hardTimeout    time.Duration
	softTimeout    time.Duration
	retryDelay     time.Duration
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
		limit:         orDefault(opts.Limit, defaultRetryLimit),
		portFilter:    portFilter,
		hardTimeout:   orDefault(opts.HardTimeout, defaultHardTimeout),
		softTimeout:   orDefault(opts.SoftTimeout, defaultSoftTimeout),
		retryDelay:    orDefault(opts.RetryDelay, defaultRetryDelay),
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

// discoverInstances asks a balancer for up to `limit` instances.
func (client *discoveryClient) discoverInstances(
	ctx context.Context,
) ([]*instanceAddress, error) {

	req := &protos.TDiscoverInstancesRequest{
		Limit:          client.limit,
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
