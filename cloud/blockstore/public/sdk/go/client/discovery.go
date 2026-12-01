package client

import (
	"errors"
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
//  1. Discover: ask a balancer for up to `limit` instances. The balancer that
//     answered last time is asked first; if it fails (or there is none yet),
//     all balancers are pinged and the first one to answer is remembered and
//     asked. Each discovery request to a balancer is limited by softTimeout.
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
// Everything else (construction, per-instance clients, logging, ClientIface
// methods) lives in discovery_client.go and discovery_methods.go.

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

////////////////////////////////////////////////////////////////////////////////

func (client *discoveryClient) tryExecuteRequest(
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

////////////////////////////////////////////////////////////////////////////////

// Choosing a balancer.
//
// To get instances, call discoverViaLastBalancer: it reuses the balancer that
// answered last time and falls back to findClosestBalancer only when there is
// none yet or it has failed. Don't use findClosestBalancer on its own: it
// doesn't remember its pick, so every request would ping every balancer.
//
// Both are safe for concurrent use: the main and the hedged shot call them at
// the same time. ctx bounds the whole call.

// discoverViaLastBalancer sends req to the balancer that answered last time.
// If that balancer fails, or none has answered yet, it picks the closest one
// with findClosestBalancer, remembers it and sends req there. Each request to
// a balancer is limited by softTimeout.
//
// An error means the newly picked balancer failed too, or no balancer answered
// the ping. The picked balancer stays remembered until it fails again.
func (client *discoveryClient) discoverViaLastBalancer(
	ctx context.Context,
	req *protos.TDiscoverInstancesRequest,
) (*protos.TDiscoverInstancesResponse, error) {

	if balancer := client.lastBalancer.get(); balancer != nil {
		resp, err := client.discoverVia(ctx, balancer, req)
		if err == nil {
			client.lastBalancer.remember(balancer)
			return resp, nil
		}

		client.lastBalancer.forget(balancer)
	}

	balancer, err := findClosestBalancer(ctx, client.balancers)
	if err != nil {
		return nil, err
	}

	client.lastBalancer.remember(balancer)

	return client.discoverVia(ctx, balancer, req)
}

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
