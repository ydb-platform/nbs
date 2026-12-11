package client

import (
	"errors"
	"math/rand"
	"sync"
	"time"

	protos "github.com/ydb-platform/nbs/cloud/blockstore/public/api/protos"
	"golang.org/x/net/context"
)

////////////////////////////////////////////////////////////////////////////////

const (
	defaultRand2PingPeriod  = time.Second
	defaultRand2PingTimeout = 2 * time.Second
)

////////////////////////////////////////////////////////////////////////////////

// balancers are the servers that the discovery client asks for instances.
//
// The discovery client calls only discover, to send a discovery request to
// one of the balancers, and close. Everything else here is to decide which
// balancer to ask:
//
//   - By default it's the chosen balancer: the closest one, that is the first
//     to answer when all of them are pinged (findClosest). It's kept until it
//     fails; then a new one is chosen the same way. Don't use findClosest on
//     its own: it doesn't remember its choice, so every request would ping
//     every balancer.
//
//   - With UseRand2Balancing it's the less loaded of two random available
//     balancers (pickLessLoadedOfTwo), picked anew for every request. Every
//     balancer is pinged in the background until close (pingPeriodically):
//     that's how we know which balancers are available and how loaded they
//     are, so picking one doesn't take a ping. If no balancer is available,
//     the chosen one is asked, and choosing it does ping them all.
//
//     Picking by load is for the NBS servers configured in such a way that
//     DiscoverInstances returns only the server itself. There is no balancing
//     on the server side then: every request goes to the balancer that was
//     asked. That's why we balance on the client side as well.
type balancers struct {
	logger      Logger
	softTimeout time.Duration // of each discovery request

	mutex   sync.Mutex
	clients []ClientIface // of all balancers; nil once closed
	chosen  ClientIface   // nil if no balancer is chosen

	// For rand2 balancing only.
	useRand2Balancing bool
	rand2PingPeriod   time.Duration
	rand2PingTimeout  time.Duration
	stopPinging       context.CancelFunc     // nil without rand2 balancing
	pinging           sync.WaitGroup         // the background pinging
	loads             map[ClientIface]uint64 // of the available balancers
}

////////////////////////////////////////////////////////////////////////////////

// The chosen balancer: the only way to pick a balancer before rand2 balancing.

// all returns all balancers, or nil once they are closed. The returned slice
// is never modified, so it stays valid if they get closed.
func (b *balancers) all() []ClientIface {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	return b.clients
}

// getChosen returns the chosen balancer, or nil if there is none.
func (b *balancers) getChosen() ClientIface {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	return b.chosen
}

// rememberChosen keeps the balancer as the chosen one, unless another one is
// already chosen.
func (b *balancers) rememberChosen(balancer ClientIface) {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	if b.chosen == nil {
		b.chosen = balancer
	}
}

// forgetChosen drops the chosen balancer, unless another one has replaced it.
func (b *balancers) forgetChosen(balancer ClientIface) {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	if b.chosen == balancer {
		b.chosen = nil
	}
}

// findClosest pings all balancers in parallel and returns the first one to
// answer. Pings still in flight are cancelled on return. If all pings fail, it
// returns the last error.
func (b *balancers) findClosest(ctx context.Context) (ClientIface, error) {
	clients := b.all()

	if len(clients) == 0 {
		return nil, errors.New("no clients specified")
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type pong struct {
		balancer ClientIface
		err      error
	}

	pongs := make(chan pong, len(clients))

	for _, balancer := range clients {
		go func(balancer ClientIface) {
			_, err := balancer.Ping(ctx, &protos.TPingRequest{})
			pongs <- pong{balancer: balancer, err: err}
		}(balancer)
	}

	var err error

	for range clients {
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
func (b *balancers) discoverVia(
	ctx context.Context,
	balancer ClientIface,
	req *protos.TDiscoverInstancesRequest,
) (*protos.TDiscoverInstancesResponse, error) {

	ctx, cancel := context.WithTimeout(ctx, b.softTimeout)
	defer cancel()

	return balancer.DiscoverInstances(ctx, req)
}

// discoverViaChosen sends req to the chosen balancer. If none is chosen yet,
// or the chosen one fails, it chooses the closest one with findClosest and
// sends req there. Each request to a balancer is limited by softTimeout.
//
// An error means no balancer answered the ping, or the newly chosen one failed
// too. In the latter case it stays chosen until it fails on a later call.
func (b *balancers) discoverViaChosen(
	ctx context.Context,
	req *protos.TDiscoverInstancesRequest,
) (*protos.TDiscoverInstancesResponse, error) {

	if balancer := b.getChosen(); balancer != nil {
		resp, err := b.discoverVia(ctx, balancer, req)
		if err == nil {
			b.rememberChosen(balancer)
			return resp, nil
		}

		b.forgetChosen(balancer)
	}

	balancer, err := b.findClosest(ctx)
	if err != nil {
		return nil, err
	}

	b.rememberChosen(balancer)

	return b.discoverVia(ctx, balancer, req)
}

////////////////////////////////////////////////////////////////////////////////

// rand2 balancing.

// markAvailable remembers that the balancer is available and how loaded it is.
func (b *balancers) markAvailable(balancer ClientIface, load uint64) {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	b.loads[balancer] = load
}

// markUnavailable remembers that the balancer is not available.
func (b *balancers) markUnavailable(balancer ClientIface) {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	delete(b.loads, balancer)
}

// available returns the available balancers and their loads.
func (b *balancers) available() map[ClientIface]uint64 {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	loads := map[ClientIface]uint64{}

	for balancer, load := range b.loads {
		loads[balancer] = load
	}

	return loads
}

// ping pings the balancer, within rand2PingTimeout. If it answers, it's marked
// available, with the load (LastByteCount) it reports; otherwise it's marked
// unavailable.
func (b *balancers) ping(ctx context.Context, balancer ClientIface) {
	ctx, cancel := context.WithTimeout(ctx, b.rand2PingTimeout)
	defer cancel()

	resp, err := balancer.Ping(ctx, &protos.TPingRequest{})
	if err != nil {
		b.markUnavailable(balancer)
		return
	}

	b.markAvailable(balancer, resp.GetLastByteCount())
}

// pingPeriodically pings the balancer again and again, waiting rand2PingPeriod
// after each ping, until ctx is cancelled. Every balancer is pinged on its
// own, so a slow one doesn't hold the others up.
func (b *balancers) pingPeriodically(
	ctx context.Context,
	balancer ClientIface,
) {

	for ctx.Err() == nil {
		b.ping(ctx, balancer)

		pause := time.NewTimer(b.rand2PingPeriod)

		select {
		case <-ctx.Done():
			pause.Stop()
		case <-pause.C:
		}
	}
}

// pickLessLoadedOfTwo returns the less loaded of two random available
// balancers, not counting those in except. If only one such balancer is
// there, it returns that one; if none is, nil. It doesn't ping anybody:
// availability and loads are what pingPeriodically has found out.
func (b *balancers) pickLessLoadedOfTwo(
	except map[ClientIface]bool,
) ClientIface {

	loads := b.available()

	var candidates []ClientIface

	for balancer := range loads {
		if !except[balancer] {
			candidates = append(candidates, balancer)
		}
	}

	switch len(candidates) {
	case 0:
		return nil
	case 1:
		return candidates[0]
	}

	order := rand.Perm(len(candidates))
	first, second := candidates[order[0]], candidates[order[1]]

	if loads[second] < loads[first] {
		return second
	}

	return first
}

////////////////////////////////////////////////////////////////////////////////

// What the discovery client uses.

// newBalancers takes over the clients of the balancers: close closes them.
// With UseRand2Balancing it starts pinging the balancers in the background.
func newBalancers(
	clients []ClientIface,
	opts *DiscoveryClientOpts,
	logger Logger,
) *balancers {

	b := &balancers{
		logger:            logger,
		softTimeout:       orDefault(opts.SoftTimeout, defaultSoftTimeout),
		clients:           clients,
		useRand2Balancing: opts.UseRand2Balancing,
		rand2PingPeriod: orDefault(
			opts.Rand2PingPeriod,
			defaultRand2PingPeriod,
		),
		rand2PingTimeout: orDefault(
			opts.Rand2PingTimeout,
			defaultRand2PingTimeout,
		),
		loads: map[ClientIface]uint64{},
	}

	if b.useRand2Balancing {
		ctx, cancel := context.WithCancel(context.Background())
		b.stopPinging = cancel

		for _, balancer := range clients {
			b.pinging.Add(1)
			go func(balancer ClientIface) {
				defer b.pinging.Done()
				b.pingPeriodically(ctx, balancer)
			}(balancer)
		}
	}

	return b
}

// close stops the background pings, waits for those in flight to end, and
// closes all balancers.
func (b *balancers) close() error {
	if b.stopPinging != nil {
		b.stopPinging()
		b.pinging.Wait()
	}

	b.mutex.Lock()
	clients := b.clients
	b.clients = nil
	b.chosen = nil
	b.loads = map[ClientIface]uint64{}
	b.mutex.Unlock()

	var res error

	for _, balancer := range clients {
		if err := balancer.Close(); err != nil {
			res = err
		}
	}

	return res
}

// discover sends req to a balancer. With UseRand2Balancing it's the less
// loaded of two random available balancers; if it fails, it's marked
// unavailable (until it answers a ping) and another one is picked. Otherwise,
// or if no balancer is available, it's the chosen balancer. No balancer is
// available until the first pings are answered.
//
// A balancer that has failed is not asked again for the same req, even if it
// answers a ping in the meantime: with slow failures and frequent pings the
// balancers would otherwise be asked in turn until ctx is over.
func (b *balancers) discover(
	ctx context.Context,
	req *protos.TDiscoverInstancesRequest,
) (*protos.TDiscoverInstancesResponse, error) {

	if !b.useRand2Balancing {
		return b.discoverViaChosen(ctx, req)
	}

	failed := map[ClientIface]bool{}

	for {
		balancer := b.pickLessLoadedOfTwo(failed)
		if balancer == nil {
			return b.discoverViaChosen(ctx, req)
		}

		resp, err := b.discoverVia(ctx, balancer, req)
		if err == nil {
			return resp, nil
		}

		if ctx.Err() != nil {
			// The request is cancelled or has timed out, so we must stop
			// here. The check below doesn't catch it: E_GRPC_CANCELLED and
			// E_GRPC_DEADLINE_EXCEEDED are considered retriable, so
			// without this check we would mark the balancer unavailable
			// and pick the next one.
			return nil, err
		}

		cerr := GetClientError(err)
		if !cerr.IsRetriable() {
			// another balancer would fail this request too
			return nil, err
		}

		b.logger.Debugf("balancer failed, picking another: %v", err)
		b.markUnavailable(balancer)
		failed[balancer] = true
	}
}
