package client

import (
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	protos "github.com/ydb-platform/nbs/cloud/blockstore/public/api/protos"
	"golang.org/x/net/context"
)

////////////////////////////////////////////////////////////////////////////////

// waitUntil waits until the condition holds. It has no timeout of its own, so
// that a stall of the machine can't fail a test: if the condition never
// holds, the test runs into the timeout of the test framework.
func waitUntil(condition func() bool) {
	for !condition() {
		time.Sleep(time.Millisecond)
	}
}

// testNode is an NBS server without discovery configured: as a balancer it
// discovers a single instance, itself.
type testNode struct {
	name string

	// How the node behaves.
	pingFails        bool   // ping is rejected
	discoverFailures int64  // the first discoveries fail, this many
	discoverError    uint32 // the code they fail with; E_REJECTED if not set
	discoverHangs    bool   // discovery waits until cancelled
	opFailures       int64  // the first DescribeVolume requests are rejected

	// A test may change these while the client is running: see setLoad and
	// setPingHangs.
	mutex     sync.Mutex
	load      uint64 // reported in the answer to a ping
	pingHangs bool   // ping waits until cancelled

	// What the node has received.
	pings     atomic.Int64
	discovers atomic.Int64
	ops       atomic.Int64

	balancer ClientIface // the client of the node as a balancer
}

func (node *testNode) setLoad(load uint64) {
	node.mutex.Lock()
	defer node.mutex.Unlock()

	node.load = load
}

func (node *testNode) setPingHangs(pingHangs bool) {
	node.mutex.Lock()
	defer node.mutex.Unlock()

	node.pingHangs = pingHangs
}

func (node *testNode) pingState() (load uint64, pingHangs bool) {
	node.mutex.Lock()
	defer node.mutex.Unlock()

	return node.load, node.pingHangs
}

func (node *testNode) balancerClient() ClientIface {
	return &testClient{
		PingHandler: func(
			ctx context.Context,
			req *protos.TPingRequest,
		) (*protos.TPingResponse, error) {

			node.pings.Add(1)

			load, pingHangs := node.pingState()

			if pingHangs {
				<-ctx.Done()
				return nil, ctx.Err()
			}

			if node.pingFails {
				return nil, &ClientError{Code: E_REJECTED}
			}

			return &protos.TPingResponse{LastByteCount: load}, nil
		},
		DiscoverInstancesHandler: func(
			ctx context.Context,
			req *protos.TDiscoverInstancesRequest,
		) (*protos.TDiscoverInstancesResponse, error) {

			discovers := node.discovers.Add(1)

			if node.discoverHangs {
				<-ctx.Done()
				// what a real client returns for a request out of time
				return nil, &ClientError{Code: E_GRPC_DEADLINE_EXCEEDED}
			}

			if discovers <= node.discoverFailures {
				code := orDefault(node.discoverError, E_REJECTED)
				return nil, &ClientError{Code: code}
			}

			return &protos.TDiscoverInstancesResponse{
				Instances: []*instanceAddress{{Host: node.name}},
			}, nil
		},
	}
}

func (node *testNode) instanceClient() ClientIface {
	return &testClient{
		DescribeVolumeHandler: func(
			ctx context.Context,
			req *protos.TDescribeVolumeRequest,
		) (*protos.TDescribeVolumeResponse, error) {

			if node.ops.Add(1) <= node.opFailures {
				return nil, &ClientError{Code: E_REJECTED}
			}

			return &protos.TDescribeVolumeResponse{}, nil
		},
	}
}

////////////////////////////////////////////////////////////////////////////////

// testCluster is a few nodes and a discovery client that has them as its
// balancers.
type testCluster struct {
	t         *testing.T
	nodes     []*testNode
	discovery ClientIface
}

// startTestCluster creates a discovery client for the nodes. The client is
// closed when the test ends.
//
// Unless the test sets Rand2PingPeriod, the nodes are pinged only once, at the
// start, so that nothing changes behind the test's back: later pings are up to
// the test (see pingAll).
func startTestCluster(
	t *testing.T,
	opts DiscoveryClientOpts,
	nodes ...*testNode,
) *testCluster {

	opts.Rand2PingPeriod = orDefault(opts.Rand2PingPeriod, time.Hour)

	balancers := []ClientIface{}
	byName := map[string]*testNode{}

	for _, node := range nodes {
		node.balancer = node.balancerClient()
		balancers = append(balancers, node.balancer)
		byName[node.name] = node
	}

	factory := func(host string, port uint32) (ClientIface, error) {
		return byName[host].instanceClient(), nil
	}

	discovery := newDiscoveryClient(
		balancers,
		&opts,
		factory,
		newStderrLog(),
		false,
	)
	t.Cleanup(func() { _ = discovery.Close() })

	return &testCluster{t: t, nodes: nodes, discovery: discovery}
}

func (cluster *testCluster) balancers() *balancers {
	return cluster.discovery.(*discoveryClient).balancers
}

// available returns the nodes that the client considers available, with the
// loads it knows.
func (cluster *testCluster) available() map[string]uint64 {
	available := cluster.balancers().available()

	loads := map[string]uint64{}

	for _, node := range cluster.nodes {
		if load, ok := available[node.balancer]; ok {
			loads[node.name] = load
		}
	}

	return loads
}

// waitForPings waits until the background pings have told the client the
// current state of every node: whether it's available and how loaded it is.
func (cluster *testCluster) waitForPings() {
	expected := map[string]uint64{}

	for _, node := range cluster.nodes {
		load, pingHangs := node.pingState()
		if !pingHangs && !node.pingFails {
			expected[node.name] = load
		}
	}

	waitUntil(func() bool {
		return reflect.DeepEqual(expected, cluster.available())
	})
}

// pingAll makes the client ping all nodes right now and waits for the pings.
func (cluster *testCluster) pingAll() {
	for _, node := range cluster.nodes {
		cluster.balancers().ping(context.Background(), node.balancer)
	}
}

// discover sends a discovery request and returns the name of the node that
// answered it.
func (cluster *testCluster) discover(ctx context.Context) (string, error) {
	resp, err := cluster.discovery.DiscoverInstances(
		ctx,
		&protos.TDiscoverInstancesRequest{},
	)
	if err != nil {
		return "", err
	}

	return resp.Instances[0].Host, nil
}

// mustDiscover is discover for a request that must succeed.
func (cluster *testCluster) mustDiscover() string {
	node, err := cluster.discover(context.Background())
	require.NoError(cluster.t, err)

	return node
}

////////////////////////////////////////////////////////////////////////////////

// Choosing a balancer by its load.

func TestDiscoveryClientRand2AsksLessLoadedBalancer(t *testing.T) {
	a := &testNode{name: "a", load: 300}
	b := &testNode{name: "b", load: 100}

	cluster := startTestCluster(
		t,
		DiscoveryClientOpts{UseRand2Balancing: true},
		a, b,
	)
	cluster.waitForPings()

	require.Equal(t, "b", cluster.mustDiscover())
}

// The two balancers to compare are picked at random: the most loaded one
// never wins, and the other two both do. Requests don't ping anybody.
func TestDiscoveryClientRand2SpreadsLoad(t *testing.T) {
	low := &testNode{name: "low", load: 10}
	mid := &testNode{name: "mid", load: 20}
	high := &testNode{name: "high", load: 30}

	cluster := startTestCluster(
		t,
		DiscoveryClientOpts{UseRand2Balancing: true},
		low, mid, high,
	)
	cluster.waitForPings()

	requests := 300

	for i := 0; i != requests; i++ {
		err := describeVolume(context.TODO(), cluster.discovery)
		require.NoError(t, err)
	}

	require.NotZero(t, low.ops.Load())
	require.NotZero(t, mid.ops.Load())
	require.Zero(t, high.ops.Load())
	require.EqualValues(t, requests, low.ops.Load()+mid.ops.Load())

	// each node was pinged once, in the background
	for _, node := range cluster.nodes {
		require.EqualValues(t, 1, node.pings.Load())
	}
}

// The background pings keep track of the balancers: which of them are
// available and how loaded they are. A balancer that stops answering is
// unavailable once its ping is cut off by Rand2PingTimeout.
func TestDiscoveryClientRand2FollowsPings(t *testing.T) {
	a := &testNode{name: "a", load: 100}
	b := &testNode{name: "b", load: 200}

	cluster := startTestCluster(
		t,
		DiscoveryClientOpts{
			UseRand2Balancing: true,
			Rand2PingPeriod:   10 * time.Millisecond,
			Rand2PingTimeout:  20 * time.Millisecond,
		},
		a, b,
	)

	cluster.waitForPings()
	require.Equal(t, "a", cluster.mustDiscover())

	a.setPingHangs(true)
	cluster.waitForPings()
	require.Equal(t, "b", cluster.mustDiscover())

	a.setPingHangs(false)
	cluster.waitForPings()
	require.Equal(t, "a", cluster.mustDiscover())

	a.setLoad(300)
	cluster.waitForPings()
	require.Equal(t, "b", cluster.mustDiscover())
}

// A balancer that hasn't answered a ping is not asked, however lightly loaded
// it may be: here a rejects the pings and the ping of b is still hanging.
func TestDiscoveryClientRand2SkipsUnavailableBalancers(t *testing.T) {
	a := &testNode{name: "a", pingFails: true}
	b := &testNode{name: "b", pingHangs: true}
	c := &testNode{name: "c", load: 300}
	d := &testNode{name: "d", load: 100}

	cluster := startTestCluster(
		t,
		DiscoveryClientOpts{
			UseRand2Balancing: true,
			Rand2PingTimeout:  time.Hour,
		},
		a, b, c, d,
	)
	cluster.waitForPings()

	require.Equal(t, "d", cluster.mustDiscover())
}

////////////////////////////////////////////////////////////////////////////////

// When something goes wrong.

// A balancer whose discovery fails is marked unavailable, and another one is
// asked. It's available again once it answers a ping.
func TestDiscoveryClientRand2AsksAnotherWhenDiscoveryFails(t *testing.T) {
	a := &testNode{name: "a", load: 100, discoverFailures: 1}
	b := &testNode{name: "b", load: 200}

	cluster := startTestCluster(
		t,
		DiscoveryClientOpts{UseRand2Balancing: true},
		a, b,
	)
	cluster.waitForPings()

	// a is asked first, fails and is marked unavailable
	require.Equal(t, "b", cluster.mustDiscover())
	require.EqualValues(t, 1, a.discovers.Load())

	// a is not asked while it's unavailable
	require.Equal(t, "b", cluster.mustDiscover())
	require.EqualValues(t, 1, a.discovers.Load())

	cluster.pingAll()
	require.Equal(t, "a", cluster.mustDiscover())
}

// A discovery that hangs is cut off by SoftTimeout; then another balancer is
// asked.
func TestDiscoveryClientRand2AsksAnotherWhenDiscoveryHangs(t *testing.T) {
	a := &testNode{name: "a", load: 100, discoverHangs: true}
	b := &testNode{name: "b", load: 200}

	cluster := startTestCluster(
		t,
		DiscoveryClientOpts{
			UseRand2Balancing: true,
			SoftTimeout:       50 * time.Millisecond,
		},
		a, b,
	)
	cluster.waitForPings()

	require.Equal(t, "b", cluster.mustDiscover())
	require.EqualValues(t, 1, a.discovers.Load())
}

// A balancer that has failed a request is not asked again by that request,
// even though it answers the pings that come in the meantime. Here every
// discovery hangs: each balancer is asked once, and then the chosen one.
func TestDiscoveryClientRand2AsksEveryBalancerOnce(t *testing.T) {
	a := &testNode{name: "a", discoverHangs: true}
	b := &testNode{name: "b", discoverHangs: true}
	c := &testNode{name: "c", discoverHangs: true}

	cluster := startTestCluster(
		t,
		DiscoveryClientOpts{
			UseRand2Balancing: true,
			Rand2PingPeriod:   time.Millisecond,
			SoftTimeout:       20 * time.Millisecond,
		},
		a, b, c,
	)
	cluster.waitForPings()

	_, err := cluster.discover(context.Background())
	require.Error(t, err)

	require.NotZero(t, a.discovers.Load())
	require.NotZero(t, b.discovers.Load())
	require.NotZero(t, c.discovers.Load())

	discovers := a.discovers.Load() + b.discovers.Load() + c.discovers.Load()
	require.EqualValues(t, 4, discovers)
}

// A non-retriable error is returned as it is: another balancer would fail the
// request too. The balancer is not to blame and stays available.
func TestDiscoveryClientRand2ReturnsNonRetriableError(t *testing.T) {
	a := &testNode{
		name:             "a",
		load:             100,
		discoverFailures: 1,
		discoverError:    E_ARGUMENT,
	}
	b := &testNode{name: "b", load: 200}

	cluster := startTestCluster(
		t,
		DiscoveryClientOpts{UseRand2Balancing: true},
		a, b,
	)
	cluster.waitForPings()

	_, err := cluster.discover(context.Background())
	require.EqualValues(t, E_ARGUMENT, GetClientCode(err))
	require.Zero(t, b.discovers.Load())

	require.Equal(t, "a", cluster.mustDiscover())
}

// A request that runs out of time during a discovery doesn't make the balancer
// unavailable: it's not the balancer that failed.
func TestDiscoveryClientRand2RequestOutOfTimeKeepsBalancer(t *testing.T) {
	a := &testNode{name: "a", load: 100, discoverHangs: true}
	b := &testNode{name: "b", load: 200}

	cluster := startTestCluster(
		t,
		DiscoveryClientOpts{UseRand2Balancing: true},
		a, b,
	)
	cluster.waitForPings()

	ctx, cancel := context.WithTimeout(
		context.Background(),
		50*time.Millisecond,
	)
	defer cancel()

	_, err := cluster.discover(ctx)
	require.Error(t, err)

	require.Zero(t, b.discovers.Load())
	require.Len(t, cluster.available(), 2)
}

// If no balancer is available, the chosen one is asked, as without rand2. Here
// both balancers fail their first discovery and are marked unavailable; then
// the closest of them is chosen and answers.
func TestDiscoveryClientRand2AsksChosenBalancerIfNoneIsAvailable(t *testing.T) {
	a := &testNode{name: "a", discoverFailures: 1}
	b := &testNode{name: "b", discoverFailures: 1}

	cluster := startTestCluster(
		t,
		DiscoveryClientOpts{UseRand2Balancing: true},
		a, b,
	)
	cluster.waitForPings()

	cluster.mustDiscover()

	require.Empty(t, cluster.available())
	require.EqualValues(t, 3, a.discovers.Load()+b.discovers.Load())
}

// Every discovery picks a balancer again: when a request is retried, the less
// loaded balancer is asked once more, even though it's the one whose instance
// has just failed.
func TestDiscoveryClientRand2RetryAsksLessLoadedBalancerAgain(t *testing.T) {
	a := &testNode{name: "a", load: 100, opFailures: 1}
	b := &testNode{name: "b", load: 200}

	cluster := startTestCluster(
		t,
		DiscoveryClientOpts{
			UseRand2Balancing: true,
			RetryDelay:        10 * time.Millisecond,
		},
		a, b,
	)
	cluster.waitForPings()

	err := describeVolume(context.TODO(), cluster.discovery)
	require.NoError(t, err)

	require.EqualValues(t, 2, a.ops.Load())
	require.Zero(t, b.ops.Load())
}

////////////////////////////////////////////////////////////////////////////////

// Without rand2, and closing the client.

// Without UseRand2Balancing nothing changes: a balancer is chosen once and
// kept, whatever the loads are, and nobody is pinged in the background.
func TestDiscoveryClientWithoutRand2(t *testing.T) {
	a := &testNode{name: "a", load: 100}
	b := &testNode{name: "b", load: 200}

	cluster := startTestCluster(
		t,
		DiscoveryClientOpts{Rand2PingPeriod: time.Millisecond},
		a, b,
	)

	chosen := cluster.mustDiscover()

	for i := 0; i != 5; i++ {
		require.Equal(t, chosen, cluster.mustDiscover())
	}

	// each balancer is pinged once, to choose one of them, and never again
	pings := func() int64 { return a.pings.Load() + b.pings.Load() }

	waitUntil(func() bool {
		return pings() == 2
	})

	require.Never(t, func() bool {
		return pings() != 2
	}, 50*time.Millisecond, time.Millisecond)
}

// Once Close has returned, nobody is pinged any more.
func TestDiscoveryClientRand2CloseStopsPinging(t *testing.T) {
	a := &testNode{name: "a"}

	cluster := startTestCluster(
		t,
		DiscoveryClientOpts{
			UseRand2Balancing: true,
			Rand2PingPeriod:   time.Millisecond,
		},
		a,
	)
	cluster.waitForPings()

	err := cluster.discovery.Close()
	require.NoError(t, err)

	pings := a.pings.Load()

	require.Never(t, func() bool {
		return a.pings.Load() != pings
	}, 50*time.Millisecond, time.Millisecond)
}

// A closed client has no balancers left, not even the chosen one: requests
// fail without asking anybody.
func TestDiscoveryClientClosed(t *testing.T) {
	a := &testNode{name: "a"}

	cluster := startTestCluster(t, DiscoveryClientOpts{}, a)

	// this request chooses a
	cluster.mustDiscover()

	err := cluster.discovery.Close()
	require.NoError(t, err)

	_, err = cluster.discover(context.Background())
	require.Error(t, err)
	require.EqualValues(t, 1, a.discovers.Load())
}

// The same with rand2 balancing: a closed client has no available balancers.
func TestDiscoveryClientRand2Closed(t *testing.T) {
	a := &testNode{name: "a"}

	cluster := startTestCluster(
		t,
		DiscoveryClientOpts{UseRand2Balancing: true},
		a,
	)
	cluster.waitForPings()

	err := cluster.discovery.Close()
	require.NoError(t, err)

	_, err = cluster.discover(context.Background())
	require.Error(t, err)
	require.Zero(t, a.discovers.Load())
}

// Closing the client while requests are running must not panic, and must be
// clean under the race detector.
func TestDiscoveryClientCloseDuringRequests(t *testing.T) {
	for _, rand2 := range []bool{false, true} {
		for iteration := 0; iteration != 200; iteration++ {
			cluster := startTestCluster(
				t,
				DiscoveryClientOpts{
					UseRand2Balancing: rand2,
					Rand2PingPeriod:   time.Millisecond,
					HardTimeout:       100 * time.Millisecond,
				},
				&testNode{name: "a"},
				&testNode{name: "b"},
				&testNode{name: "c"},
			)

			var wg sync.WaitGroup

			for i := 0; i != 8; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()

					// an error is expected once the client is closed
					_ = describeVolume(context.TODO(), cluster.discovery)
				}()
			}

			_ = cluster.discovery.Close()
			wg.Wait()
		}
	}
}

////////////////////////////////////////////////////////////////////////////////

func TestDiscoveryClientBalancersOptions(t *testing.T) {
	balancers := newBalancers(nil, &DiscoveryClientOpts{}, newStderrLog())

	require.Equal(t, 15*time.Second, balancers.softTimeout)
	require.Equal(t, time.Second, balancers.rand2PingPeriod)
	require.Equal(t, 2*time.Second, balancers.rand2PingTimeout)

	balancers = newBalancers(
		nil,
		&DiscoveryClientOpts{
			SoftTimeout:      time.Minute,
			Rand2PingPeriod:  2 * time.Minute,
			Rand2PingTimeout: 3 * time.Minute,
		},
		newStderrLog(),
	)

	require.Equal(t, time.Minute, balancers.softTimeout)
	require.Equal(t, 2*time.Minute, balancers.rand2PingPeriod)
	require.Equal(t, 3*time.Minute, balancers.rand2PingTimeout)
}
