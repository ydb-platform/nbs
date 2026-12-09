package client

import (
	"errors"
	"fmt"
	"log"
	"math/rand"
	"os"
	"reflect"
	"runtime/pprof"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	protos "github.com/ydb-platform/nbs/cloud/blockstore/public/api/protos"
	"golang.org/x/net/context"
)

////////////////////////////////////////////////////////////////////////////////

type testStats struct {
	requestsCount int
	aliveClients  int
	slowRequests  int
}

type testClientImpl struct {
	testClient

	name string

	fire       chan struct{}
	hasRequest chan *testClientImpl
}

type testEnv struct {
	hasRequest chan *testClientImpl
	clients    map[string]*testClientImpl
}

func newStderrLog() Logger {
	return NewLog(log.New(os.Stderr, "", log.Lmicroseconds), LOG_DEBUG)
}

func newGoodClient(
	name string,
	hasRequest chan *testClientImpl,
	stats *testStats,
) *testClientImpl {

	c := &testClientImpl{
		testClient: testClient{
			CloseHandlerFunc: func() error {
				stats.aliveClients--
				return nil
			},
		},
		name:       name,
		hasRequest: hasRequest,
	}

	c.DescribeVolumeHandler = func(
		ctx context.Context,
		req *protos.TDescribeVolumeRequest,
	) (*protos.TDescribeVolumeResponse, error) {
		stats.requestsCount += 1
		c.hasRequest <- c
		return &protos.TDescribeVolumeResponse{}, nil
	}

	return c
}

func newSlowClient(
	name string,
	hasRequest chan *testClientImpl,
	stats *testStats,
) *testClientImpl {

	c := &testClientImpl{
		testClient: testClient{
			CloseHandlerFunc: func() error {
				stats.aliveClients--
				return nil
			},
		},
		name:       name,
		fire:       make(chan struct{}),
		hasRequest: hasRequest,
	}

	c.DescribeVolumeHandler = func(
		ctx context.Context,
		req *protos.TDescribeVolumeRequest,
	) (*protos.TDescribeVolumeResponse, error) {
		stats.requestsCount += 1
		c.hasRequest <- c

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.fire:
			return nil, &ClientError{
				Code: E_REJECTED,
			}
		}
	}

	return c
}

func newBadClient(
	name string,
	hasRequest chan *testClientImpl,
	stats *testStats,
) *testClientImpl {

	c := &testClientImpl{
		testClient: testClient{
			CloseHandlerFunc: func() error {
				stats.aliveClients--
				return nil
			},
		},
		name:       name,
		hasRequest: hasRequest,
	}

	c.DescribeVolumeHandler = func(
		ctx context.Context,
		req *protos.TDescribeVolumeRequest,
	) (*protos.TDescribeVolumeResponse, error) {
		stats.requestsCount += 1
		c.hasRequest <- c

		return nil, &ClientError{
			Code: E_REJECTED,
		}
	}

	return c
}

func describeVolume(ctx context.Context, client ClientIface) error {
	_, err := client.DescribeVolume(
		ctx,
		&protos.TDescribeVolumeRequest{},
	)
	return err
}

func createBalancer(hosts ...[]string) ClientIface {
	snapshots := [][]*instanceAddress{}

	for _, ls := range hosts {
		snapshot := []*instanceAddress{}
		for _, host := range ls {
			snapshot = append(snapshot, &instanceAddress{
				Host: host,
			})
		}

		snapshots = append(snapshots, snapshot)
	}

	idx := 0
	return &testClient{
		DiscoverInstancesHandler: func(
			ctx context.Context,
			req *protos.TDiscoverInstancesRequest,
		) (*protos.TDiscoverInstancesResponse, error) {
			resp := &protos.TDiscoverInstancesResponse{}

			if idx < len(snapshots) {
				resp.Instances = snapshots[idx]
				idx++
			}

			if int(req.Limit) < len(resp.Instances) {
				resp.Instances = resp.Instances[:req.Limit]
			}

			return resp, nil
		},
		PingHandler: func(
			ctx context.Context,
			req *protos.TPingRequest,
		) (*protos.TPingResponse, error) {
			return &protos.TPingResponse{}, nil
		},
	}
}

func createSlowBalancer(delay time.Duration, hosts ...string) ClientIface {
	instances := []*instanceAddress{}
	for _, host := range hosts {
		instances = append(instances, &instanceAddress{Host: host})
	}

	return &testClient{
		DiscoverInstancesHandler: func(
			ctx context.Context,
			req *protos.TDiscoverInstancesRequest,
		) (*protos.TDiscoverInstancesResponse, error) {
			resp := &protos.TDiscoverInstancesResponse{}
			resp.Instances = instances

			if int(req.Limit) < len(resp.Instances) {
				resp.Instances = resp.Instances[:req.Limit]
			}

			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(delay):
				return resp, nil
			}
		},
		PingHandler: func(
			ctx context.Context,
			req *protos.TPingRequest,
		) (*protos.TPingResponse, error) {

			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(delay):
				return &protos.TPingResponse{}, nil
			}
		},
	}
}

func eventuallyEq(t *testing.T, value *atomic.Int64, expected int64) {
	t.Helper()
	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) {
		if value.Load() == expected {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Errorf("timed out waiting for value to equal %d, got %d", expected, value.Load())
}

func testDiscoveryClientLimit(t *testing.T, failExpected bool) {
	balancer := createSlowBalancer(100*time.Millisecond, "bad-1", "bad-2", "good")

	opts := &DiscoveryClientOpts{}

	if failExpected {
		opts.HardTimeout = 1 * time.Second
		opts.Limit = 2
	}

	stats := testStats{}

	factory := func(host string, _ uint32) (ClientIface, error) {
		stats.aliveClients++
		if strings.HasPrefix(host, "good") {
			return &testClient{
				CloseHandlerFunc: func() error {
					stats.aliveClients--
					return nil
				},
				DescribeVolumeHandler: func(
					ctx context.Context,
					req *protos.TDescribeVolumeRequest,
				) (*protos.TDescribeVolumeResponse, error) {
					stats.requestsCount++
					return &protos.TDescribeVolumeResponse{}, nil
				},
			}, nil
		}

		return &testClient{
			CloseHandlerFunc: func() error {
				stats.aliveClients--
				return nil
			},
			DescribeVolumeHandler: func(
				ctx context.Context,
				req *protos.TDescribeVolumeRequest,
			) (*protos.TDescribeVolumeResponse, error) {
				stats.requestsCount++
				return nil, &ClientError{
					Code: E_REJECTED,
				}
			},
		}, nil
	}

	logger := newStderrLog()

	discovery := newDiscoveryClient([]ClientIface{balancer}, opts, factory, logger, false)

	err := describeVolume(context.TODO(), discovery)

	if !failExpected && err != nil {
		t.Error(err)
	}

	if failExpected && err == nil {
		t.Errorf("Unexpectedly missing error")
	}

	_ = discovery.Close()
	if stats.aliveClients != 0 {
		t.Fatalf("client leak detected: %d", stats.aliveClients)
	}
}

type planFn = func(env testEnv) error
type testPlan = []planFn

func request_to(host string) planFn {
	return func(env testEnv) error {
		c := <-env.hasRequest

		if c.name != host {
			return fmt.Errorf("unexpected request: %v, expected: %v", c.name, host)
		}

		return nil
	}
}

func response_from(host string) planFn {
	return func(env testEnv) error {
		c := env.clients[host]
		c.fire <- struct{}{}
		close(c.fire)

		return nil
	}
}

func fire_deadline() planFn {
	return nil
}

func testDiscoveryClientSoftTimeoutSimple(
	t *testing.T,
	instances [][]string,
	expectedRequestsCount int, plan testPlan,
	failExpected bool,
) {
	balancer := createBalancer(instances...)

	ctx, cancelCtx := context.WithCancel(context.Background())
	defer cancelCtx()

	opts := &DiscoveryClientOpts{
		HardTimeout: 100 * time.Second,
		SoftTimeout: 100 * time.Millisecond,
		Limit:       uint32(len(instances[0])),
	}

	stats := testStats{}

	env := testEnv{
		hasRequest: make(chan *testClientImpl),
		clients:    map[string]*testClientImpl{},
	}

	for _, host := range instances[0] {
		if host == "broken" {
			continue
		}

		if host == "good" {
			env.clients[host] = newGoodClient(host, env.hasRequest, &stats)
			continue
		}

		if strings.HasPrefix(host, "bad") {
			env.clients[host] = newBadClient(host, env.hasRequest, &stats)
			continue
		}

		env.clients[host] = newSlowClient(host, env.hasRequest, &stats)
	}

	factory := func(host string, _ uint32) (ClientIface, error) {
		if host == "broken" {
			return nil, errors.New("broken client")
		}

		stats.aliveClients++

		return env.clients[host], nil
	}

	logger := newStderrLog()
	discovery := newDiscoveryClient([]ClientIface{balancer}, opts, factory, logger, false)

	done := make(chan error)

	go func() {
		done <- describeVolume(ctx, discovery)
		close(done)
	}()

	for _, fn := range plan {
		if fn == nil {
			cancelCtx()
			break
		}
		err := fn(env)
		if err != nil {
			t.Error(err)
		}
	}

	err := <-done

	if !failExpected && err != nil {
		t.Error(err)
	}

	if failExpected && err == nil {
		t.Errorf("Unexpectedly missing error")
	}

	if stats.requestsCount != expectedRequestsCount {
		t.Fatalf(
			"Unexpected requests count: %d. Expected %d",
			stats.requestsCount,
			expectedRequestsCount,
		)
	}

	_ = discovery.Close()
	if stats.aliveClients != 0 {
		t.Fatalf("client leak detected: %d", stats.aliveClients)
	}
}

func testDiscoveryClientDiscover(
	t *testing.T,
	failExpected bool,
) {
	stats := testStats{}

	factory := func(host string, _ uint32) (ClientIface, error) {
		stats.aliveClients++

		if host == "good" {
			return &testClient{
				CloseHandlerFunc: func() error {
					stats.aliveClients--
					return nil
				},
				PingHandler: func(
					ctx context.Context,
					req *protos.TPingRequest,
				) (*protos.TPingResponse, error) {
					stats.requestsCount++
					return &protos.TPingResponse{}, nil
				},
				DescribeVolumeHandler: func(
					ctx context.Context,
					req *protos.TDescribeVolumeRequest,
				) (*protos.TDescribeVolumeResponse, error) {
					stats.requestsCount++
					return &protos.TDescribeVolumeResponse{
						Volume: &protos.TVolume{},
					}, nil
				},
			}, nil
		}

		return &testClient{
			CloseHandlerFunc: func() error {
				stats.aliveClients--
				return nil
			},
			PingHandler: func(
				ctx context.Context,
				req *protos.TPingRequest,
			) (*protos.TPingResponse, error) {
				stats.requestsCount++
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(100 * time.Millisecond):
					return nil, &ClientError{
						Code: E_REJECTED,
					}
				}
			},
		}, nil
	}

	balancer := createSlowBalancer(1*time.Millisecond, "bad-1", "bad-2", "good")

	opts := &DiscoveryClientOpts{}

	if failExpected {
		opts.HardTimeout = 1 * time.Second
		opts.Limit = 2
	}

	logger := newStderrLog()
	impl := newDiscoveryClient([]ClientIface{balancer}, opts, factory, logger, false)

	discovery := &DiscoveryClient{
		safeClient{impl},
	}

	client, host, err := discovery.DiscoverInstance(context.TODO())

	if !failExpected && err != nil {
		t.Error(err)
	}

	if failExpected && err == nil {
		t.Errorf("Unexpectedly missing error")
	}

	if !failExpected && host != "good" {
		t.Errorf("Unexpected host %v", host)
	}

	if !failExpected {
		_, err = client.DescribeVolume(
			context.TODO(),
			"disk-id",
		)

		if err != nil {
			t.Error(err)
		}

		_ = client.Close()
	}

	_ = discovery.Close()

	if stats.aliveClients != 0 {
		t.Fatalf("client leak detected: %d", stats.aliveClients)
	}
}

////////////////////////////////////////////////////////////////////////////////

func TestDiscoveryClientLimitFail(t *testing.T) {
	testDiscoveryClientLimit(t, true)
}

func TestDiscoveryClientLimitSuccess(t *testing.T) {
	testDiscoveryClientLimit(t, false)
}

func TestDiscoveryClientNoRetriableError(t *testing.T) {
	balancer := createBalancer([]string{"bad", "good"})

	aliveClients := 0

	factory := func(host string, _ uint32) (ClientIface, error) {
		aliveClients++
		if host == "good" {
			return &testClient{
				CloseHandlerFunc: func() error {
					aliveClients--
					return nil
				},
			}, nil
		}

		return &testClient{
			CloseHandlerFunc: func() error {
				aliveClients--
				return nil
			},
			DescribeVolumeHandler: func(
				ctx context.Context,
				req *protos.TDescribeVolumeRequest,
			) (*protos.TDescribeVolumeResponse, error) {
				return nil, &ClientError{
					Code: E_INVALID_STATE,
				}
			},
		}, nil
	}

	opts := &DiscoveryClientOpts{}
	logger := newStderrLog()
	discovery := newDiscoveryClient([]ClientIface{balancer}, opts, factory, logger, false)

	err := describeVolume(context.TODO(), discovery)

	if err == nil {
		t.Errorf("Unexpectedly missing error")
	}

	if GetClientError(err).Code != E_INVALID_STATE {
		t.Errorf("Unexpected error code %v", err)
	}

	_ = discovery.Close()
	if aliveClients != 0 {
		t.Fatalf("client leak detected: %d", aliveClients)
	}
}

func TestDiscoveryClientVolatileNetwork(t *testing.T) {
	alive := map[string]bool{
		"host-1": false,
		"host-2": false,
		"host-3": true,
		"host-4": true,
	}

	balancer := createBalancer(
		[]string{
			"host-1",
			"host-2",
			"host-3",
		},
		[]string{
			"host-1",
			"host-3",
			"host-4",
		},
	)

	route := []string{}

	aliveClients := 0

	factory := func(host string, _ uint32) (ClientIface, error) {
		aliveClients++
		return &testClient{
			CloseHandlerFunc: func() error {
				aliveClients--
				return nil
			},
			DescribeVolumeHandler: func(
				ctx context.Context,
				req *protos.TDescribeVolumeRequest,
			) (*protos.TDescribeVolumeResponse, error) {
				route = append(route, host)

				if alive[host] {
					return &protos.TDescribeVolumeResponse{}, nil
				}

				return nil, &ClientError{
					Code: E_REJECTED,
				}
			},
		}, nil
	}

	opts := &DiscoveryClientOpts{}
	logger := newStderrLog()
	discovery := newDiscoveryClient([]ClientIface{balancer}, opts, factory, logger, false)

	shoot := func() {
		err := describeVolume(context.TODO(), discovery)
		if err != nil {
			t.Error(err)
		}
	}

	shoot()

	alive["host-3"] = false

	shoot()

	expectedRoute := []string{
		"host-1", "host-2", "host-3", "host-1", "host-3", "host-4",
	}

	if !reflect.DeepEqual(route, expectedRoute) {
		t.Fatalf(
			"Unexpected route %v. Expected %v",
			route,
			expectedRoute,
		)
	}

	_ = discovery.Close()
	if aliveClients != 0 {
		t.Fatalf("client leak detected: %d", aliveClients)
	}
}

func TestDiscoveryClientEmptyInstances(t *testing.T) {
	balancer := createSlowBalancer(100 * time.Millisecond)

	aliveClients := 0
	opts := &DiscoveryClientOpts{
		HardTimeout: 1 * time.Second,
	}
	factory := func(_ string, _ uint32) (ClientIface, error) {
		aliveClients++
		return &testClient{
			CloseHandlerFunc: func() error {
				aliveClients--
				return nil
			},
		}, nil
	}

	logger := newStderrLog()
	discovery := newDiscoveryClient([]ClientIface{balancer}, opts, factory, logger, false)

	err := describeVolume(context.TODO(), discovery)
	if err == nil {
		t.Errorf("Unexpectedly missing error")
	}

	_ = discovery.Close()
	if aliveClients != 0 {
		t.Fatalf("client leak detected: %d", aliveClients)
	}
}

func TestDiscoveryClientGoodOne(t *testing.T) {
	balancer := &testClient{
		DiscoverInstancesHandler: func(
			ctx context.Context,
			req *protos.TDiscoverInstancesRequest,
		) (*protos.TDiscoverInstancesResponse, error) {
			resp := &protos.TDiscoverInstancesResponse{}

			resp.Instances = []*instanceAddress{
				&instanceAddress{
					Host: "good",
				}}

			return resp, nil
		},
		PingHandler: func(
			ctx context.Context,
			req *protos.TPingRequest,
		) (*protos.TPingResponse, error) {
			return &protos.TPingResponse{}, nil
		},
	}

	requestsCount := 0
	aliveClients := 0
	opts := &DiscoveryClientOpts{}
	factory := func(_ string, _ uint32) (ClientIface, error) {
		aliveClients++
		return &testClient{
			CloseHandlerFunc: func() error {
				aliveClients--
				return nil
			},
			DescribeVolumeHandler: func(
				ctx context.Context,
				req *protos.TDescribeVolumeRequest,
			) (*protos.TDescribeVolumeResponse, error) {
				requestsCount++
				return &protos.TDescribeVolumeResponse{}, nil
			},
		}, nil
	}

	logger := newStderrLog()
	discovery := newDiscoveryClient([]ClientIface{balancer}, opts, factory, logger, false)

	describeRequests := 10

	for i := 0; i != describeRequests; i++ {
		err := describeVolume(context.TODO(), discovery)
		if err != nil {
			t.Error(err)
		}
	}

	if requestsCount != describeRequests {
		t.Fatalf(
			"Unexpected requests count: %d. Expected %d",
			requestsCount,
			describeRequests,
		)
	}

	_ = discovery.Close()
	if aliveClients != 0 {
		t.Fatalf("client leak detected: %d", aliveClients)
	}
}

func TestDiscoveryClientHardTimeout(t *testing.T) {
	balancer := createBalancer([]string{
		"slow-1",
		"slow-2",
		"good",
	})

	opts := &DiscoveryClientOpts{
		HardTimeout: 1500 * time.Millisecond,
	}

	requestsCount := 0
	aliveClients := 0

	factory := func(host string, _ uint32) (ClientIface, error) {
		aliveClients++
		if host == "good" {
			return &testClient{
				CloseHandlerFunc: func() error {
					aliveClients--
					return nil
				},
				DescribeVolumeHandler: func(
					ctx context.Context,
					req *protos.TDescribeVolumeRequest,
				) (*protos.TDescribeVolumeResponse, error) {
					requestsCount++
					return &protos.TDescribeVolumeResponse{}, nil
				},
			}, nil
		}
		return &testClient{
			CloseHandlerFunc: func() error {
				aliveClients--
				return nil
			},
			DescribeVolumeHandler: func(
				ctx context.Context,
				req *protos.TDescribeVolumeRequest,
			) (*protos.TDescribeVolumeResponse, error) {
				requestsCount++
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(900 * time.Millisecond):
					return nil, &ClientError{
						Code: E_REJECTED,
					}
				}
			},
		}, nil
	}

	logger := newStderrLog()
	discovery := newDiscoveryClient([]ClientIface{balancer}, opts, factory, logger, false)

	err := describeVolume(context.TODO(), discovery)

	if err == nil {
		t.Errorf("Unexpectedly missing error")
	}

	var cerr *ClientError
	if !errors.As(err, &cerr) {
		t.Errorf("Unexpected error type: %v", err)
	}

	if cerr == nil || cerr.Code != E_TIMEOUT {
		t.Errorf("Unexpected error code: %v", cerr)
	}

	expectedRequestsCount := 2 // slow-1 & slow-2

	if requestsCount != expectedRequestsCount {
		t.Fatalf(
			"Unexpected requests count: %d. Expected %d",
			requestsCount,
			expectedRequestsCount,
		)
	}

	_ = discovery.Close()
	if aliveClients != 0 {
		t.Fatalf("client leak detected: %d", aliveClients)
	}
}

func TestDiscoveryClientSoftTimeout1(t *testing.T) {
	testDiscoveryClientSoftTimeoutSimple(t,
		[][]string{
			[]string{
				"ugly",
				"good",
			},
			[]string{
				"good",
				"ugly",
			},
		},
		2,
		testPlan{
			request_to("ugly"),
			request_to("good"),
		},
		false,
	)
}

func TestDiscoveryClientSoftTimeout2(t *testing.T) {
	testDiscoveryClientSoftTimeoutSimple(
		t,
		[][]string{
			[]string{
				"bad",
				"ugly",
				"good",
			},
			[]string{
				"good",
				"ugly",
				"bad",
			},
		},
		3,
		testPlan{
			request_to("bad"),
			request_to("ugly"),
			request_to("good"),
		},
		false,
	)
}

func TestDiscoveryClientSoftTimeout3(t *testing.T) {
	testDiscoveryClientSoftTimeoutSimple(
		t,
		[][]string{
			[]string{
				"ugly-1",
				"good",
				"ugly-2",
			},
			[]string{
				"ugly-2",
				"good",
				"ugly-1",
			},
		},
		3,
		testPlan{
			request_to("ugly-1"),
			request_to("ugly-2"),
			response_from("ugly-1"),
			response_from("ugly-2"),
			request_to("good"),
		},
		false,
	)
}

func TestDiscoveryClientSoftTimeout4(t *testing.T) {
	testDiscoveryClientSoftTimeoutSimple(
		t,
		[][]string{
			[]string{
				"ugly",
				"bad",
				"good",
			},
			[]string{
				"bad",
				"good",
				"ugly",
			},
		},
		2,
		testPlan{
			request_to("ugly"),
			request_to("bad"),
			fire_deadline(),
		},
		true, // a good one can't help
	)
}

func TestDiscoveryClientSoftTimeout5(t *testing.T) {
	testDiscoveryClientSoftTimeoutSimple(t,
		[][]string{
			[]string{
				"ugly",
				"broken",
				"good",
			},
			[]string{
				"good",
				"ugly",
				"broken",
			},
		},
		2,
		testPlan{
			request_to("ugly"),
			request_to("good"),
		},
		false,
	)
}

func TestDiscoveryClientDiscoverFail(t *testing.T) {
	testDiscoveryClientDiscover(t, true)
}

func TestDiscoveryClientDiscoverSuccess(t *testing.T) {
	testDiscoveryClientDiscover(t, false)
}

func testFindClosest(t *testing.T, endpoints []string, expected string, timeout time.Duration) {
	clients := make([]ClientIface, 0)
	names := make(map[ClientIface]string)

	addClient := func(
		name string,
		delay time.Duration,
		res *protos.TPingResponse,
		err error,
	) {
		ping := func(
			ctx context.Context,
			req *protos.TPingRequest,
		) (*protos.TPingResponse, error) {
			time.Sleep(delay * time.Millisecond) // TODO mock timer
			return res, err
		}
		client := &testClient{PingHandler: ping}
		clients = append(clients, client)
		names[client] = name
	}

	for _, endpoint := range endpoints {
		var host string
		var delay int

		_, err := fmt.Sscanf(endpoint, "%s %d", &host, &delay)

		if err != nil {
			continue
		}

		if host == "good" {
			addClient(endpoint, time.Duration(delay), &protos.TPingResponse{}, nil)
		}

		if host == "bad" {
			addClient(endpoint, time.Duration(delay), nil, &ClientError{Code: E_FAIL})
		}
	}

	ctx, cancel := context.WithTimeout(context.TODO(), timeout*time.Millisecond)
	defer cancel()

	val_chan := make(chan ClientIface)
	err_chan := make(chan error)

	go func() {
		val, err := findClosestBalancer(ctx, clients)
		val_chan <- val
		err_chan <- err
	}()

	val := names[<-val_chan]
	err := <-err_chan

	if val != expected {
		t.Errorf("Expected: %v, got: %v", expected, val)
	}

	if val == "" && err == nil {
		t.Errorf("Error must be set")
	}

	if val != "" && err != nil {
		t.Errorf("Error must be %v", nil)
	}
}

func TestFindClosestSuccess(t *testing.T) {
	testFindClosest(t, []string{"unknown", "bad 100", "good 100", "good 200"}, "good 100", 250)
}

func TestFindClosestTimeoutError(t *testing.T) {
	testFindClosest(t, []string{"bad 100", "good 200"}, "", 150)
}

func TestFindClosestPingError(t *testing.T) {
	testFindClosest(t, []string{"bad 100", "bad 200"}, "", 250)
}

func TestFindClosestClientCreationError(t *testing.T) {
	testFindClosest(t, []string{"unknown"}, "", 250)
}

func TestFindClosestNoEndpointsError(t *testing.T) {
	testFindClosest(t, []string{}, "", 250)
}

func TestDiscoveryClientSlowBalancers(t *testing.T) {
	b1 := createSlowBalancer(100*time.Second, "bad-1", "bad-2", "bad-3")
	b2 := createBalancer(
		[]string{
			"bad-1", "bad-2", "good",
		},
		[]string{
			"good", "bad-1", "bad-2",
		},
	)
	b3 := createSlowBalancer(1*time.Millisecond, "bad-1", "bad-2", "bad-3")

	opts := &DiscoveryClientOpts{
		SoftTimeout: 1 * time.Second,
	}

	requests := 0

	factory := func(host string, _ uint32) (ClientIface, error) {
		if strings.HasPrefix(host, "good") {
			return &testClient{
				DescribeVolumeHandler: func(
					ctx context.Context,
					req *protos.TDescribeVolumeRequest,
				) (*protos.TDescribeVolumeResponse, error) {
					requests++
					return &protos.TDescribeVolumeResponse{}, nil
				},
			}, nil
		}

		return &testClient{
			DescribeVolumeHandler: func(
				ctx context.Context,
				req *protos.TDescribeVolumeRequest,
			) (*protos.TDescribeVolumeResponse, error) {
				requests++
				return nil, &ClientError{
					Code: E_REJECTED,
				}
			},
		}, nil
	}

	rand.Seed(1)

	logger := newStderrLog()
	discovery := newDiscoveryClient([]ClientIface{b1, b2, b3}, opts, factory, logger, false)

	err := describeVolume(context.TODO(), discovery)

	if err != nil {
		t.Error(err)
	}

	// bad-1, bad-2, good
	if requests != 3 {
		t.Errorf("Unexpectedly requests %v (expected: 3)", requests)
	}

	err = describeVolume(context.TODO(), discovery)

	if err != nil {
		t.Error(err)
	}

	// good
	if requests != 4 {
		t.Errorf("Unexpectedly requests %v (expected: 4)", requests)
	}
}

func TestDiscoveryClientCachedBalancers(t *testing.T) {

	type balancerState struct {
		pings       atomic.Int64
		maxPings    int64
		requests    atomic.Int64
		maxRequests int64
		delay       time.Duration
	}

	createBalancer := func(state *balancerState) ClientIface {
		return &testClient{
			DiscoverInstancesHandler: func(
				ctx context.Context,
				req *protos.TDiscoverInstancesRequest,
			) (*protos.TDiscoverInstancesResponse, error) {

				requests := state.requests.Add(1)

				if state.maxRequests > 0 && requests >= state.maxRequests {
					return nil, &ClientError{
						Code:    E_REJECTED,
						Message: "too many requests",
					}
				}

				resp := &protos.TDiscoverInstancesResponse{
					Instances: []*instanceAddress{
						&instanceAddress{
							Host: "good",
						},
					},
				}
				return resp, nil
			},
			PingHandler: func(
				ctx context.Context,
				req *protos.TPingRequest,
			) (*protos.TPingResponse, error) {

				pings := state.pings.Add(1)

				if state.delay != 0 {
					<-time.After(state.delay)
				}

				if state.maxPings > 0 && pings >= state.maxPings {
					return nil, &ClientError{
						Code:    E_REJECTED,
						Message: "too many pings",
					}
				}
				return &protos.TPingResponse{}, nil
			},
		}
	}

	fooState := balancerState{
		maxPings:    2,
		maxRequests: 2,
	}
	barState := balancerState{
		delay: 10 * time.Millisecond,
	}

	foo := createBalancer(&fooState)
	bar := createBalancer(&barState)

	opts := &DiscoveryClientOpts{}
	logger := newStderrLog()

	discovery := newDiscoveryClient(
		[]ClientIface{
			foo,
			bar,
		},
		opts,
		func(_ string, _ uint32) (ClientIface, error) {
			return &testClient{
				CloseHandlerFunc: func() error {
					return nil
				},
				DescribeVolumeHandler: func(
					ctx context.Context,
					req *protos.TDescribeVolumeRequest,
				) (*protos.TDescribeVolumeResponse, error) {
					return &protos.TDescribeVolumeResponse{}, nil
				},
			}, nil
		},
		logger,
		false,
	)

	// find closest -> foo
	err := describeVolume(context.TODO(), discovery)
	if err != nil {
		t.Error(err)
	}

	eventuallyEq(t, &fooState.pings, 1)
	eventuallyEq(t, &barState.pings, 1)

	eventuallyEq(t, &fooState.requests, 1)
	eventuallyEq(t, &barState.requests, 0)

	// uses cashed balancer `foo` & gets error
	// then find closest -> bar & sends discovery request to `bar`
	err = describeVolume(context.TODO(), discovery)
	if err != nil {
		t.Error(err)
	}

	eventuallyEq(t, &fooState.pings, 2)
	eventuallyEq(t, &barState.pings, 2)

	eventuallyEq(t, &fooState.requests, 2)
	eventuallyEq(t, &barState.requests, 1)

	// uses `bar`
	err = describeVolume(context.TODO(), discovery)
	if err != nil {
		t.Error(err)
	}

	eventuallyEq(t, &fooState.pings, 2)
	eventuallyEq(t, &barState.pings, 2)

	eventuallyEq(t, &fooState.requests, 2)
	eventuallyEq(t, &barState.requests, 2)
}

////////////////////////////////////////////////////////////////////////////////

// testNode is a server without discovery configured: as a balancer it
// discovers a single instance, itself.
type testNode struct {
	name          string
	pingDelay     time.Duration
	pingHangs     bool   // ping waits until cancelled
	discoverError uint32 // discovery fails with this code
	discoverHangs bool   // discovery waits until cancelled
	opFailures    int64  // DescribeVolume is rejected this many times

	// Tests change these while the client is pinging the node: see setLoad
	// and setPingFails.
	mutex     sync.Mutex
	load      uint64
	pingFails bool // ping is rejected

	pings     atomic.Int64
	discovers atomic.Int64
	ops       atomic.Int64
}

func (node *testNode) setLoad(load uint64) {
	node.mutex.Lock()
	defer node.mutex.Unlock()

	node.load = load
}

func (node *testNode) setPingFails(pingFails bool) {
	node.mutex.Lock()
	defer node.mutex.Unlock()

	node.pingFails = pingFails
}

func (node *testNode) pingState() (load uint64, pingFails bool) {
	node.mutex.Lock()
	defer node.mutex.Unlock()

	return node.load, node.pingFails
}

func (node *testNode) balancerClient() ClientIface {
	return &testClient{
		PingHandler: func(
			ctx context.Context,
			req *protos.TPingRequest,
		) (*protos.TPingResponse, error) {

			node.pings.Add(1)

			if node.pingHangs {
				<-ctx.Done()
				return nil, ctx.Err()
			}

			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(node.pingDelay):
			}

			load, pingFails := node.pingState()
			if pingFails {
				return nil, &ClientError{Code: E_REJECTED}
			}

			return &protos.TPingResponse{LastByteCount: load}, nil
		},
		DiscoverInstancesHandler: func(
			ctx context.Context,
			req *protos.TDiscoverInstancesRequest,
		) (*protos.TDiscoverInstancesResponse, error) {

			node.discovers.Add(1)

			if node.discoverHangs {
				<-ctx.Done()
				return nil, &ClientError{Code: E_GRPC_DEADLINE_EXCEEDED}
			}

			if node.discoverError != 0 {
				return nil, &ClientError{Code: node.discoverError}
			}

			return &protos.TDiscoverInstancesResponse{
				Instances: []*instanceAddress{{Host: node.name}},
			}, nil
		},
	}
}

type nodeCounts = map[string]int64

type testCluster struct {
	nodes []*testNode
	// The order in which rand2 draws the available nodes: it compares the
	// first two. Random if nil.
	drawOrder []int

	balancers      []ClientIface // of the nodes, in the same order
	mutex          sync.Mutex
	route          []string     // nodes that got DescribeVolume, in order
	draws          atomic.Int64 // times rand2 drew two nodes
	clientsCreated atomic.Int64 // not counting the balancers' clients
}

func (cluster *testCluster) instanceClient(node *testNode) ClientIface {
	return &testClient{
		DescribeVolumeHandler: func(
			ctx context.Context,
			req *protos.TDescribeVolumeRequest,
		) (*protos.TDescribeVolumeResponse, error) {

			cluster.mutex.Lock()
			cluster.route = append(cluster.route, node.name)
			cluster.mutex.Unlock()

			if node.ops.Add(1) <= node.opFailures {
				return nil, &ClientError{Code: E_REJECTED}
			}

			return &protos.TDescribeVolumeResponse{}, nil
		},
	}
}

// newDiscoveryClient creates a client for the cluster. It gets closed when the
// test ends.
func (cluster *testCluster) newDiscoveryClient(
	t *testing.T,
	opts *DiscoveryClientOpts,
) ClientIface {

	nodes := map[string]*testNode{}
	for _, node := range cluster.nodes {
		cluster.balancers = append(cluster.balancers, node.balancerClient())
		nodes[node.name] = node
	}

	factory := func(host string, port uint32) (ClientIface, error) {
		cluster.clientsCreated.Add(1)
		return cluster.instanceClient(nodes[host]), nil
	}

	discovery := newDiscoveryClient(
		cluster.balancers,
		opts,
		factory,
		newStderrLog(),
		false,
	)

	discovery.(*discoveryClient).balancers.randPerm = func(n int) []int {
		cluster.draws.Add(1)

		if cluster.drawOrder == nil {
			return rand.Perm(n)
		}

		// fewer nodes may be available than drawOrder was written for
		order := []int{}
		for _, i := range cluster.drawOrder {
			if i < n {
				order = append(order, i)
			}
		}
		return order
	}

	t.Cleanup(func() { _ = discovery.Close() })

	return discovery
}

// availableBalancers returns the balancers that the client considers
// available, and their loads.
func availableBalancers(discovery ClientIface) map[ClientIface]uint64 {
	balancers := discovery.(*discoveryClient).balancers

	balancers.mutex.Lock()
	defer balancers.mutex.Unlock()

	loads := map[ClientIface]uint64{}
	for balancer, load := range balancers.loads {
		loads[balancer] = load
	}

	return loads
}

// waitForPings waits until the background pings have told the client the
// current state of every node: whether it's available and how loaded it is.
func (cluster *testCluster) waitForPings(
	t *testing.T,
	discovery ClientIface,
) {

	expected := map[ClientIface]uint64{}
	for i, node := range cluster.nodes {
		load, pingFails := node.pingState()
		if !pingFails && !node.pingHangs {
			expected[cluster.balancers[i]] = load
		}
	}

	require.Eventually(t, func() bool {
		return reflect.DeepEqual(expected, availableBalancers(discovery))
	}, 5*time.Second, time.Millisecond)
}

func (cluster *testCluster) pings() nodeCounts {
	counts := nodeCounts{}
	for _, node := range cluster.nodes {
		if pings := node.pings.Load(); pings != 0 {
			counts[node.name] = pings
		}
	}
	return counts
}

func (cluster *testCluster) discovers() nodeCounts {
	counts := nodeCounts{}
	for _, node := range cluster.nodes {
		if discovers := node.discovers.Load(); discovers != 0 {
			counts[node.name] = discovers
		}
	}
	return counts
}

func TestDiscoveryClientRand2PicksLessLoadedBalancer(t *testing.T) {
	for _, tc := range []struct {
		drawOrder []int
		expected  string
	}{
		{drawOrder: []int{0, 1, 2}, expected: "b"}, // a vs b
		{drawOrder: []int{2, 0, 1}, expected: "c"}, // c vs a
		{drawOrder: []int{1, 2, 0}, expected: "b"}, // b vs c
	} {
		cluster := &testCluster{
			nodes: []*testNode{
				{name: "a", load: 300},
				{name: "b", load: 100},
				{name: "c", load: 200},
			},
			drawOrder: tc.drawOrder,
		}

		discovery := cluster.newDiscoveryClient(
			t,
			&DiscoveryClientOpts{UseRand2Balancing: true},
		)
		cluster.waitForPings(t, discovery)

		err := describeVolume(context.TODO(), discovery)
		require.NoError(t, err)

		require.Equal(t, []string{tc.expected}, cluster.route)
		require.Equal(t, nodeCounts{tc.expected: 1}, cluster.discovers())
		// balancers are pinged through their own clients: the only new client
		// is the one for the request
		require.EqualValues(t, 1, cluster.clientsCreated.Load())
	}
}

func TestDiscoveryClientRand2SpreadsLoad(t *testing.T) {
	cluster := &testCluster{nodes: []*testNode{
		{name: "low", load: 10},
		{name: "mid", load: 20},
		{name: "high", load: 30},
	}}

	discovery := cluster.newDiscoveryClient(
		t,
		&DiscoveryClientOpts{
			UseRand2Balancing: true,
			Rand2PingPeriod:   time.Hour,
		},
	)
	cluster.waitForPings(t, discovery)

	requests := 300

	for i := 0; i != requests; i++ {
		err := describeVolume(context.TODO(), discovery)
		require.NoError(t, err)
	}

	// the most loaded balancer never wins; the others are both used
	discovers := cluster.discovers()
	require.NotZero(t, discovers["low"])
	require.NotZero(t, discovers["mid"])
	require.Zero(t, discovers["high"])
	require.EqualValues(t, requests, discovers["low"]+discovers["mid"])

	// requests don't ping: these are the pings made in the background
	pings := nodeCounts{"low": 1, "mid": 1, "high": 1}
	require.Equal(t, pings, cluster.pings())
}

// The background pings keep track of the balancers: which of them are
// available and how loaded they are. The hung ping of c is cut off by
// Rand2PingTimeout every time, so it doesn't hold the next pings up.
func TestDiscoveryClientRand2FollowsPings(t *testing.T) {
	a := &testNode{name: "a", load: 100}
	b := &testNode{name: "b", load: 200}
	c := &testNode{name: "c", pingHangs: true}
	cluster := &testCluster{nodes: []*testNode{a, b, c}}

	discovery := cluster.newDiscoveryClient(
		t,
		&DiscoveryClientOpts{
			UseRand2Balancing: true,
			Rand2PingPeriod:   10 * time.Millisecond,
			Rand2PingTimeout:  20 * time.Millisecond,
		},
	)

	start := time.Now()

	for _, step := range []struct {
		change   func()
		expected string
	}{
		{change: func() {}, expected: "a"},
		{change: func() { a.setPingFails(true) }, expected: "b"},
		{change: func() { a.setPingFails(false) }, expected: "a"},
		{change: func() { a.setLoad(300) }, expected: "b"},
		{change: func() { b.setLoad(400) }, expected: "a"},
	} {
		step.change()
		cluster.waitForPings(t, discovery)

		err := describeVolume(context.TODO(), discovery)
		require.NoError(t, err)
		require.Equal(t, step.expected, cluster.route[len(cluster.route)-1])
	}

	// with the default period and timeout it would take much longer
	require.Less(t, time.Since(start), 3*time.Second)
}

// Balancers that don't answer the ping are not picked: here the choice is
// between c and d, the first two of the available ones in the order drawn.
// The ping of b is still hanging, and nobody waits for it.
func TestDiscoveryClientRand2SkipsUnavailableBalancers(t *testing.T) {
	cluster := &testCluster{
		nodes: []*testNode{
			{name: "a", pingFails: true},
			{name: "b", pingHangs: true},
			{name: "c", load: 300},
			{name: "d", load: 100},
			{name: "e", load: 50},
		},
		drawOrder: []int{0, 1, 2}, // c vs d
	}

	discovery := cluster.newDiscoveryClient(
		t,
		&DiscoveryClientOpts{
			UseRand2Balancing: true,
			Rand2PingTimeout:  3 * time.Second,
			HardTimeout:       5 * time.Second,
		},
	)
	cluster.waitForPings(t, discovery)

	start := time.Now()

	err := describeVolume(context.TODO(), discovery)
	require.NoError(t, err)

	require.Less(t, time.Since(start), time.Second)
	require.Equal(t, []string{"d"}, cluster.route)
	require.Equal(t, nodeCounts{"d": 1}, cluster.discovers())
}

// A balancer whose discovery fails is marked unavailable, and another one is
// picked: b, the less loaded of the two that are left.
func TestDiscoveryClientRand2PicksAnotherWhenDiscoveryFails(t *testing.T) {
	cluster := &testCluster{
		nodes: []*testNode{
			{name: "a", load: 100, discoverError: E_REJECTED},
			{name: "b", load: 200},
			{name: "c", load: 300},
		},
		drawOrder: []int{0, 1, 2}, // a vs b, then b vs c
	}

	discovery := cluster.newDiscoveryClient(
		t,
		&DiscoveryClientOpts{
			UseRand2Balancing: true,
			Rand2PingPeriod:   time.Hour,
			HardTimeout:       3 * time.Second,
		},
	)
	cluster.waitForPings(t, discovery)

	err := describeVolume(context.TODO(), discovery)
	require.NoError(t, err)

	require.Equal(t, []string{"b"}, cluster.route)
	require.Equal(t, nodeCounts{"a": 1, "b": 1}, cluster.discovers())

	// a is not asked again: it's unavailable until it answers a ping
	err = describeVolume(context.TODO(), discovery)
	require.NoError(t, err)

	require.Equal(t, []string{"b", "b"}, cluster.route)
	require.Equal(t, nodeCounts{"a": 1, "b": 2}, cluster.discovers())
}

// A balancer whose discovery failed is available again once it answers a
// ping: every request here finds a available, asks it first and then b.
func TestDiscoveryClientRand2FailedBalancerComesBack(t *testing.T) {
	a := &testNode{name: "a", load: 100, discoverError: E_REJECTED}
	b := &testNode{name: "b", load: 200}
	cluster := &testCluster{nodes: []*testNode{a, b}}

	discovery := cluster.newDiscoveryClient(
		t,
		&DiscoveryClientOpts{
			UseRand2Balancing: true,
			Rand2PingPeriod:   10 * time.Millisecond,
			HardTimeout:       3 * time.Second,
		},
	)

	for requests := 1; requests <= 3; requests++ {
		cluster.waitForPings(t, discovery)

		asked := a.discovers.Load()

		err := describeVolume(context.TODO(), discovery)
		require.NoError(t, err)

		require.Greater(t, a.discovers.Load(), asked)
		require.EqualValues(t, requests, b.ops.Load())
	}
}

// A non-retriable error is returned as it is: another balancer would fail the
// request too, and the balancer is not to blame.
func TestDiscoveryClientRand2NonRetriableErrorIsReturned(t *testing.T) {
	cluster := &testCluster{nodes: []*testNode{
		{name: "a", load: 100, discoverError: E_ARGUMENT},
		{name: "b", load: 200, discoverError: E_ARGUMENT},
		{name: "c", load: 300, discoverError: E_ARGUMENT},
	}}

	discovery := cluster.newDiscoveryClient(
		t,
		&DiscoveryClientOpts{
			UseRand2Balancing: true,
			Rand2PingPeriod:   time.Hour,
		},
	)
	cluster.waitForPings(t, discovery)

	_, err := discovery.DiscoverInstances(
		context.TODO(),
		&protos.TDiscoverInstancesRequest{},
	)
	require.Error(t, err)
	require.EqualValues(t, E_ARGUMENT, GetClientCode(err))

	// one balancer was asked, and all of them are still available
	discovers := int64(0)
	for _, count := range cluster.discovers() {
		discovers += count
	}
	require.EqualValues(t, 1, discovers)

	require.Len(t, availableBalancers(discovery), 3)
}

// A discovery that hangs is cut off by SoftTimeout, and another balancer is
// picked.
func TestDiscoveryClientRand2PicksAnotherWhenDiscoveryHangs(t *testing.T) {
	a := &testNode{name: "a", load: 100, discoverHangs: true}
	b := &testNode{name: "b", load: 200}
	cluster := &testCluster{nodes: []*testNode{a, b}}

	discovery := cluster.newDiscoveryClient(
		t,
		&DiscoveryClientOpts{
			UseRand2Balancing: true,
			Rand2PingPeriod:   time.Hour,
			SoftTimeout:       100 * time.Millisecond,
			HardTimeout:       5 * time.Second,
		},
	)
	cluster.waitForPings(t, discovery)

	start := time.Now()

	err := describeVolume(context.TODO(), discovery)
	require.NoError(t, err)

	require.Less(t, time.Since(start), time.Second)
	require.NotZero(t, a.discovers.Load())
	require.NotZero(t, b.ops.Load())
}

// A request that runs out of time during a discovery doesn't make the balancer
// unavailable: it's not the balancer that failed.
func TestDiscoveryClientRand2TimedOutRequestKeepsBalancer(t *testing.T) {
	cluster := &testCluster{nodes: []*testNode{
		{name: "a", load: 100, discoverHangs: true},
		{name: "b", load: 200},
	}}

	discovery := cluster.newDiscoveryClient(
		t,
		&DiscoveryClientOpts{
			UseRand2Balancing: true,
			Rand2PingPeriod:   time.Hour,
			SoftTimeout:       5 * time.Second,
			HardTimeout:       100 * time.Millisecond,
		},
	)
	cluster.waitForPings(t, discovery)

	err := describeVolume(context.TODO(), discovery)
	require.Error(t, err)

	// let the discovery notice that the request is over
	time.Sleep(100 * time.Millisecond)

	require.Len(t, availableBalancers(discovery), 2)
	require.Equal(t, nodeCounts{"a": 1}, cluster.discovers())
}

// Until the balancers answer their first ping, none of them is available: the
// chosen balancer is used, as without rand2.
func TestDiscoveryClientRand2UsesChosenBalancerUntilPinged(t *testing.T) {
	cluster := &testCluster{nodes: []*testNode{
		{name: "a", load: 100, pingDelay: 300 * time.Millisecond},
		{name: "b", load: 200, pingDelay: 100 * time.Millisecond},
	}}

	discovery := cluster.newDiscoveryClient(
		t,
		&DiscoveryClientOpts{UseRand2Balancing: true},
	)

	err := describeVolume(context.TODO(), discovery)
	require.NoError(t, err)

	// b is the first to answer the ping of findClosestBalancer
	require.Equal(t, []string{"b"}, cluster.route)
	require.Zero(t, cluster.draws.Load())

	// once the balancers are pinged, the less loaded one is asked
	cluster.waitForPings(t, discovery)

	err = describeVolume(context.TODO(), discovery)
	require.NoError(t, err)

	require.Equal(t, []string{"b", "a"}, cluster.route)
}

// No balancer answers the ping: the request fails.
func TestDiscoveryClientRand2NoBalancerAvailable(t *testing.T) {
	cluster := &testCluster{nodes: []*testNode{
		{name: "a", pingFails: true},
		{name: "b", pingFails: true},
	}}

	discovery := cluster.newDiscoveryClient(
		t,
		&DiscoveryClientOpts{
			UseRand2Balancing: true,
			HardTimeout:       3 * time.Second,
		},
	)
	cluster.waitForPings(t, discovery)

	start := time.Now()

	err := describeVolume(context.TODO(), discovery)
	require.Error(t, err)

	require.Less(t, time.Since(start), time.Second)
	require.Empty(t, cluster.route)
	require.Empty(t, cluster.discovers())
}

func TestDiscoveryClientRand2SingleBalancer(t *testing.T) {
	cluster := &testCluster{nodes: []*testNode{{name: "a"}}}

	discovery := cluster.newDiscoveryClient(
		t,
		&DiscoveryClientOpts{UseRand2Balancing: true},
	)
	cluster.waitForPings(t, discovery)

	err := describeVolume(context.TODO(), discovery)
	require.NoError(t, err)

	// nothing to choose from
	require.Zero(t, cluster.draws.Load())
	require.Equal(t, []string{"a"}, cluster.route)
}

func TestDiscoveryClientRand2Disabled(t *testing.T) {
	cluster := &testCluster{nodes: []*testNode{
		{name: "a", load: 300},
		{name: "b", load: 100},
		{name: "c", load: 200},
	}}

	discovery := cluster.newDiscoveryClient(
		t,
		&DiscoveryClientOpts{Rand2PingPeriod: time.Millisecond},
	)

	requests := 5

	for i := 0; i != requests; i++ {
		err := describeVolume(context.TODO(), discovery)
		require.NoError(t, err)
	}

	// one balancer is chosen and kept
	require.Zero(t, cluster.draws.Load())
	discovers := cluster.discovers()
	require.Len(t, discovers, 1)
	for _, count := range discovers {
		require.EqualValues(t, requests, count)
	}

	// nobody pings in the background: these are the pings made to choose
	// the balancer
	pings := nodeCounts{"a": 1, "b": 1, "c": 1}
	require.Eventually(t, func() bool {
		return reflect.DeepEqual(pings, cluster.pings())
	}, 5*time.Second, time.Millisecond)

	time.Sleep(50 * time.Millisecond)
	require.Equal(t, pings, cluster.pings())
}

// Every discovery picks again: a retry asks the less loaded balancer, even if
// it's the one whose instance has just failed.
func TestDiscoveryClientRand2RetryPicksAgain(t *testing.T) {
	cluster := &testCluster{nodes: []*testNode{
		{name: "a", load: 100, opFailures: 1},
		{name: "b", load: 200},
	}}

	discovery := cluster.newDiscoveryClient(
		t,
		&DiscoveryClientOpts{
			UseRand2Balancing: true,
			RetryDelay:        10 * time.Millisecond,
			HardTimeout:       3 * time.Second,
		},
	)
	cluster.waitForPings(t, discovery)

	err := describeVolume(context.TODO(), discovery)
	require.NoError(t, err)

	require.Equal(t, []string{"a", "a"}, cluster.route)
	require.EqualValues(t, 2, cluster.draws.Load())
}

// DiscoverInstances is a single discovery: every call picks a balancer.
func TestDiscoveryClientRand2DiscoverInstances(t *testing.T) {
	cluster := &testCluster{nodes: []*testNode{
		{name: "a", load: 300},
		{name: "b", load: 100},
	}}

	discovery := cluster.newDiscoveryClient(
		t,
		&DiscoveryClientOpts{UseRand2Balancing: true},
	)
	cluster.waitForPings(t, discovery)

	for i := 0; i != 2; i++ {
		resp, err := discovery.DiscoverInstances(
			context.TODO(),
			&protos.TDiscoverInstancesRequest{},
		)
		require.NoError(t, err)
		require.Len(t, resp.Instances, 1)
		require.Equal(t, "b", resp.Instances[0].Host)
	}

	require.EqualValues(t, 2, cluster.draws.Load())
	require.Equal(t, nodeCounts{"b": 2}, cluster.discovers())
}

// Close stops the background pinging: once it has returned, nobody is pinged,
// and no goroutine stays in pingPeriodically.
func TestDiscoveryClientRand2CloseStopsPinging(t *testing.T) {
	pinging := func() bool {
		var stacks strings.Builder
		_ = pprof.Lookup("goroutine").WriteTo(&stacks, 1)

		return strings.Contains(stacks.String(), "pingPeriodically")
	}

	for cycle := 0; cycle != 100; cycle++ {
		cluster := &testCluster{nodes: []*testNode{
			{name: "a", load: 100},
			{name: "b", load: 200},
		}}

		discovery := cluster.newDiscoveryClient(
			t,
			&DiscoveryClientOpts{
				UseRand2Balancing: true,
				Rand2PingPeriod:   time.Microsecond,
			},
		)
		cluster.waitForPings(t, discovery)
		require.True(t, pinging())

		_ = discovery.Close()

		pings := cluster.pings()

		require.Eventually(t, func() bool {
			return !pinging()
		}, 5*time.Second, time.Millisecond)

		require.Equal(t, pings, cluster.pings())
	}
}

// A closed client has no balancers left, not even the chosen one: requests
// fail without asking any.
func TestDiscoveryClientClosed(t *testing.T) {
	for _, rand2 := range []bool{false, true} {
		cluster := &testCluster{nodes: []*testNode{
			{name: "a", load: 100},
			{name: "b", load: 200},
		}}

		discovery := cluster.newDiscoveryClient(
			t,
			&DiscoveryClientOpts{
				UseRand2Balancing: rand2,
				HardTimeout:       time.Second,
			},
		)

		// without rand2 this request chooses a balancer
		err := describeVolume(context.TODO(), discovery)
		require.NoError(t, err)

		_ = discovery.Close()

		discovers := cluster.discovers()

		err = describeVolume(context.TODO(), discovery)
		require.Error(t, err)
		require.Equal(t, discovers, cluster.discovers())
		require.Len(t, cluster.route, 1)
	}
}

// Closing the client while requests are running must not panic, with or
// without rand2 (and must be clean under the race detector).
func TestDiscoveryClientCloseDuringRequests(t *testing.T) {
	for _, rand2 := range []bool{false, true} {
		for iteration := 0; iteration != 200; iteration++ {
			cluster := &testCluster{nodes: []*testNode{
				{name: "a", load: 100},
				{name: "b", load: 200},
				{name: "c", load: 300},
			}}

			discovery := cluster.newDiscoveryClient(
				t,
				&DiscoveryClientOpts{
					UseRand2Balancing: rand2,
					Rand2PingPeriod:   time.Millisecond,
					HardTimeout:       100 * time.Millisecond,
				},
			)

			var wg sync.WaitGroup
			for i := 0; i != 4; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for j := 0; j != 3; j++ {
						// errors are expected once the client is closed
						_ = describeVolume(context.TODO(), discovery)
					}
				}()
			}

			_ = discovery.Close()
			wg.Wait()
		}
	}
}
