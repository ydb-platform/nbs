package client

import (
	"testing"
	"time"

	protos "github.com/ydb-platform/nbs/cloud/filestore/public/api/protos"
	"golang.org/x/net/context"
)

////////////////////////////////////////////////////////////////////////////////

func TestRetryUndeliveredRequests(t *testing.T) {
	maxRequestsCount := 3
	requestCount := 1

	client := &testClient{
		PingHandler: func(
			ctx context.Context,
			req *protos.TPingRequest,
		) (*protos.TPingResponse, error) {
			if requestCount < maxRequestsCount {
				requestCount++
				return nil, &ClientError{
					Code: E_REJECTED,
				}
			}

			return &protos.TPingResponse{}, nil
		},
	}

	timeout := 1 * time.Second
	timeoutIncrement := 0 * time.Second

	opts := &DurableClientOpts{
		Timeout:          &timeout,
		TimeoutIncrement: &timeoutIncrement,
	}

	logger := NewStderrLog(LOG_DEBUG)
	durable := NewDurableClient(client, opts, logger)

	_, err := durable.Ping(context.TODO(), &protos.TPingRequest{})
	if err != nil {
		t.Error(err)
	}

	if requestCount != maxRequestsCount {
		t.Errorf(
			"Error: rejected requests count mismatch: expected %d, got %d",
			maxRequestsCount,
			requestCount)
	}
}

func TestNoRetryUnretriableRequests(t *testing.T) {
	requestsCount := 0

	client := &testClient{
		PingHandler: func(
			ctx context.Context,
			req *protos.TPingRequest,
		) (*protos.TPingResponse, error) {
			requestsCount++
			return nil, &ClientError{
				Code: E_FAIL,
			}
		},
	}

	logger := NewStderrLog(LOG_DEBUG)
	durable := NewDurableClient(client, &DurableClientOpts{}, logger)

	_, err := durable.Ping(context.TODO(), &protos.TPingRequest{})
	if err == nil {
		t.Fatal("Unexpectedly missing error")
	}

	if requestsCount != 1 {
		t.Fatalf("Unexpected requests count: %d. Expected 1", requestsCount)
	}
}

func TestRequestTimeoutOverrideAppliesToAllRetries(t *testing.T) {
	defaultTimeout := time.Second
	overrideTimeout := 2 * time.Minute
	var deadlines []time.Time

	client := &testClient{
		PingHandler: func(
			ctx context.Context,
			req *protos.TPingRequest,
		) (*protos.TPingResponse, error) {

			deadline, ok := ctx.Deadline()
			if !ok {
				t.Fatal("request context has no deadline")
			}

			deadlines = append(deadlines, deadline)
			if len(deadlines) == 1 {
				return nil, &ClientError{Code: E_REJECTED}
			}

			return &protos.TPingResponse{}, nil
		},
	}

	zero := time.Duration(0)
	durable := NewDurableClient(
		client,
		&DurableClientOpts{
			Timeout:          &defaultTimeout,
			TimeoutIncrement: &zero,
		},
		NewStderrLog(LOG_DEBUG),
	)

	ctx := WithRequestTimeout(context.Background(), overrideTimeout)
	started := time.Now()
	_, err := durable.Ping(ctx, &protos.TPingRequest{})
	finished := time.Now()
	if err != nil {
		t.Fatal(err)
	}

	if len(deadlines) != 2 {
		t.Fatalf("got %d attempts, want 2", len(deadlines))
	}

	if !deadlines[0].Equal(deadlines[1]) {
		t.Fatalf("retry deadline changed: %v, %v", deadlines[0], deadlines[1])
	}

	if deadlines[0].Before(started.Add(overrideTimeout)) ||
		deadlines[0].After(finished.Add(overrideTimeout)) {

		t.Fatalf(
			"unexpected retry deadline: %v, want between %v and %v",
			deadlines[0],
			started.Add(overrideTimeout),
			finished.Add(overrideTimeout),
		)
	}
}
