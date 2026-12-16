package client

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	protos "github.com/ydb-platform/nbs/cloud/filestore/public/api/protos"
	"golang.org/x/net/context"
)

////////////////////////////////////////////////////////////////////////////////

func createTestGrpcClient(port string, creds *ClientCredentials) (ClientIface, error) {
	return NewGrpcClient(
		&GrpcClientOpts{
			Endpoint:    fmt.Sprintf("localhost:%s", port),
			Credentials: creds,
		},
		NewStderrLog(LOG_DEBUG),
	)
}

func createTestGrpcEndpointClient(port string, creds *ClientCredentials) (EndpointClientIface, error) {
	return NewGrpcEndpointClient(
		&GrpcClientOpts{
			Endpoint:    fmt.Sprintf("localhost:%s", port),
			Credentials: creds,
		},
		NewStderrLog(LOG_DEBUG),
	)
}

func testRequestTimeoutOverride(
	t *testing.T,
	execute func(
		ctx context.Context,
		req request,
		call func(ctx context.Context) (response, error),
	) (response, error),
) {

	defaultTimeout := 20 * time.Second
	overrideTimeout := 2 * time.Minute
	headerTimeout := 10 * time.Second
	baseCtx := context.Background()
	headerCtx := context.WithValue(
		baseCtx,
		RequestTimeoutHeaderKey,
		headerTimeout,
	)

	tests := []struct {
		name            string
		ctx             context.Context
		expectedTimeout time.Duration
		expectedHeader  time.Duration
	}{
		{
			name:            "default",
			ctx:             baseCtx,
			expectedTimeout: defaultTimeout,
			expectedHeader:  defaultTimeout,
		},
		{
			name:            "override",
			ctx:             WithRequestTimeout(baseCtx, overrideTimeout),
			expectedTimeout: overrideTimeout,
			expectedHeader:  defaultTimeout,
		},
		{
			name:            "non-positive override",
			ctx:             WithRequestTimeout(baseCtx, 0),
			expectedTimeout: defaultTimeout,
			expectedHeader:  defaultTimeout,
		},
		{
			name:            "header override",
			ctx:             headerCtx,
			expectedTimeout: defaultTimeout,
			expectedHeader:  headerTimeout,
		},
		{
			name:            "both overrides",
			ctx:             WithRequestTimeout(headerCtx, overrideTimeout),
			expectedTimeout: overrideTimeout,
			expectedHeader:  headerTimeout,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			req := &protos.TPingRequest{Headers: &protos.THeaders{}}
			var deadline time.Time
			checkDeadline := func(ctx context.Context) (response, error) {
				var ok bool
				deadline, ok = ctx.Deadline()
				if !ok {
					t.Fatal("request context has no deadline")
				}

				return &protos.TPingResponse{}, nil
			}

			started := time.Now()
			_, err := execute(test.ctx, req, checkDeadline)
			finished := time.Now()
			if err != nil {
				t.Fatal(err)
			}

			if deadline.Before(started.Add(test.expectedTimeout)) ||
				deadline.After(finished.Add(test.expectedTimeout)) {

				t.Fatalf(
					"unexpected deadline: %v, want between %v and %v",
					deadline,
					started.Add(test.expectedTimeout),
					finished.Add(test.expectedTimeout),
				)
			}

			expectedHeader := uint32(durationToMsec(test.expectedHeader))
			if req.Headers.RequestTimeout != expectedHeader {
				t.Fatalf(
					"request timeout header is %d, want %d",
					req.Headers.RequestTimeout,
					expectedHeader,
				)
			}
		})
	}
}

////////////////////////////////////////////////////////////////////////////////

func TestPing(t *testing.T) {
	port := os.Getenv("NFS_SERVER_PORT")
	grpcClient, err := createTestGrpcClient(port, nil)
	assert.NoError(t, err)

	_, err = grpcClient.Ping(context.TODO(), &protos.TPingRequest{})
	assert.NoError(t, err)
}

func TestListEndpoints(t *testing.T) {
	port := os.Getenv("NFS_VHOST_PORT")
	grpcClient, err := createTestGrpcEndpointClient(port, nil)
	assert.NoError(t, err)

	_, err = grpcClient.ListEndpoints(context.TODO(), &protos.TListEndpointsRequest{})
	assert.NoError(t, err)
}

func TestGrpcRequestTimeoutOverride(t *testing.T) {
	defaultTimeout := 20 * time.Second
	client := &grpcClient{
		logger:  NewStderrLog(LOG_DEBUG),
		timeout: defaultTimeout,
	}
	testRequestTimeoutOverride(t, client.executeRequest)
}

func TestGrpcEndpointRequestTimeoutOverride(t *testing.T) {
	defaultTimeout := 20 * time.Second
	client := &grpcEndpointClient{
		logger:  NewStderrLog(LOG_DEBUG),
		timeout: defaultTimeout,
	}
	testRequestTimeoutOverride(t, client.executeRequest)
}

func TestRequestTimeoutOverrideMissingKeyUsesDefault(t *testing.T) {
	defaultTimeout := 20 * time.Second
	ctx := context.Background()
	assert.Nil(t, ctx.Value(requestTimeoutKey{}))
	assert.Equal(
		t,
		defaultTimeout,
		getRequestTimeout(ctx, defaultTimeout),
	)
}

func TestRequestTimeoutOverridePreservesParent(t *testing.T) {
	parentTimeout := 2 * time.Minute
	ctx := WithRequestTimeout(context.Background(), parentTimeout)

	for _, timeout := range []time.Duration{0, -time.Second} {
		t.Run(timeout.String(), func(t *testing.T) {
			child := WithRequestTimeout(ctx, timeout)
			got := getRequestTimeout(child, time.Second)
			if got != parentTimeout {
				t.Fatalf("got timeout %v, want %v", got, parentTimeout)
			}
		})
	}
}
