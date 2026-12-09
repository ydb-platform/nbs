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

////////////////////////////////////////////////////////////////////////////////

func TestPing(t *testing.T) {
	port := os.Getenv("NFS_SERVER_PORT")
	grpcClient, err := createTestGrpcClient(port, nil)
	assert.NoError(t, err)

	_, err = grpcClient.Ping(context.TODO(), &protos.TPingRequest{})
	assert.NoError(t, err)
}

////////////////////////////////////////////////////////////////////////////////

func createTestGrpcEndpointClient(port string, creds *ClientCredentials) (EndpointClientIface, error) {
	return NewGrpcEndpointClient(
		&GrpcClientOpts{
			Endpoint:    fmt.Sprintf("localhost:%s", port),
			Credentials: creds,
		},
		NewStderrLog(LOG_DEBUG),
	)
}

////////////////////////////////////////////////////////////////////////////////

func TestListEndpoints(t *testing.T) {
	port := os.Getenv("NFS_VHOST_PORT")
	grpcClient, err := createTestGrpcEndpointClient(port, nil)
	assert.NoError(t, err)

	_, err = grpcClient.ListEndpoints(context.TODO(), &protos.TListEndpointsRequest{})
	assert.NoError(t, err)
}

func TestRequestTimeoutOverride(t *testing.T) {
	defaultTimeout := 20 * time.Second
	overrideTimeout := 2 * time.Minute

	tests := []struct {
		name            string
		withOverride    bool
		override        time.Duration
		expectedTimeout time.Duration
	}{
		{name: "default", expectedTimeout: defaultTimeout},
		{name: "override", withOverride: true, override: overrideTimeout, expectedTimeout: overrideTimeout},
		{name: "non-positive override", withOverride: true, override: 0, expectedTimeout: defaultTimeout},
	}

	for _, test := range tests {
		for _, endpoint := range []bool{false, true} {
			name := test.name + "/filestore"
			if endpoint {
				name = test.name + "/endpoint"
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				if test.withOverride {
					ctx = WithRequestTimeout(ctx, test.override)
				}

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

				var err error
				started := time.Now()
				if endpoint {
					client := &grpcEndpointClient{logger: NewStderrLog(LOG_DEBUG), timeout: defaultTimeout}
					_, err = client.executeRequest(ctx, req, checkDeadline)
				} else {
					client := &grpcClient{logger: NewStderrLog(LOG_DEBUG), timeout: defaultTimeout}
					_, err = client.executeRequest(ctx, req, checkDeadline)
				}
				finished := time.Now()
				if err != nil {
					t.Fatal(err)
				}
				if deadline.Before(started.Add(test.expectedTimeout)) ||
					deadline.After(finished.Add(test.expectedTimeout)) {
					t.Fatalf("unexpected deadline: %v, want between %v and %v",
						deadline, started.Add(test.expectedTimeout), finished.Add(test.expectedTimeout))
				}

				expectedHeader := uint32(durationToMsec(test.expectedTimeout))
				if req.Headers.RequestTimeout != expectedHeader {
					t.Fatalf("request timeout header is %d, want %d", req.Headers.RequestTimeout, expectedHeader)
				}
			})
		}
	}
}
