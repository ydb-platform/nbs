package facade

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"
	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/pkg/auth"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	"google.golang.org/grpc"
	grpc_codes "google.golang.org/grpc/codes"
	grpc_status "google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

////////////////////////////////////////////////////////////////////////////////

func TestRecoveryRequestAdmission(t *testing.T) {
	// Bits identify stages that must be complete, independently of their order.
	const (
		I = 1
		D = 2
	)
	tests := []struct {
		name     string
		request  interface{}
		required int
	}{
		{name: "ImageService.Export", request: &disk_manager.ExportImageRequest{}, required: 0},
		{name: "SnapshotService.Export", request: &disk_manager.ExportSnapshotRequest{}, required: I},
		{
			name: "DiskService.Create",
			request: &disk_manager.CreateDiskRequest{
				Src: &disk_manager.CreateDiskRequest_SrcEmpty{},
			},
			required: D,
		},
		{
			name: "DiskService.Create",
			request: &disk_manager.CreateDiskRequest{
				Src: &disk_manager.CreateDiskRequest_SrcSnapshotId{},
			},
			required: I | D,
		},
		{
			name: "DiskService.Create",
			request: &disk_manager.CreateDiskRequest{
				Src: &disk_manager.CreateDiskRequest_SrcImageId{},
			},
			required: I | D,
		},
		{
			name: "DiskService.Create",
			request: &disk_manager.CreateDiskRequest{
				Src:             &disk_manager.CreateDiskRequest_SrcImageId{},
				ForceNotLayered: true,
			},
			required: I | D,
		},
		{
			name: "ImageService.Create",
			request: &disk_manager.CreateImageRequest{
				Src: &disk_manager.CreateImageRequest_SrcUrl{},
			},
			required: I,
		},
		{
			name: "ImageService.Create",
			request: &disk_manager.CreateImageRequest{
				Src: &disk_manager.CreateImageRequest_SrcImageId{},
			},
			required: I,
		},
		{
			name: "ImageService.Create",
			request: &disk_manager.CreateImageRequest{
				Src: &disk_manager.CreateImageRequest_SrcSnapshotId{},
			},
			required: I,
		},
		{
			name: "ImageService.Create",
			request: &disk_manager.CreateImageRequest{
				Src: &disk_manager.CreateImageRequest_SrcDiskId{},
			},
			required: I | D,
		},
		{
			name:     "ImageService.Create",
			request:  &disk_manager.CreateImageRequest{Pooled: true},
			required: I,
		},
		{
			name:     "ImageService.Create",
			request:  &disk_manager.CreateImageRequest{},
			required: I,
		},
	}

	// Cover every registered method, including the explicitly ungated methods.
	for _, request := range requests {
		requirements, ok := recoveryRequirementsByRequest[request.name]
		require.True(
			t,
			ok,
			"missing recovery requirement for %s",
			request.name,
		)

		// Source-dependent requirements are covered by the cases above.
		if request.name == "DiskService.Create" ||
			request.name == "ImageService.Create" {

			continue
		}

		var requirement int
		if requirements.imagesAndSnapshots {
			requirement |= I
		}

		if requirements.disksAndSlots {
			requirement |= D
		}

		tests = append(tests, struct {
			name     string
			request  interface{}
			required int
		}{
			name:     request.name,
			required: requirement,
		})
	}

	for index, test := range tests {
		t.Run(fmt.Sprintf("%s/%d", test.name, index), func(t *testing.T) {
			for restored := 0; restored < 4; restored++ {
				i := &interceptor{
					recoveryConfig: &server_config.RecoveryConfig{
						ImagesAndSnapshotsMetadataRestored: proto.Bool(
							restored&I != 0,
						),
						DisksAndSlotsMetadataRestored: proto.Bool(
							restored&D != 0,
						),
					},
				}

				err := i.checkRecovery(test.name, test.request)
				if restored&test.required == test.required {
					require.NoError(t, err, "restored=%d", restored)
				} else {
					require.Equal(
						t,
						grpc_codes.FailedPrecondition,
						grpc_status.Code(convertError(err)),
						"restored=%d",
						restored,
					)
					require.Contains(t, err.Error(), test.name)
				}
			}

			// An omitted RecoveryConfig keeps existing behavior.
			i := &interceptor{}
			require.NoError(t, i.checkRecovery(test.name, test.request))
		})
	}
}

////////////////////////////////////////////////////////////////////////////////

type recoveryAuthorizer struct {
	err error
}

func (a recoveryAuthorizer) Authorize(
	context.Context,
	string,
) (string, error) {

	return "account", a.err
}

////////////////////////////////////////////////////////////////////////////////

func TestRecoveryAdmissionAfterAuthorizationBeforeHandler(t *testing.T) {
	ctx := logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(logging.DebugLevel),
	)
	i := &interceptor{
		recoveryConfig: &server_config.RecoveryConfig{
			DisksAndSlotsMetadataRestored: proto.Bool(false),
		},
		permissions: map[string]string{"DiskService.Delete": "delete"},
		authorizer:  auth.NewStubAuthorizer(),
	}
	called := false
	handler := func(
		context.Context,
		interface{},
	) (interface{}, error) {

		called = true
		return nil, nil
	}

	_, err := i.handleRequest(ctx, nil, handler, "DiskService.Delete", nil)
	require.Equal(t, grpc_codes.FailedPrecondition, grpc_status.Code(err))
	require.False(t, called)
	require.Empty(t, grpc_status.Convert(err).Details())

	denied := grpc_status.Error(grpc_codes.PermissionDenied, "denied")
	i.authorizer = recoveryAuthorizer{err: denied}
	_, err = i.handleRequest(ctx, nil, handler, "DiskService.Delete", nil)
	require.ErrorIs(t, err, denied)
	require.False(t, called)

	i.authorizer = auth.NewStubAuthorizer()
	i.recoveryConfig = nil
	_, err = i.handleRequest(ctx, nil, handler, "DiskService.Delete", nil)
	require.NoError(t, err)
	require.True(t, called)
}

////////////////////////////////////////////////////////////////////////////////

// Exercise the server interceptor and public client. Compute must receive a
// native FailedPrecondition status without DM-specific error details.
func TestRecoveryErrorOverGRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	listener := bufconn.Listen(1024 * 1024)
	defer listener.Close()

	server := grpc.NewServer(grpc.UnaryInterceptor(NewInterceptor(
		logging.NewStderrLogger(logging.DebugLevel),
		metrics.NewEmptyRegistry(),
		auth.NewStubAuthorizer(),
		&server_config.RecoveryConfig{
			DisksAndSlotsMetadataRestored: proto.Bool(false),
		},
	)))

	// No disk service dependencies are needed: admission must reject first.
	RegisterDiskService(server, nil, nil)
	defer server.Stop()

	go func() {
		_ = server.Serve(listener)
	}()

	conn, err := grpc.DialContext(
		ctx,
		"bufnet",
		grpc.WithContextDialer(func(
			context.Context,
			string,
		) (net.Conn, error) {

			return listener.Dial()
		}),
		grpc.WithInsecure(),
		grpc.WithBlock(),
	)
	require.NoError(t, err)
	defer conn.Close()

	_, err = disk_manager.NewDiskServiceClient(conn).Create(
		ctx,
		&disk_manager.CreateDiskRequest{},
	)
	require.Equal(t, grpc_codes.FailedPrecondition, grpc_status.Code(err))
	require.Contains(
		t,
		grpc_status.Convert(err).Message(),
		"DisksAndSlotsMetadataRestored",
	)
	require.Empty(t, grpc_status.Convert(err).Details())
}

////////////////////////////////////////////////////////////////////////////////

func TestRecoveryRejectsUndefinedRequirements(t *testing.T) {
	i := &interceptor{}
	err := i.checkRecovery("UnknownService.Method", nil)
	require.Equal(t, grpc_codes.Internal, grpc_status.Code(err))
	require.Contains(t, err.Error(), "UnknownService.Method")
}
