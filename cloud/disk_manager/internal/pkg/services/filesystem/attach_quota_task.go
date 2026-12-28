package filesystem

import (
	"context"
	"strings"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/filesystem/protos"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

// Filestore identifies an attached quota by its numeric id.
func findQuotaID(
	ctx context.Context,
	client nfs.Client,
	filesystemID string,
	quotaName string,
) (uint32, error) {

	quotas, err := client.ListQuotas(ctx, filesystemID)
	if err != nil {
		return 0, err
	}

	for _, quota := range quotas {
		if quota.Name == quotaName {
			return quota.QuotaID, nil
		}
	}

	return 0, errors.NewNonRetriableErrorf(
		"quota %v of filesystem %v is not found",
		quotaName,
		filesystemID,
	)
}

// The path is relative to the filesystem root.
func resolvePath(
	ctx context.Context,
	session nfs.Session,
	path string,
) (uint64, error) {

	nodeID := nfs.RootNodeID
	for _, name := range strings.Split(path, "/") {
		if len(name) == 0 {
			continue
		}

		node, err := session.GetNodeAttr(ctx, nodeID, name)
		if err != nil {
			return 0, err
		}

		nodeID = node.NodeID
	}

	return nodeID, nil
}

////////////////////////////////////////////////////////////////////////////////

type attachQuotaTask struct {
	factory nfs.Factory
	request *protos.AttachQuotaRequest
	state   *protos.AttachQuotaTaskState
}

func (t *attachQuotaTask) Save() ([]byte, error) {
	return proto.Marshal(t.state)
}

func (t *attachQuotaTask) Load(request, state []byte) error {
	t.request = &protos.AttachQuotaRequest{}
	err := proto.Unmarshal(request, t.request)
	if err != nil {
		return err
	}

	t.state = &protos.AttachQuotaTaskState{}
	return proto.Unmarshal(state, t.state)
}

func (t *attachQuotaTask) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	client, err := t.factory.NewClient(ctx, t.request.Filesystem.ZoneId)
	if err != nil {
		return err
	}
	defer client.Close()

	filesystemID := t.request.Filesystem.FilesystemId

	quotaID, err := findQuotaID(ctx, client, filesystemID, t.request.QuotaId)
	if err != nil {
		return err
	}

	session, err := client.CreateSession(
		ctx,
		filesystemID,
		"",    // checkpointID
		false, // readonly
	)
	if err != nil {
		return err
	}
	defer func() {
		err := session.Close(ctx)
		if err != nil {
			logging.Warn(ctx, "failed to close session: %v", err)
		}
	}()

	nodeID, err := resolvePath(ctx, session, t.request.Path)
	if err != nil {
		return err
	}

	// Attaching to the same quota once again is a no-op in Filestore.
	return session.SetNodeQuotaID(ctx, nodeID, quotaID)
}

func (t *attachQuotaTask) Cancel(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	// Filestore can't detach a directory from its quota.
	return nil
}

func (t *attachQuotaTask) GetMetadata(
	ctx context.Context,
) (proto.Message, error) {

	return &empty.Empty{}, nil
}

func (t *attachQuotaTask) GetResponse() proto.Message {
	return &empty.Empty{}
}
