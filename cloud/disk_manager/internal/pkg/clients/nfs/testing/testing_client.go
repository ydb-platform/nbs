package testing

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	tasks_common "github.com/ydb-platform/nbs/cloud/tasks/common"
)

////////////////////////////////////////////////////////////////////////////////

// The client of a zone together with its deleter: tests both create and
// delete filesystems.
type ClientWithDeleter interface {
	nfs.Client
	nfs.Deleter
}

type TestingClient interface {
	ClientWithDeleter

	FillFilesystemWithDefaultTree(
		ctx context.Context,
		filesystemID string,
		filesPerDir int,
		dirsPerDir int,
		depth int,
	) *tasks_common.StringSet
}

////////////////////////////////////////////////////////////////////////////////

type testingClient struct {
	nfs.Client
	deleter nfs.Deleter
	t       *testing.T
}

func (c *testingClient) Close() error {
	err := c.deleter.Close()
	if err != nil {
		return err
	}

	return c.Client.Close()
}

func (c *testingClient) Delete(
	ctx context.Context,
	filesystemID string,
	force bool,
) error {

	return c.deleter.Delete(ctx, filesystemID, force)
}

func (c *testingClient) FillFilesystemWithDefaultTree(
	ctx context.Context,
	filesystemID string,
	filesPerDir int,
	dirsPerDir int,
	depth int,
) *tasks_common.StringSet {

	session, err := c.CreateSession(ctx, filesystemID, "", false)
	require.NoError(c.t, err)
	defer func() {
		err := session.Close(ctx)
		require.NoError(c.t, err)
	}()

	layers := make([]FilesystemLayerConfig, depth)
	for i := 0; i < depth; i++ {
		layers[i] = FilesystemLayerConfig{
			DirsCount:  dirsPerDir,
			FilesCount: filesPerDir,
		}
	}

	tree := HomogeneousDirectoryTree(layers)
	model := NewParallelFilesystemModel(c.t, ctx, session, tree)
	model.CreateAllNodesRecursively()

	return model.ExpectedNodeNames()
}

////////////////////////////////////////////////////////////////////////////////

func NewTestingClient(
	t *testing.T,
	ctx context.Context,
	factory nfs.Factory,
	zoneID string,
) TestingClient {

	client, err := factory.NewClient(ctx, zoneID)
	require.NoError(t, err)

	deleter, err := factory.NewDeleter(ctx, zoneID)
	require.NoError(t, err)

	return &testingClient{
		Client:  client,
		deleter: deleter,
		t:       t,
	}
}
