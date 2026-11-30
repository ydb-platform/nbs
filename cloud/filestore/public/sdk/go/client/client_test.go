package client

import (
	"testing"

	"github.com/stretchr/testify/assert"
	protos "github.com/ydb-platform/nbs/cloud/filestore/public/api/protos"
	"golang.org/x/net/context"
)

////////////////////////////////////////////////////////////////////////////////

func TestCreateFileStoreShouldPassExplicitShardCount(t *testing.T) {
	var requests []*protos.TCreateFileStoreRequest

	client := &Client{
		Impl: &testClient{
			CreateFileStoreHandler: func(
				ctx context.Context,
				req *protos.TCreateFileStoreRequest,
			) (*protos.TCreateFileStoreResponse, error) {
				requests = append(requests, req)
				return &protos.TCreateFileStoreResponse{}, nil
			},
		},
	}

	zero := uint32(0)
	two := uint32(2)
	for _, shardCount := range []*uint32{nil, &zero, &two} {
		_, err := client.CreateFileStore(
			context.TODO(),
			"fs",
			&CreateFileStoreOpts{
				BlockSize:   4096,
				BlocksCount: 1024,
				ShardCount:  shardCount,
			},
		)
		assert.NoError(t, err)
	}

	if assert.Len(t, requests, 3) {
		// an absent shard count is not the same as an explicit zero
		assert.Nil(t, requests[0].ShardCount)

		if assert.NotNil(t, requests[1].ShardCount) {
			assert.Equal(t, uint32(0), *requests[1].ShardCount)
		}

		if assert.NotNil(t, requests[2].ShardCount) {
			assert.Equal(t, uint32(2), *requests[2].ShardCount)
		}
	}
}
