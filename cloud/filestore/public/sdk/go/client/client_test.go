package client

import (
	"testing"

	"github.com/stretchr/testify/assert"
	protos "github.com/ydb-platform/nbs/cloud/filestore/public/api/protos"
	"golang.org/x/net/context"
)

////////////////////////////////////////////////////////////////////////////////

func TestCreateFileStoreShouldPassDisableAutomaticShardCreation(t *testing.T) {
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

	_, err := client.CreateFileStore(
		context.TODO(),
		"fs",
		&CreateFileStoreOpts{
			BlockSize:   4096,
			BlocksCount: 1024,

			DisableAutomaticShardCreation: true,
		},
	)
	assert.NoError(t, err)

	_, err = client.CreateFileStore(
		context.TODO(),
		"fs",
		&CreateFileStoreOpts{
			BlockSize:   4096,
			BlocksCount: 1024,
		},
	)
	assert.NoError(t, err)

	if assert.Len(t, requests, 2) {
		assert.True(t, requests[0].DisableAutomaticShardCreation)
		assert.False(t, requests[1].DisableAutomaticShardCreation)
	}
}
