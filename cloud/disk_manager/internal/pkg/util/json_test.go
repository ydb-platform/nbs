package util

import (
	"encoding/json"
	"testing"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"

	dataplane_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	disk_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks/common"
	"github.com/ydb-platform/nbs/cloud/tasks/storage"
)

func TestExportTaskStateJSONOmitsCheckpoint(t *testing.T) {
	state := &dataplane_protos.ExportSnapshotTaskState{
		Source:            "primary",
		ExportState:       []byte(`{"completed":false}`),
		Progress:          0.5,
		UploadWorkerLimit: 2,
	}
	data, err := proto.Marshal(state)
	require.NoError(t, err)

	for _, taskType := range []string{
		"dataplane.ExportSnapshotToS3", "dataplane.ExportImageToS3",
	} {
		t.Run(taskType, func(t *testing.T) {
			dump := TaskStateToJSON(&storage.TaskState{
				TaskType: taskType,
				State:    data,
			})
			encoded, err := dump.Marshal()
			require.NoError(t, err)
			var decoded struct {
				State json.RawMessage `json:"state"`
			}
			require.NoError(t, json.Unmarshal(encoded, &decoded))
			require.JSONEq(t,
				`{"Source":"primary","Progress":0.5,"UploadWorkerLimit":2}`,
				string(decoded.State),
			)

			// Formatting must preserve the complete underlying protobuf state.
			retained, err := proto.Marshal(dump.State)
			require.NoError(t, err)
			require.Equal(t, data, retained)
		})
	}
}

func TestTaskStateToJSONIncludesVolumeLinkTransfer(t *testing.T) {
	// Serialize the same request and state stored by the runner.
	request := &disk_protos.TransferVolumeViaLinkRequest{
		LogicalDiskId:              "leader",
		DstCellId:                  "target-cell",
		ZoneId:                     "zone-a",
		ExpectedSourceCreateTaskId: "create-task",
		ExpectedSourceCellId:       "source-cell",
	}

	state := &disk_protos.TransferVolumeViaLinkTaskState{
		SrcDisk:      &types.Disk{ZoneId: "source-cell", DiskId: "leader-copy"},
		DstDisk:      &types.Disk{ZoneId: "target-cell", DiskId: "leader"},
		LinkUUID:     "uuid",
		DiskLocked:   true,
		Status:       "LINK_STATUS_PREPARING",
		ErrorMessage: "diagnostic",
	}

	requestBytes, err := proto.Marshal(request)
	require.NoError(t, err)
	stateBytes, err := proto.Marshal(state)
	require.NoError(t, err)

	// Verify the task types used by the inspection API.
	converted := TaskStateToJSON(&storage.TaskState{
		TaskType:     "disks.TransferVolumeViaLink",
		Request:      requestBytes,
		State:        stateBytes,
		Dependencies: common.NewStringSet(),
	})
	decodedRequest := converted.Request.(*disk_protos.TransferVolumeViaLinkRequest)
	require.Equal(t, "leader", decodedRequest.LogicalDiskId)
	require.Equal(t, "target-cell", decodedRequest.DstCellId)
	require.Equal(t, "zone-a", decodedRequest.ZoneId)
	require.Equal(t, "create-task", decodedRequest.ExpectedSourceCreateTaskId)
	require.Equal(t, "source-cell", decodedRequest.ExpectedSourceCellId)
	decoded := converted.State.(*disk_protos.TransferVolumeViaLinkTaskState)
	require.Equal(t, "uuid", decoded.LinkUUID)
	require.Equal(t, "leader-copy", decoded.SrcDisk.DiskId)
	require.True(t, decoded.DiskLocked)

	encoded, err := converted.Marshal()
	require.NoError(t, err)
	var document map[string]interface{}
	require.NoError(t, json.Unmarshal(encoded, &document))
	require.NotEmpty(t, document["request"])
	require.NotEmpty(t, document["state"])
}
