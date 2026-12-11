package util

import (
	"encoding/json"
	"testing"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"

	dataplane_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	disk_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/protos"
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
	request := &disk_protos.TransferVolumeViaLinkRequest{LogicalDiskId: "disk"}
	state := &disk_protos.TransferVolumeViaLinkTaskState{LinkUUID: "uuid"}

	requestBytes, err := proto.Marshal(request)
	require.NoError(t, err)
	stateBytes, err := proto.Marshal(state)
	require.NoError(t, err)

	// Verify the task types used by the inspection API.
	converted := TaskStateToJSON(&storage.TaskState{
		TaskType: "disks.TransferVolumeViaLink",
		Request:  requestBytes,
		State:    stateBytes,
	})
	require.True(
		t,
		proto.Equal(request, converted.Request),
		"%v",
		converted.Request,
	)
	require.True(t, proto.Equal(state, converted.State), "%v", converted.State)
}
