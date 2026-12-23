package admin

import (
	"testing"

	"github.com/stretchr/testify/require"
)

////////////////////////////////////////////////////////////////////////////////

func TestRetireBaseDiskRequestSource(t *testing.T) {
	// Build the request without source flags and verify source omission.
	command := retireBaseDisk{baseDiskID: "base"}
	req, err := command.makeRequest(false)
	require.NoError(t, err)
	require.Equal(t, "base", req.BaseDiskId)
	require.Nil(t, req.SrcDiskId)

	// A complete source is copied into the RPC request.
	command.srcDiskID = "source"
	command.srcDiskZoneID = "zone"
	req, err = command.makeRequest(true)
	require.NoError(t, err)
	require.NotNil(t, req.SrcDiskId)
	require.Equal(t, "source", req.SrcDiskId.DiskId)
	require.Equal(t, "zone", req.SrcDiskId.ZoneId)
}

func TestRetireBaseDiskRejectsIncompleteSourceFlags(t *testing.T) {
	for _, testCase := range []struct {
		name string
		args []string
	}{
		{name: "disk_id_only", args: []string{"--src-disk-id=source"}},
		{
			name: "zone_id_only",
			args: []string{"--src-disk-zone-id=zone"},
		},
		{name: "explicitly_empty_id", args: []string{"--src-disk-id="}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			// Reject the input before creating the RPC client.
			cmd := newRetireBaseDiskCmd(nil)
			args := []string{"--id=base"}
			cmd.SetArgs(append(args, testCase.args...))
			require.ErrorContains(
				t,
				cmd.Execute(),
				"set both --src-disk-id and --src-disk-zone-id",
			)
		})
	}
}
