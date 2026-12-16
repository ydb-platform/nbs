package admin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	nbs_client "github.com/ydb-platform/nbs/cloud/blockstore/public/sdk/go/client"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	pool_storage "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/storage"
	pool_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/storage/mocks"
)

////////////////////////////////////////////////////////////////////////////////

type diskConsistencyNBSStub struct {
	list     func(context.Context) ([]string, error)
	describe func(context.Context, string) (nbs.DiskParams, error)
}

func (s diskConsistencyNBSStub) List(ctx context.Context) ([]string, error) {
	return s.list(ctx)
}

func (s diskConsistencyNBSStub) DescribeExact(
	ctx context.Context,
	diskID string,
) (nbs.DiskParams, error) {

	return s.describe(ctx, diskID)
}

func newDiskConsistencyStorage(
	t *testing.T,
	ids []string,
	disks []pool_storage.BaseDiskState,
	err error,
) *pool_mocks.StorageMock {

	t.Helper()

	storage := pool_mocks.NewStorageMock()
	storage.On("GetBaseDiskStates", mock.Anything, ids).
		Return(disks, err).Once()
	t.Cleanup(func() { storage.AssertExpectations(t) })

	return storage
}

func diskConsistencyNotFound() error {
	return &nbs_client.ClientError{
		Code:    nbs_client.E_NOT_FOUND,
		Message: "volume not found",
	}
}

// Keep the UUIDv4 version and variant fixed; use the last component for a unique index.
func diskConsistencyTestBaseDiskID(index int) string {
	return fmt.Sprintf("base-00000000-0000-4000-8000-%012x", index)
}

////////////////////////////////////////////////////////////////////////////////

func newDiskConsistencyTestReport() *diskConsistencyCheckResult {
	return &diskConsistencyCheckResult{
		ZoneID:                  "cell",
		DesynchronizedBaseDisks: []diskConsistencyBaseDisk{},
		UncheckedDisks:          []diskConsistencyUncheckedDisk{},
		Warnings:                []string{},
	}
}

func TestDiskConsistencyCommandRegistration(t *testing.T) {
	cmd, _, err := newDisksCmd(nil, nil).Find([]string{"check-consistency"})
	require.NoError(t, err)
	require.Equal(t, "check-consistency", cmd.Name())
	require.Equal(t, "disks check-consistency", cmd.CommandPath())
}

func TestDiskConsistencyCommandFlags(t *testing.T) {
	testCases := []struct {
		name string
		args []string
		err  string
	}{
		{name: "missing cell", args: []string{"--describe-parallelism=1"}, err: "zone-id"},
		{name: "missing parallelism", args: []string{"--zone-id=cell"}, err: "describe-parallelism"},
		{name: "empty cell", args: []string{"--zone-id=", "--describe-parallelism=1"}, err: "--zone-id must not be empty"},
		{name: "zero", args: []string{"--zone-id=cell", "--describe-parallelism=0"}, err: "at least 1"},
		{name: "negative", args: []string{"--zone-id=cell", "--describe-parallelism=-1"}, err: "at least 1"},
		{name: "unexpected argument", args: []string{"--zone-id=cell", "--describe-parallelism=1", "extra"}, err: "unknown command"},
		{name: "valid", args: []string{"--zone-id=cell", "--describe-parallelism=3"}},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			c := &diskConsistencyCheck{}
			called := false
			cmd := c.command(func(ctx context.Context) (*diskConsistencyCheckResult, error) {
				called = true
				require.Equal(t, "cell", c.zoneID)
				require.Equal(t, 3, c.describeParallelism)
				return newDiskConsistencyTestReport(), nil
			})

			var output, diagnostic bytes.Buffer
			cmd.SetOut(&output)
			cmd.SetErr(&diagnostic)
			cmd.SetArgs(tc.args)

			err := cmd.Execute()
			if tc.err != "" {
				require.ErrorContains(t, err, tc.err)
				require.False(t, called)
				require.Contains(t, output.String(), "Usage:")
			} else {
				require.NoError(t, err)
				require.True(t, called)
			}
		})
	}
}

func TestDiskConsistencyCommandReports(t *testing.T) {
	outcomes := []string{"complete", "mismatch", "incomplete", "interrupted", "source error"}

	for _, outcome := range outcomes {
		t.Run(outcome, func(t *testing.T) {
			report := newDiskConsistencyTestReport()
			var checkErr error

			switch outcome {
			case "mismatch":
				report.DesynchronizedBaseDisks = append(report.DesynchronizedBaseDisks, diskConsistencyBaseDisk{
					DiskID: diskConsistencyTestBaseDiskID(1),
				})
			case "incomplete":
				report.UncheckedDisks = append(report.UncheckedDisks, diskConsistencyUncheckedDisk{
					DiskID: diskConsistencyTestBaseDiskID(1), Error: "confirming describe: timeout",
				})
				checkErr = errors.New("check incomplete")
			case "interrupted":
				report.Interrupted = true
				checkErr = context.Canceled
			case "source error":
				report = nil
				checkErr = errors.New("DM read failed")
			}

			cmd := (&diskConsistencyCheck{}).command(func(context.Context) (*diskConsistencyCheckResult, error) {
				return report, checkErr
			})

			var output, diagnostic bytes.Buffer
			cmd.SetOut(&output)
			cmd.SetErr(&diagnostic)
			cmd.SetArgs([]string{"--zone-id=cell", "--describe-parallelism=2"})

			err := cmd.Execute()
			if checkErr == nil {
				require.NoError(t, err)
				require.Empty(t, diagnostic.String())
			} else {
				require.ErrorIs(t, err, checkErr)
				require.Contains(t, diagnostic.String(), checkErr.Error())
			}

			require.NotContains(t, output.String()+diagnostic.String(), "Usage:")

			if report == nil {
				require.Empty(t, output.String())
				return
			}

			var decoded diskConsistencyCheckResult
			decoder := json.NewDecoder(&output)
			require.NoError(t, decoder.Decode(&decoded))
			require.Equal(t, *report, decoded)
			require.ErrorIs(t, decoder.Decode(&decoded), io.EOF)
		})
	}
}

func TestDiskConsistencyCommandJSON(t *testing.T) {
	report := newDiskConsistencyTestReport()
	report.DesynchronizedBaseDisks = []diskConsistencyBaseDisk{
		{DiskID: diskConsistencyTestBaseDiskID(1)},
	}
	report.UncheckedDisks = []diskConsistencyUncheckedDisk{{DiskID: diskConsistencyTestBaseDiskID(2), Error: "confirming describe: timeout"}}
	report.Warnings = []string{"check interrupted"}
	report.Interrupted = true

	cmd := (&diskConsistencyCheck{}).command(func(context.Context) (*diskConsistencyCheckResult, error) {
		return report, context.Canceled
	})

	var output bytes.Buffer
	cmd.SetOut(&output)
	cmd.SetErr(io.Discard)
	cmd.SetArgs([]string{"--zone-id=cell", "--describe-parallelism=1"})
	require.ErrorIs(t, cmd.Execute(), context.Canceled)
	require.Contains(t, output.String(), "\n  \"zone_id\":")
	require.JSONEq(t, `{
		"zone_id": "cell",
		"desynchronized_base_disks": [
			{"disk_id": "base-00000000-0000-4000-8000-000000000001"}
		],
		"unchecked_disks": [{"disk_id": "base-00000000-0000-4000-8000-000000000002", "error": "confirming describe: timeout"}],
		"warnings": ["check interrupted"],
		"interrupted": true
	}`, output.String())
}

////////////////////////////////////////////////////////////////////////////////

func TestDiskConsistencyStates(t *testing.T) {
	testCases := []struct {
		status         string
		desynchronized bool
	}{
		{status: "", desynchronized: true},
		{status: "scheduling"},
		{status: "creating"},
		{status: "ready"},
		{status: "deleting"},
		{status: "deleted", desynchronized: true},
		{status: "creation_failed"},
	}

	for _, tc := range testCases {
		t.Run("dm="+tc.status, func(t *testing.T) {
			ids := []string{diskConsistencyTestBaseDiskID(1)}
			var disks []pool_storage.BaseDiskState
			if tc.status != "" {
				disks = append(disks, pool_storage.BaseDiskState{ID: ids[0], Status: tc.status})
			}

			storage := newDiskConsistencyStorage(t, ids, disks, nil)
			var describedIDs []string
			client := diskConsistencyNBSStub{
				list: func(context.Context) ([]string, error) { return ids, nil },
				describe: func(ctx context.Context, id string) (nbs.DiskParams, error) {
					describedIDs = append(describedIDs, id)
					return nbs.DiskParams{}, nil
				},
			}

			result, err := checkDiskConsistency(context.Background(), client, storage, "cell", "base-", 1)
			require.NoError(t, err)

			expected := newDiskConsistencyTestReport()
			if tc.desynchronized {
				expected.DesynchronizedBaseDisks = []diskConsistencyBaseDisk{{DiskID: ids[0]}}
				require.Equal(t, ids, describedIDs)
			} else {
				require.Empty(t, describedIDs)
			}

			require.Equal(t, expected, result)
		})
	}
}

func TestDiskConsistencyDiskTypes(t *testing.T) {
	baseID := diskConsistencyTestBaseDiskID(1)
	testCases := []struct {
		name     string
		id       string
		expected diskConsistencyDiskType
	}{
		{name: "base", id: baseID, expected: diskConsistencyDiskTypeBase},
		{name: "base copy", id: baseID + "-copy", expected: diskConsistencyDiskTypeBase},
		{name: "proxy hyphen", id: "proxy-disk_snapshot", expected: diskConsistencyDiskTypeProxyOverlay},
		{name: "proxy underscore", id: "proxy_disk_snapshot", expected: diskConsistencyDiskTypeProxyOverlay},
		{name: "proxy copy", id: "proxy_disk_snapshot-copy", expected: diskConsistencyDiskTypeProxyOverlay},
		{name: "ordinary", id: "disk", expected: diskConsistencyDiskTypeCommon},
		{name: "ordinary copy", id: "disk-copy", expected: diskConsistencyDiskTypeCommon},
		{name: "invalid UUID", id: "base-not-a-uuid", expected: diskConsistencyDiskTypeCommon},
		{name: "wrong UUID version", id: "base-00000000-0000-1000-8000-000000000001", expected: diskConsistencyDiskTypeCommon},
		{name: "wrong UUID variant", id: "base-00000000-0000-4000-c000-000000000001", expected: diskConsistencyDiskTypeCommon},
		{name: "uppercase UUID", id: "base-ABCDEFAB-0000-4000-8000-000000000001", expected: diskConsistencyDiskTypeCommon},
		{name: "compact UUID", id: "base-00000000000040008000000000000001", expected: diskConsistencyDiskTypeCommon},
		{name: "extra suffix", id: baseID + "-extra", expected: diskConsistencyDiskTypeCommon},
		{name: "wrong prefix", id: "other-00000000-0000-4000-8000-000000000001", expected: diskConsistencyDiskTypeCommon},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			diskType := classifyDiskForConsistency(tc.id, "base-")
			require.Equal(t, tc.expected, diskType)
		})
	}
}

func TestDiskConsistencyClassification(t *testing.T) {
	const prefix = "custom-"
	const missingID = prefix + "00000000-0000-4000-8000-000000000001"
	const readyID = prefix + "00000000-0000-4000-8000-000000000002"

	storage := newDiskConsistencyStorage(t, []string{missingID, readyID},
		[]pool_storage.BaseDiskState{{ID: readyID, Status: "ready"}}, nil)

	client := diskConsistencyNBSStub{
		list: func(context.Context) ([]string, error) {
			return []string{
				missingID, readyID, "common-user", "ordinary-disk",
				"proxy-snapshot", "proxy_snapshot", prefix + "not-a-uuid",
				diskConsistencyTestBaseDiskID(3),
			}, nil
		},
		describe: func(ctx context.Context, id string) (nbs.DiskParams, error) {
			require.Equal(t, missingID, id)
			// Classification uses the name even if metadata suggests another type.
			return nbs.DiskParams{BaseDiskID: "another-base"}, nil
		},
	}

	result, err := checkDiskConsistency(context.Background(), client, storage, "cell", prefix, 1)
	require.NoError(t, err)

	expected := newDiskConsistencyTestReport()
	expected.DesynchronizedBaseDisks = []diskConsistencyBaseDisk{{DiskID: missingID}}
	require.Equal(t, expected, result)
}

func TestDiskConsistencyNoBaseDisks(t *testing.T) {
	testCases := []struct {
		name string
		ids  []string
	}{
		{name: "empty NBS"},
		{name: "ordinary and proxy disks", ids: []string{"disk", "disk-copy", "base-not-a-uuid", "proxy-snapshot", "proxy_snapshot"}},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			client := diskConsistencyNBSStub{
				list: func(context.Context) ([]string, error) { return tc.ids, nil },
			}

			result, err := checkDiskConsistency(context.Background(), client, pool_mocks.NewStorageMock(), "cell", "base-", 1)
			require.NoError(t, err)
			require.Equal(t, newDiskConsistencyTestReport(), result)
		})
	}
}

func TestDiskConsistencyConfirmation(t *testing.T) {
	describeErr := errors.New("RPC unavailable")
	testCases := []struct {
		name           string
		err            error
		desynchronized bool
		unchecked      bool
	}{
		{name: "exists", desynchronized: true},
		{name: "not found", err: diskConsistencyNotFound()},
		{name: "error", err: describeErr, unchecked: true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ids := []string{diskConsistencyTestBaseDiskID(1)}
			storage := newDiskConsistencyStorage(t, ids,
				[]pool_storage.BaseDiskState{{ID: ids[0], Status: "deleted"}}, nil)

			client := diskConsistencyNBSStub{
				list: func(context.Context) ([]string, error) { return ids, nil },
				describe: func(context.Context, string) (nbs.DiskParams, error) {
					return nbs.DiskParams{}, tc.err
				},
			}

			result, err := checkDiskConsistency(context.Background(), client, storage, "cell", "base-", 1)
			if tc.unchecked {
				require.ErrorContains(t, err, "incomplete")
				require.Len(t, result.UncheckedDisks, 1)
				require.Equal(t, ids[0], result.UncheckedDisks[0].DiskID)
				require.Contains(t, result.UncheckedDisks[0].Error, describeErr.Error())
			} else {
				require.NoError(t, err)
				require.Empty(t, result.UncheckedDisks)
			}

			if tc.desynchronized {
				require.Equal(t, []diskConsistencyBaseDisk{{DiskID: ids[0]}}, result.DesynchronizedBaseDisks)
			} else {
				require.Empty(t, result.DesynchronizedBaseDisks)
			}
		})
	}
}

func TestDiskConsistencyCopyDiskIDs(t *testing.T) {
	testCases := []struct {
		name           string
		disks          []pool_storage.BaseDiskState
		desynchronized bool
	}{
		{name: "present", disks: []pool_storage.BaseDiskState{{ID: diskConsistencyTestBaseDiskID(1), Status: "ready"}}},
		{name: "missing", desynchronized: true},
		{name: "deleted", disks: []pool_storage.BaseDiskState{{ID: diskConsistencyTestBaseDiskID(1), Status: "deleted"}}, desynchronized: true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ids := []string{diskConsistencyTestBaseDiskID(1), diskConsistencyTestBaseDiskID(1) + "-copy"}
			storage := newDiskConsistencyStorage(t, []string{diskConsistencyTestBaseDiskID(1)}, tc.disks, nil)
			var describedIDs []string
			client := diskConsistencyNBSStub{
				list: func(context.Context) ([]string, error) { return ids, nil },
				describe: func(ctx context.Context, id string) (nbs.DiskParams, error) {
					describedIDs = append(describedIDs, id)
					return nbs.DiskParams{}, nil
				},
			}

			result, err := checkDiskConsistency(context.Background(), client, storage, "cell", "base-", 1)
			require.NoError(t, err)
			if tc.desynchronized {
				require.Equal(t, ids, describedIDs)
				require.Equal(t, []diskConsistencyBaseDisk{
					{DiskID: ids[0]}, {DiskID: ids[1]},
				}, result.DesynchronizedBaseDisks)
			} else {
				require.Empty(t, describedIDs)
				require.Empty(t, result.DesynchronizedBaseDisks)
			}
		})
	}
}

func TestDiskConsistencyDMReadBatches(t *testing.T) {
	// Leave one ID in the final comparison batch.
	const batchSize = diskConsistencyComparisonBatchSize

	ids := make([]string, batchSize+1)
	var disks []pool_storage.BaseDiskState
	for i := range ids {
		ids[i] = diskConsistencyTestBaseDiskID(i)
		if i > 0 && i < batchSize {
			disks = append(disks, pool_storage.BaseDiskState{ID: ids[i], Status: "ready"})
		}
	}

	testCases := []struct {
		name    string
		readErr error
	}{
		{name: "success"},
		{name: "later batch error", readErr: errors.New("DM read failed after a row")},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			storage := newDiskConsistencyStorage(t, ids[:batchSize], disks, nil)
			storage.On("GetBaseDiskStates", mock.Anything, ids[batchSize:]).
				Return([]pool_storage.BaseDiskState{{ID: ids[batchSize], Status: "deleted"}}, tc.readErr).Once()

			var describedIDs []string
			client := diskConsistencyNBSStub{
				list: func(context.Context) ([]string, error) { return ids, nil },
				describe: func(ctx context.Context, id string) (nbs.DiskParams, error) {
					describedIDs = append(describedIDs, id)
					return nbs.DiskParams{}, nil
				},
			}

			result, err := checkDiskConsistency(context.Background(), client, storage, "cell", "base-", 1)
			if tc.readErr != nil {
				require.ErrorIs(t, err, tc.readErr)
				require.Nil(t, result)
				require.Empty(t, describedIDs)
				return
			}

			require.NoError(t, err)
			require.Equal(t, []string{ids[0], ids[batchSize]}, describedIDs)
			require.Equal(t, []diskConsistencyBaseDisk{
				{DiskID: ids[0]}, {DiskID: ids[batchSize]},
			}, result.DesynchronizedBaseDisks)
		})
	}
}

func TestDiskConsistencyInputErrors(t *testing.T) {
	listErrors := []error{errors.New("list failed"), diskConsistencyNotFound()}

	for _, listErr := range listErrors {
		t.Run("list/"+listErr.Error(), func(t *testing.T) {
			client := diskConsistencyNBSStub{
				list: func(context.Context) ([]string, error) { return nil, listErr },
			}

			result, err := checkDiskConsistency(context.Background(), client, pool_mocks.NewStorageMock(), "cell", "base-", 1)
			require.ErrorIs(t, err, listErr)
			require.Nil(t, result)
		})
	}

	t.Run("cancelled during DM read", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		ids := []string{diskConsistencyTestBaseDiskID(1)}
		storage := newDiskConsistencyStorage(t, ids, nil, nil)
		storage.ExpectedCalls[0].Run(func(mock.Arguments) { cancel() })

		client := diskConsistencyNBSStub{
			list: func(context.Context) ([]string, error) { return ids, nil },
		}

		result, err := checkDiskConsistency(ctx, client, storage, "cell", "base-", 1)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, result)
	})
}

func TestDiskConsistencyParallelism(t *testing.T) {
	// Exceeds both parallelism values to check that workers keep consuming IDs.
	const diskCount = 7
	ids := make([]string, diskCount)
	for i := range ids {
		ids[i] = diskConsistencyTestBaseDiskID(i)
	}

	parallelismValues := []int{1, 3}

	for _, parallelism := range parallelismValues {
		t.Run(fmt.Sprint(parallelism), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			started := make(chan struct{}, diskCount)
			release := make(chan struct{})
			var mu sync.Mutex
			var active, maxActive int
			var describedIDs []string

			storage := newDiskConsistencyStorage(t, ids, nil, nil)
			client := diskConsistencyNBSStub{
				list: func(context.Context) ([]string, error) { return ids, nil },
				describe: func(ctx context.Context, id string) (nbs.DiskParams, error) {
					mu.Lock()
					active++
					maxActive = max(maxActive, active)
					describedIDs = append(describedIDs, id)
					mu.Unlock()
					defer func() {
						mu.Lock()
						active--
						mu.Unlock()
					}()

					started <- struct{}{}
					select {
					case <-release:
						return nbs.DiskParams{}, nil
					case <-ctx.Done():
						return nbs.DiskParams{}, ctx.Err()
					}
				},
			}

			var result *diskConsistencyCheckResult
			var err error
			done := make(chan struct{})
			go func() {
				defer close(done)
				result, err = checkDiskConsistency(ctx, client, storage, "cell", "base-", parallelism)
			}()
			t.Cleanup(func() {
				cancel()
				<-done
			})

			for i := 0; i < parallelism; i++ {
				select {
				case <-started:
				case <-ctx.Done():
					t.Fatal("describes did not reach requested parallelism")
				}
			}

			close(release)

			select {
			case <-done:
			case <-ctx.Done():
				t.Fatal("consistency check did not finish")
			}

			require.NoError(t, err)
			require.Len(t, result.DesynchronizedBaseDisks, diskCount)
			require.Equal(t, parallelism, maxActive)
			require.Zero(t, active)
			require.ElementsMatch(t, ids, describedIDs)
		})
	}
}

func TestDiskConsistencyListsNBSBeforeDMReadAndConfirmation(t *testing.T) {
	var events []string
	storage := newDiskConsistencyStorage(t, []string{diskConsistencyTestBaseDiskID(1)}, nil, nil)
	storage.ExpectedCalls[0].Run(func(mock.Arguments) { events = append(events, "DM read") })

	client := diskConsistencyNBSStub{
		list: func(context.Context) ([]string, error) {
			events = append(events, "NBS list")
			return []string{diskConsistencyTestBaseDiskID(1)}, nil
		},
		describe: func(context.Context, string) (nbs.DiskParams, error) {
			events = append(events, "confirming describe")
			return nbs.DiskParams{}, nil
		},
	}

	result, err := checkDiskConsistency(context.Background(), client, storage, "cell", "base-", 1)
	require.NoError(t, err)
	require.Len(t, result.DesynchronizedBaseDisks, 1)
	require.Equal(t, []string{"NBS list", "DM read", "confirming describe"}, events)
}

func TestDiskConsistencyCancellationDuringConfirmation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ids := []string{diskConsistencyTestBaseDiskID(1), diskConsistencyTestBaseDiskID(2), diskConsistencyTestBaseDiskID(3)}
	storage := newDiskConsistencyStorage(t, ids, nil, nil)

	var calls atomic.Int32
	var confirmedDiskID string
	secondStarted := make(chan struct{})
	client := diskConsistencyNBSStub{
		list: func(context.Context) ([]string, error) { return ids, nil },
		describe: func(ctx context.Context, id string) (nbs.DiskParams, error) {
			switch calls.Add(1) {
			case 1:
				confirmedDiskID = id
				select {
				case <-secondStarted:
					cancel()
					return nbs.DiskParams{}, nil
				case <-ctx.Done():
					return nbs.DiskParams{}, ctx.Err()
				}
			case 2:
				close(secondStarted)
				<-ctx.Done()
				return nbs.DiskParams{}, ctx.Err()
			default:
				return nbs.DiskParams{}, fmt.Errorf("unexpected describe for %q", id)
			}
		},
	}

	var result *diskConsistencyCheckResult
	var err error
	done := make(chan struct{})
	go func() {
		defer close(done)
		result, err = checkDiskConsistency(ctx, client, storage, "cell", "base-", 2)
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("consistency check did not finish after cancellation")
	}

	require.ErrorIs(t, err, context.Canceled)
	require.True(t, result.Interrupted)
	require.EqualValues(t, 2, calls.Load())
	require.Equal(t, []diskConsistencyBaseDisk{{DiskID: confirmedDiskID}}, result.DesynchronizedBaseDisks)
	require.Len(t, result.UncheckedDisks, 1)
	require.NotEmpty(t, result.Warnings)
}

func TestDiskConsistencyConfirmationErrorsDoNotCancel(t *testing.T) {
	ids := []string{diskConsistencyTestBaseDiskID(1), diskConsistencyTestBaseDiskID(2)}
	storage := newDiskConsistencyStorage(t, ids, nil, nil)

	client := diskConsistencyNBSStub{
		list: func(context.Context) ([]string, error) { return ids, nil },
		describe: func(ctx context.Context, id string) (nbs.DiskParams, error) {
			if id == diskConsistencyTestBaseDiskID(1) {
				return nbs.DiskParams{}, context.DeadlineExceeded
			}

			return nbs.DiskParams{}, nil
		},
	}

	result, err := checkDiskConsistency(context.Background(), client, storage, "cell", "base-", 2)
	require.ErrorContains(t, err, "incomplete")
	require.False(t, result.Interrupted)
	require.Equal(t, []diskConsistencyBaseDisk{{DiskID: diskConsistencyTestBaseDiskID(2)}}, result.DesynchronizedBaseDisks)
	require.Len(t, result.UncheckedDisks, 1)
	require.Equal(t, diskConsistencyTestBaseDiskID(1), result.UncheckedDisks[0].DiskID)
	require.Empty(t, result.Warnings)
}
