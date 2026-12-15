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
	disks []pool_storage.BaseDiskState,
	err error,
) *pool_mocks.StorageMock {

	t.Helper()

	storage := pool_mocks.NewStorageMock()
	storage.On("ListAllBaseDiskStatesInZone", mock.Anything, "cell").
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
					DiskID: "base", ExistsIn: "nbs", OverlayDiskIDs: []string{},
				})
			case "incomplete":
				report.UncheckedDisks = append(report.UncheckedDisks, diskConsistencyUncheckedDisk{
					DiskID: "disk", Error: "initial describe: timeout",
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
		{DiskID: "absent", ExistsIn: "nbs", OverlayDiskIDs: []string{}},
		{DiskID: "deleted", ExistsIn: "nbs", DMStatus: "deleted", OverlayDiskIDs: []string{"overlay"}},
		{DiskID: "ready", ExistsIn: "dm", DMStatus: "ready", OverlayDiskIDs: []string{}},
	}
	report.UncheckedDisks = []diskConsistencyUncheckedDisk{{DiskID: "unknown", Error: "initial describe: timeout"}}
	report.Warnings = []string{"references may be incomplete"}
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
			{"disk_id": "absent", "exists_in": "nbs", "dm_status": "", "overlay_disk_ids": []},
			{"disk_id": "deleted", "exists_in": "nbs", "dm_status": "deleted", "overlay_disk_ids": ["overlay"]},
			{"disk_id": "ready", "exists_in": "dm", "dm_status": "ready", "overlay_disk_ids": []}
		],
		"unchecked_disks": [{"disk_id": "unknown", "error": "initial describe: timeout"}],
		"warnings": ["references may be incomplete"],
		"interrupted": true
	}`, output.String())
}

////////////////////////////////////////////////////////////////////////////////

func TestDiskConsistencyStates(t *testing.T) {
	testCases := []struct {
		status           string
		existsInNBS      bool
		expectedExistsIn string
		expectedCalls    int
	}{
		{status: ""},
		{status: "scheduling"},
		{status: "creating"},
		{status: "ready", expectedExistsIn: "dm", expectedCalls: 1},
		{status: "deleting"},
		{status: "deleted"},
		{status: "creation_failed"},
		{status: "", existsInNBS: true, expectedExistsIn: "nbs", expectedCalls: 2},
		{status: "scheduling", existsInNBS: true, expectedCalls: 1},
		{status: "creating", existsInNBS: true, expectedCalls: 1},
		{status: "ready", existsInNBS: true, expectedCalls: 1},
		{status: "deleting", existsInNBS: true, expectedCalls: 1},
		{status: "deleted", existsInNBS: true, expectedExistsIn: "nbs", expectedCalls: 2},
		{status: "creation_failed", existsInNBS: true, expectedCalls: 1},
	}

	for _, tc := range testCases {
		t.Run(fmt.Sprintf("nbs=%v/dm=%s", tc.existsInNBS, tc.status), func(t *testing.T) {
			var disks []pool_storage.BaseDiskState
			if tc.status != "" {
				disks = append(disks, pool_storage.BaseDiskState{
					ID: "arbitrary-id", ZoneID: "cell", Status: tc.status,
				})
			}

			storage := newDiskConsistencyStorage(t, disks, nil)
			if tc.expectedExistsIn == "dm" {
				storage.On("GetBaseDiskStates", mock.Anything, []string{"arbitrary-id"}).
					Return(disks, nil).Once()
			}

			calls := 0
			client := diskConsistencyNBSStub{
				list: func(context.Context) ([]string, error) {
					if tc.existsInNBS {
						return []string{"arbitrary-id"}, nil
					}

					return nil, nil
				},
				describe: func(context.Context, string) (nbs.DiskParams, error) {
					calls++
					if !tc.existsInNBS {
						return nbs.DiskParams{}, diskConsistencyNotFound()
					}

					return nbs.DiskParams{IsSystem: true}, nil
				},
			}

			result, err := checkDiskConsistency(context.Background(), client, storage, "cell", 1)
			require.NoError(t, err)
			require.Equal(t, "cell", result.ZoneID)
			require.NotNil(t, result.DesynchronizedBaseDisks)
			require.NotNil(t, result.UncheckedDisks)
			require.NotNil(t, result.Warnings)
			require.Empty(t, result.UncheckedDisks)
			require.Empty(t, result.Warnings)
			require.False(t, result.Interrupted)

			if tc.expectedExistsIn == "" {
				require.Empty(t, result.DesynchronizedBaseDisks)
			} else {
				require.Equal(t, []diskConsistencyBaseDisk{{
					DiskID: "arbitrary-id", ExistsIn: tc.expectedExistsIn, DMStatus: tc.status,
					OverlayDiskIDs: []string{},
				}}, result.DesynchronizedBaseDisks)
			}

			require.Equal(t, tc.expectedCalls, calls)
		})
	}
}

func TestDiskConsistencyClassificationAndOverlayReferences(t *testing.T) {
	volumes := map[string]nbs.DiskParams{
		"base":             {IsSystem: true},
		"user-flat":        {},
		"user-overlay":     {BaseDiskID: "base"},
		"proxy-overlay":    {IsSystem: true, BaseDiskID: "base"},
		"dangling-overlay": {BaseDiskID: "missing"},
	}

	var ids []string
	for id := range volumes {
		ids = append(ids, id)
	}

	storage := newDiskConsistencyStorage(t, []pool_storage.BaseDiskState{
		{ID: "missing", ZoneID: "cell", Status: "ready"},
		// Presence is checked against every described volume, regardless of type.
		{ID: "user-flat", ZoneID: "cell", Status: "ready"},
		{ID: "user-overlay", ZoneID: "cell", Status: "ready"},
		{ID: "proxy-overlay", ZoneID: "cell", Status: "ready"},
	}, nil)
	storage.On("GetBaseDiskStates", mock.Anything, []string{"missing"}).
		Return([]pool_storage.BaseDiskState{{ID: "missing", Status: "ready"}}, nil).Once()

	client := diskConsistencyNBSStub{
		list: func(context.Context) ([]string, error) { return ids, nil },
		describe: func(ctx context.Context, id string) (nbs.DiskParams, error) {
			if volume, ok := volumes[id]; ok {
				return volume, nil
			}

			return nbs.DiskParams{}, diskConsistencyNotFound()
		},
	}

	result, err := checkDiskConsistency(context.Background(), client, storage, "cell", 3)
	require.NoError(t, err)
	require.Len(t, result.DesynchronizedBaseDisks, 2)

	for _, disk := range result.DesynchronizedBaseDisks {
		switch disk.DiskID {
		case "base":
			require.Equal(t, "nbs", disk.ExistsIn)
			require.Empty(t, disk.DMStatus)
			require.ElementsMatch(t, []string{"user-overlay", "proxy-overlay"}, disk.OverlayDiskIDs)
		case "missing":
			require.Equal(t, "dm", disk.ExistsIn)
			require.Equal(t, "ready", disk.DMStatus)
			require.Equal(t, []string{"dangling-overlay"}, disk.OverlayDiskIDs)
		default:
			t.Errorf("unexpected base disk %q", disk.DiskID)
		}
	}
}

func TestDiskConsistencyConfirmation(t *testing.T) {
	baseDisk := nbs.DiskParams{IsSystem: true}
	describeErr := errors.New("RPC unavailable")
	readErr := errors.New("YDB unavailable")
	testCases := []struct {
		name                 string
		dmStatus             string
		nbsIDs               []string
		confirmation         nbs.DiskParams
		confirmationErr      error
		dmConfirmationStatus string
		dmConfirmationErr    error
		expectedExistsIn     string
		expectedError        string
		expectedCalls        int
	}{
		{
			name: "nbs/exists", dmStatus: "deleted", nbsIDs: []string{"disk"},
			confirmation: baseDisk, expectedExistsIn: "nbs", expectedCalls: 2,
		},
		{
			name: "nbs/not found", dmStatus: "deleted", nbsIDs: []string{"disk"},
			confirmationErr: diskConsistencyNotFound(), expectedCalls: 2,
		},
		{
			name: "nbs/error", dmStatus: "deleted", nbsIDs: []string{"disk"},
			confirmationErr: describeErr, expectedError: describeErr.Error(), expectedCalls: 2,
		},
		{
			name: "dm/exists", dmStatus: "ready", confirmation: baseDisk,
			expectedCalls: 1,
		},
		{
			name: "dm/not found/still ready", dmStatus: "ready", confirmationErr: diskConsistencyNotFound(),
			dmConfirmationStatus: "ready", expectedExistsIn: "dm", expectedCalls: 1,
		},
		{
			name: "dm/not found/deleting", dmStatus: "ready", confirmationErr: diskConsistencyNotFound(),
			dmConfirmationStatus: "deleting", expectedCalls: 1,
		},
		{
			name: "dm/not found/deleted", dmStatus: "ready", confirmationErr: diskConsistencyNotFound(),
			dmConfirmationStatus: "deleted", expectedCalls: 1,
		},
		{
			name: "dm/not found/row absent", dmStatus: "ready", confirmationErr: diskConsistencyNotFound(),
			expectedCalls: 1,
		},
		{
			name: "dm/not found/read error", dmStatus: "ready", confirmationErr: diskConsistencyNotFound(),
			dmConfirmationErr: readErr, expectedError: readErr.Error(), expectedCalls: 1,
		},
		{
			name: "dm/not found/unknown status", dmStatus: "ready", confirmationErr: diskConsistencyNotFound(),
			dmConfirmationStatus: "unknown_42", expectedError: "unknown status", expectedCalls: 1,
		},
		{
			name: "dm/error", dmStatus: "ready", confirmationErr: describeErr,
			expectedError: describeErr.Error(), expectedCalls: 1,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			storage := newDiskConsistencyStorage(t, []pool_storage.BaseDiskState{
				{ID: "disk", ZoneID: "cell", Status: tc.dmStatus},
			}, nil)
			if len(tc.nbsIDs) == 0 && nbs.IsNotFoundError(tc.confirmationErr) {
				var disks []pool_storage.BaseDiskState
				if tc.dmConfirmationStatus != "" {
					disks = append(disks, pool_storage.BaseDiskState{
						ID: "disk", Status: tc.dmConfirmationStatus,
					})
				}

				storage.On("GetBaseDiskStates", mock.Anything, []string{"disk"}).
					Return(disks, tc.dmConfirmationErr).Once()
			}

			calls := 0
			client := diskConsistencyNBSStub{
				list: func(context.Context) ([]string, error) { return tc.nbsIDs, nil },
				describe: func(context.Context, string) (nbs.DiskParams, error) {
					calls++
					if len(tc.nbsIDs) != 0 && calls == 1 {
						return baseDisk, nil
					}

					return tc.confirmation, tc.confirmationErr
				},
			}

			result, err := checkDiskConsistency(context.Background(), client, storage, "cell", 1)
			if tc.expectedError != "" {
				require.Error(t, err)
				require.Len(t, result.UncheckedDisks, 1)
				require.Equal(t, "disk", result.UncheckedDisks[0].DiskID)
				require.Contains(t, result.UncheckedDisks[0].Error, "confirming ")
				require.Contains(t, result.UncheckedDisks[0].Error, tc.expectedError)
			} else {
				require.NoError(t, err)
				require.Empty(t, result.UncheckedDisks)
			}

			if tc.expectedExistsIn == "" {
				require.Empty(t, result.DesynchronizedBaseDisks)
			} else {
				require.Len(t, result.DesynchronizedBaseDisks, 1)
				require.Equal(t, tc.expectedExistsIn, result.DesynchronizedBaseDisks[0].ExistsIn)
			}

			require.Empty(t, result.Warnings)
			require.False(t, result.Interrupted)
			require.Equal(t, tc.expectedCalls, calls)
		})
	}
}

func TestDiskConsistencyInitialDescribeNotFound(t *testing.T) {
	disks := []pool_storage.BaseDiskState{
		{ID: "disk", ZoneID: "cell", Status: "ready"},
	}
	storage := newDiskConsistencyStorage(t, disks, nil)
	storage.On("GetBaseDiskStates", mock.Anything, []string{"disk"}).
		Return(disks, nil).Once()

	calls := make(map[string]int)
	client := diskConsistencyNBSStub{
		list: func(context.Context) ([]string, error) {
			return []string{"disk", "overlay", "good-base"}, nil
		},
		describe: func(ctx context.Context, id string) (nbs.DiskParams, error) {
			calls[id]++
			switch id {
			case "disk":
				return nbs.DiskParams{}, diskConsistencyNotFound()
			case "overlay":
				return nbs.DiskParams{BaseDiskID: "disk"}, nil
			default:
				return nbs.DiskParams{IsSystem: true}, nil
			}
		},
	}

	result, err := checkDiskConsistency(context.Background(), client, storage, "cell", 1)
	require.NoError(t, err)
	require.False(t, result.Interrupted)
	require.Empty(t, result.UncheckedDisks)
	require.Empty(t, result.Warnings)
	require.ElementsMatch(t, []diskConsistencyBaseDisk{
		{DiskID: "good-base", ExistsIn: "nbs", OverlayDiskIDs: []string{}},
		{DiskID: "disk", ExistsIn: "dm", DMStatus: "ready", OverlayDiskIDs: []string{"overlay"}},
	}, result.DesynchronizedBaseDisks)
	require.Equal(t, map[string]int{"disk": 2, "overlay": 1, "good-base": 2}, calls)
}

func TestDiskConsistencyInitialDescribeError(t *testing.T) {
	storage := newDiskConsistencyStorage(t, []pool_storage.BaseDiskState{
		{ID: "disk", ZoneID: "cell", Status: "ready"},
	}, nil)

	calls := make(map[string]int)
	client := diskConsistencyNBSStub{
		list: func(context.Context) ([]string, error) {
			return []string{"disk", "overlay", "good-base"}, nil
		},
		describe: func(ctx context.Context, id string) (nbs.DiskParams, error) {
			calls[id]++
			switch id {
			case "disk":
				return nbs.DiskParams{}, context.DeadlineExceeded
			case "overlay":
				return nbs.DiskParams{BaseDiskID: "disk"}, nil
			default:
				return nbs.DiskParams{IsSystem: true}, nil
			}
		},
	}

	result, err := checkDiskConsistency(context.Background(), client, storage, "cell", 1)
	require.Error(t, err)
	require.False(t, result.Interrupted)
	require.Equal(t, []diskConsistencyBaseDisk{{
		DiskID: "good-base", ExistsIn: "nbs", OverlayDiskIDs: []string{},
	}}, result.DesynchronizedBaseDisks)
	require.Len(t, result.UncheckedDisks, 1)
	require.Equal(t, "disk", result.UncheckedDisks[0].DiskID)
	require.Contains(t, result.UncheckedDisks[0].Error, "initial describe")
	require.Contains(t, result.UncheckedDisks[0].Error, "deadline exceeded")
	require.Len(t, result.Warnings, 1)
	require.Contains(t, result.Warnings[0], "Overlay references may be incomplete")
	require.Equal(t, map[string]int{"disk": 1, "overlay": 1, "good-base": 2}, calls)
}

func TestDiskConsistencyInputErrors(t *testing.T) {
	listErrors := []error{errors.New("list failed"), diskConsistencyNotFound()}

	for _, listErr := range listErrors {
		t.Run("list/"+listErr.Error(), func(t *testing.T) {
			client := diskConsistencyNBSStub{
				list: func(context.Context) ([]string, error) { return nil, listErr },
			}

			result, err := checkDiskConsistency(context.Background(), client, pool_mocks.NewStorageMock(), "cell", 1)
			require.ErrorIs(t, err, listErr)
			require.Nil(t, result)
		})
	}

	t.Run("partial DM read", func(t *testing.T) {
		readErr := errors.New("stream failed after a row")
		storage := newDiskConsistencyStorage(t, []pool_storage.BaseDiskState{
			{ID: "disk", ZoneID: "cell", Status: "ready"},
		}, readErr)

		client := diskConsistencyNBSStub{
			list: func(context.Context) ([]string, error) { return []string{"disk"}, nil },
			describe: func(context.Context, string) (nbs.DiskParams, error) {
				return nbs.DiskParams{}, errors.New("describe failed")
			},
		}

		result, err := checkDiskConsistency(context.Background(), client, storage, "cell", 1)
		require.ErrorIs(t, err, readErr)
		require.Nil(t, result)
	})

	t.Run("cancelled during initial describe", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		client := diskConsistencyNBSStub{
			list: func(context.Context) ([]string, error) { return []string{"disk", "other"}, nil },
			describe: func(ctx context.Context, id string) (nbs.DiskParams, error) {
				cancel()
				return nbs.DiskParams{}, ctx.Err()
			},
		}

		result, err := checkDiskConsistency(ctx, client, pool_mocks.NewStorageMock(), "cell", 1)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, result)
	})

	t.Run("cancelled during DM read", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		storage := newDiskConsistencyStorage(t, nil, nil)
		storage.ExpectedCalls[0].Run(func(mock.Arguments) { cancel() })

		client := diskConsistencyNBSStub{
			list: func(context.Context) ([]string, error) { return nil, nil },
		}

		result, err := checkDiskConsistency(ctx, client, storage, "cell", 1)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, result)
	})
}

func TestDiskConsistencyParallelism(t *testing.T) {
	// Exceeds both parallelism values and leaves a partial final batch for N=3.
	const diskCount = 7

	ids := make([]string, diskCount)
	disks := make([]pool_storage.BaseDiskState, diskCount)
	for i := range ids {
		ids[i] = fmt.Sprintf("disk-%d", i)
		disks[i] = pool_storage.BaseDiskState{ID: ids[i], ZoneID: "cell", Status: "ready"}
	}

	parallelismValues := []int{1, 3}
	testCases := []struct {
		name                        string
		nbsIDs                      []string
		params                      nbs.DiskParams
		err                         error
		expectedDesynchronizedCount int
	}{
		{name: "initial", nbsIDs: ids, params: nbs.DiskParams{IsSystem: true}},
		{name: "confirmation", err: diskConsistencyNotFound(), expectedDesynchronizedCount: diskCount},
	}

	for _, tc := range testCases {
		for _, parallelism := range parallelismValues {
			t.Run(fmt.Sprintf("%s/%d", tc.name, parallelism), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				started := make(chan struct{}, diskCount)
				release := make(chan struct{})
				var mu sync.Mutex
				var active, maxActive int
				var describedIDs []string
				var refreshedIDs []string

				storage := newDiskConsistencyStorage(t, disks, nil)
				storage.ExpectedCalls[0].Run(func(mock.Arguments) {
					mu.Lock()
					defer mu.Unlock()

					if active != 0 || len(describedIDs) != len(tc.nbsIDs) {
						t.Errorf("DM read before initial descriptions completed: described=%d expected=%d active=%d",
							len(describedIDs), len(tc.nbsIDs), active)
					}
				})
				if tc.name == "confirmation" {
					storage.On("GetBaseDiskStates", mock.Anything, mock.Anything).
						Return(disks, nil).Once().Run(func(args mock.Arguments) {
						refreshedIDs = args.Get(1).([]string)
					})
				}

				client := diskConsistencyNBSStub{
					list: func(context.Context) ([]string, error) { return tc.nbsIDs, nil },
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

						select {
						case started <- struct{}{}:
						case <-ctx.Done():
							return nbs.DiskParams{}, ctx.Err()
						}

						select {
						case <-release:
							return tc.params, tc.err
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
					result, err = checkDiskConsistency(ctx, client, storage, "cell", parallelism)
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
				require.Len(t, result.DesynchronizedBaseDisks, tc.expectedDesynchronizedCount)
				require.Equal(t, parallelism, maxActive)
				require.Zero(t, active)
				require.ElementsMatch(t, ids, describedIDs)
				if tc.name == "confirmation" {
					require.ElementsMatch(t, ids, refreshedIDs)
				}
			})
		}
	}
}

func TestDiskConsistencyDescribeAndDMReadOrder(t *testing.T) {
	var mu sync.Mutex
	var events []string
	record := func(event string) {
		mu.Lock()
		defer mu.Unlock()
		events = append(events, event)
	}

	disks := []pool_storage.BaseDiskState{{ID: "missing", Status: "ready"}}
	storage := newDiskConsistencyStorage(t, disks, nil)
	storage.ExpectedCalls[0].Run(func(mock.Arguments) { record("DM") })
	storage.On("GetBaseDiskStates", mock.Anything, []string{"missing"}).
		Return(disks, nil).Once().Run(func(mock.Arguments) { record("DM confirmation") })

	client := diskConsistencyNBSStub{
		list: func(context.Context) ([]string, error) {
			record("NBS list")
			return []string{"a", "b"}, nil
		},
		describe: func(ctx context.Context, id string) (nbs.DiskParams, error) {
			record("describe " + id)
			if id == "missing" {
				return nbs.DiskParams{}, diskConsistencyNotFound()
			}

			return nbs.DiskParams{IsSystem: true}, nil
		},
	}

	result, err := checkDiskConsistency(context.Background(), client, storage, "cell", 1)
	require.NoError(t, err)
	require.Len(t, result.DesynchronizedBaseDisks, 3)
	require.Len(t, events, 8)
	require.Equal(t, "NBS list", events[0])
	require.Equal(t, "DM", events[3])
	require.ElementsMatch(t, []string{"describe a", "describe b"}, events[1:3])
	require.ElementsMatch(t, []string{"describe a", "describe b", "describe missing"}, events[4:7])
	require.Equal(t, "DM confirmation", events[7])
}

func TestDiskConsistencyCancellationDuringConfirmation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	storage := newDiskConsistencyStorage(t, []pool_storage.BaseDiskState{
		{ID: "a", ZoneID: "cell", Status: "ready"},
		{ID: "b", ZoneID: "cell", Status: "ready"},
		{ID: "c", ZoneID: "cell", Status: "ready"},
	}, nil)

	var calls atomic.Int32
	secondStarted := make(chan struct{})
	client := diskConsistencyNBSStub{
		list: func(context.Context) ([]string, error) { return nil, nil },
		describe: func(ctx context.Context, id string) (nbs.DiskParams, error) {
			switch calls.Add(1) {
			case 1:
				select {
				case <-secondStarted:
					cancel()
					return nbs.DiskParams{}, diskConsistencyNotFound()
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
		result, err = checkDiskConsistency(ctx, client, storage, "cell", 2)
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("consistency check did not finish after cancellation")
	}

	require.ErrorIs(t, err, context.Canceled)
	require.True(t, result.Interrupted)
	require.EqualValues(t, 2, calls.Load())
	require.Empty(t, result.DesynchronizedBaseDisks)
	storage.AssertNotCalled(t, "GetBaseDiskStates", mock.Anything, mock.Anything)
	require.NotEmpty(t, result.Warnings)
}

func TestDiskConsistencyConfirmationErrorsDoNotCancel(t *testing.T) {
	storage := newDiskConsistencyStorage(t, []pool_storage.BaseDiskState{
		{ID: "bad", ZoneID: "cell", Status: "ready"},
		{ID: "good", ZoneID: "cell", Status: "ready"},
	}, nil)
	storage.On("GetBaseDiskStates", mock.Anything, []string{"good"}).
		Return([]pool_storage.BaseDiskState{{ID: "good", Status: "ready"}}, nil).Once()

	client := diskConsistencyNBSStub{
		list: func(context.Context) ([]string, error) { return nil, nil },
		describe: func(ctx context.Context, id string) (nbs.DiskParams, error) {
			if id == "bad" {
				return nbs.DiskParams{}, context.DeadlineExceeded
			}

			return nbs.DiskParams{}, diskConsistencyNotFound()
		},
	}

	result, err := checkDiskConsistency(context.Background(), client, storage, "cell", 2)
	require.Error(t, err)
	require.False(t, result.Interrupted)
	require.Equal(t, []diskConsistencyBaseDisk{{
		DiskID: "good", ExistsIn: "dm", DMStatus: "ready", OverlayDiskIDs: []string{},
	}}, result.DesynchronizedBaseDisks)
	require.Len(t, result.UncheckedDisks, 1)
	require.Equal(t, "bad", result.UncheckedDisks[0].DiskID)
	require.Empty(t, result.Warnings)
}

func TestDiskConsistencyDMReadErrorsDoNotCancel(t *testing.T) {
	ids := make([]string, diskConsistencyDMReadBatchSize+1)
	for i := range ids {
		ids[i] = fmt.Sprintf("disk-%d", i)
	}

	readErr := errors.New("DM read failed after a row")
	storage := pool_mocks.NewStorageMock()
	storage.On("GetBaseDiskStates", mock.Anything, ids[:diskConsistencyDMReadBatchSize]).
		Return([]pool_storage.BaseDiskState{{ID: ids[0], Status: "ready"}}, readErr).Once()
	lastID := ids[len(ids)-1]
	storage.On("GetBaseDiskStates", mock.Anything, ids[diskConsistencyDMReadBatchSize:]).
		Return([]pool_storage.BaseDiskState{{ID: lastID, Status: "ready"}}, nil).Once()
	t.Cleanup(func() { storage.AssertExpectations(t) })

	result := newDiskConsistencyTestReport()
	err := confirmDMBaseDiskDesynchronization(context.Background(), storage, ids, nil, result)
	require.NoError(t, err)

	var uncheckedIDs []string
	for _, disk := range result.UncheckedDisks {
		uncheckedIDs = append(uncheckedIDs, disk.DiskID)
		require.Contains(t, disk.Error, "confirming DM state")
		require.Contains(t, disk.Error, readErr.Error())
	}

	require.ElementsMatch(t, ids[:diskConsistencyDMReadBatchSize], uncheckedIDs)
	require.Equal(t, []diskConsistencyBaseDisk{{
		DiskID: lastID, ExistsIn: "dm", DMStatus: "ready", OverlayDiskIDs: []string{},
	}}, result.DesynchronizedBaseDisks)
}

func TestDiskConsistencyCancellationDuringDMConfirmation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	disks := []pool_storage.BaseDiskState{{ID: "missing", Status: "ready"}}
	storage := newDiskConsistencyStorage(t, disks, nil)
	storage.On("GetBaseDiskStates", mock.Anything, []string{"missing"}).
		Return(disks, context.Canceled).Once().Run(func(mock.Arguments) { cancel() })

	client := diskConsistencyNBSStub{
		list: func(context.Context) ([]string, error) { return []string{"present"}, nil },
		describe: func(ctx context.Context, id string) (nbs.DiskParams, error) {
			if id == "missing" {
				return nbs.DiskParams{}, diskConsistencyNotFound()
			}

			return nbs.DiskParams{IsSystem: true}, nil
		},
	}

	result, err := checkDiskConsistency(ctx, client, storage, "cell", 2)
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, result.Interrupted)
	require.Equal(t, []diskConsistencyBaseDisk{{
		DiskID: "present", ExistsIn: "nbs", OverlayDiskIDs: []string{},
	}}, result.DesynchronizedBaseDisks)
	require.Len(t, result.UncheckedDisks, 1)
	require.Equal(t, "missing", result.UncheckedDisks[0].DiskID)
	require.NotEmpty(t, result.Warnings)
}
