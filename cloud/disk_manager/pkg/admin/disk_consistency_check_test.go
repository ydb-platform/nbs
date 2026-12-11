package admin

import (
	"context"
	"errors"
	"fmt"
	"sync"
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
	disks []pool_storage.BaseDiskForCheck,
	err error,
) *pool_mocks.StorageMock {

	t.Helper()
	storage := pool_mocks.NewStorageMock()
	storage.On("ListBaseDisksForCheck", mock.Anything, "cell").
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

func TestDiskConsistencyStates(t *testing.T) {
	for _, exists := range []bool{false, true} {
		for _, status := range []string{
			"", "scheduling", "creating", "ready", "deleting", "deleted", "creation_failed",
		} {
			t.Run(fmt.Sprintf("nbs=%v/dm=%s", exists, status), func(t *testing.T) {
				var disks []pool_storage.BaseDiskForCheck
				if status != "" {
					disks = append(disks, pool_storage.BaseDiskForCheck{
						ID: "arbitrary-id", ZoneID: "cell", Status: status,
					})
				}
				storage := newDiskConsistencyStorage(t, disks, nil)
				calls := 0
				client := diskConsistencyNBSStub{
					list: func(context.Context) ([]string, error) {
						if exists {
							return []string{"arbitrary-id"}, nil
						}
						return nil, nil
					},
					describe: func(context.Context, string) (nbs.DiskParams, error) {
						calls++
						if !exists {
							return nbs.DiskParams{}, diskConsistencyNotFound()
						}
						return nbs.DiskParams{IsSystem: true}, nil
					},
				}

				result, err := checkDiskConsistency(context.Background(), client, storage, "cell", 1)
				require.NoError(t, err)
				require.Equal(t, "cell", result.ZoneID)
				require.Empty(t, result.UncheckedDisks)
				require.Empty(t, result.Warnings)
				require.False(t, result.Interrupted)
				wantCalls := 0
				if exists {
					wantCalls++
				}
				direction := ""
				if exists && (status == "" || status == "deleted") {
					direction = "nbs"
				} else if !exists && status == "ready" {
					direction = "dm"
				}
				if direction == "" {
					require.Empty(t, result.DesynchronizedBaseDisks)
				} else {
					wantCalls++
					require.Equal(t, []diskConsistencyBaseDisk{{
						DiskID: "arbitrary-id", ExistsIn: direction, DMStatus: status,
						OverlayDiskIDs: []string{},
					}}, result.DesynchronizedBaseDisks)
				}
				require.Equal(t, wantCalls, calls)
			})
		}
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
	storage := newDiskConsistencyStorage(t, []pool_storage.BaseDiskForCheck{
		{ID: "missing", ZoneID: "cell", Status: "ready"},
		// Presence is checked against every described volume, regardless of type.
		{ID: "user-flat", ZoneID: "cell", Status: "ready"},
		{ID: "user-overlay", ZoneID: "cell", Status: "ready"},
		{ID: "proxy-overlay", ZoneID: "cell", Status: "ready"},
	}, nil)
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
	for _, direction := range []string{"nbs", "dm"} {
		for _, outcome := range []string{"exists", "not found", "error"} {
			t.Run(direction+"/"+outcome, func(t *testing.T) {
				status := "ready"
				if direction == "nbs" {
					status = "deleted"
				}
				storage := newDiskConsistencyStorage(t, []pool_storage.BaseDiskForCheck{
					{ID: "disk", ZoneID: "cell", Status: status},
				}, nil)
				calls := 0
				client := diskConsistencyNBSStub{
					list: func(context.Context) ([]string, error) {
						if direction == "nbs" {
							return []string{"disk"}, nil
						}
						return nil, nil
					},
					describe: func(context.Context, string) (nbs.DiskParams, error) {
						calls++
						if direction == "nbs" && calls == 1 {
							return nbs.DiskParams{IsSystem: true}, nil
						}
						switch outcome {
						case "exists":
							return nbs.DiskParams{IsSystem: true}, nil
						case "not found":
							return nbs.DiskParams{}, diskConsistencyNotFound()
						default:
							return nbs.DiskParams{}, errors.New("RPC unavailable")
						}
					},
				}
				result, err := checkDiskConsistency(context.Background(), client, storage, "cell", 1)
				if outcome == "error" {
					require.Error(t, err)
					require.Empty(t, result.DesynchronizedBaseDisks)
					require.Len(t, result.UncheckedDisks, 1)
					require.Equal(t, "disk", result.UncheckedDisks[0].DiskID)
					require.Contains(t, result.UncheckedDisks[0].Error, "confirming describe")
					require.Contains(t, result.UncheckedDisks[0].Error, "RPC unavailable")
				} else {
					require.NoError(t, err)
					require.Empty(t, result.UncheckedDisks)
					if direction == "nbs" && outcome == "exists" || direction == "dm" && outcome == "not found" {
						require.Len(t, result.DesynchronizedBaseDisks, 1)
						require.Equal(t, direction, result.DesynchronizedBaseDisks[0].ExistsIn)
					} else {
						require.Empty(t, result.DesynchronizedBaseDisks)
					}
				}
				require.Empty(t, result.Warnings)
				require.False(t, result.Interrupted)
				wantCalls := 1
				if direction == "nbs" {
					wantCalls++
				}
				require.Equal(t, wantCalls, calls)
			})
		}
	}
}

func TestDiskConsistencyInitialDescribeFailures(t *testing.T) {
	for _, notFound := range []bool{false, true} {
		t.Run(fmt.Sprintf("not-found=%v", notFound), func(t *testing.T) {
			storage := newDiskConsistencyStorage(t, []pool_storage.BaseDiskForCheck{
				{ID: "disk", ZoneID: "cell", Status: "ready"},
			}, nil)
			var mu sync.Mutex
			calls := make(map[string]int)
			client := diskConsistencyNBSStub{
				list: func(context.Context) ([]string, error) {
					return []string{"disk", "overlay", "good-base"}, nil
				},
				describe: func(ctx context.Context, id string) (nbs.DiskParams, error) {
					mu.Lock()
					calls[id]++
					mu.Unlock()
					switch id {
					case "disk":
						if notFound {
							return nbs.DiskParams{}, diskConsistencyNotFound()
						}
						return nbs.DiskParams{}, context.DeadlineExceeded
					case "overlay":
						return nbs.DiskParams{BaseDiskID: "disk"}, nil
					default:
						return nbs.DiskParams{IsSystem: true}, nil
					}
				},
			}
			result, err := checkDiskConsistency(context.Background(), client, storage, "cell", 2)
			require.False(t, result.Interrupted)
			require.Equal(t, 2, calls["good-base"])
			if notFound {
				require.NoError(t, err)
				require.Equal(t, 2, calls["disk"])
				require.Empty(t, result.UncheckedDisks)
				require.Empty(t, result.Warnings)
				require.ElementsMatch(t, []diskConsistencyBaseDisk{
					{DiskID: "good-base", ExistsIn: "nbs", OverlayDiskIDs: []string{}},
					{DiskID: "disk", ExistsIn: "dm", DMStatus: "ready", OverlayDiskIDs: []string{"overlay"}},
				}, result.DesynchronizedBaseDisks)
			} else {
				require.Error(t, err)
				require.Equal(t, 1, calls["disk"])
				require.Equal(t, []diskConsistencyBaseDisk{{
					DiskID: "good-base", ExistsIn: "nbs", OverlayDiskIDs: []string{},
				}}, result.DesynchronizedBaseDisks)
				require.Len(t, result.UncheckedDisks, 1)
				require.Equal(t, "disk", result.UncheckedDisks[0].DiskID)
				require.Contains(t, result.UncheckedDisks[0].Error, "initial describe")
				require.Contains(t, result.UncheckedDisks[0].Error, "deadline exceeded")
				require.Len(t, result.Warnings, 1)
				require.Contains(t, result.Warnings[0], "Overlay references may be incomplete")
			}
		})
	}
}

func TestDiskConsistencyInputErrors(t *testing.T) {
	for _, listErr := range []error{errors.New("list failed"), diskConsistencyNotFound()} {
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
		storage := newDiskConsistencyStorage(t, []pool_storage.BaseDiskForCheck{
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
	t.Run("cancelled before list", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		result, err := checkDiskConsistency(ctx, diskConsistencyNBSStub{}, pool_mocks.NewStorageMock(), "cell", 1)
		require.ErrorIs(t, err, context.Canceled)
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

func TestDiskConsistencyParallelismAndOrder(t *testing.T) {
	for _, parallelism := range []int{1, 3} {
		t.Run(fmt.Sprint(parallelism), func(t *testing.T) {
			const count = 7
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			var ids []string
			for i := 0; i < count; i++ {
				ids = append(ids, fmt.Sprintf("disk-%d", i))
			}
			started := [2]chan string{make(chan string, count), make(chan string, count)}
			release := [2]chan struct{}{make(chan struct{}), make(chan struct{})}
			var mu sync.Mutex
			calls := make(map[string]int)
			var active, maxActive int
			var completed [2]int
			dmRead := false
			storage := newDiskConsistencyStorage(t, nil, nil)
			storage.ExpectedCalls[0].Run(func(mock.Arguments) {
				mu.Lock()
				defer mu.Unlock()
				if completed[0] != count || active != 0 {
					t.Errorf("DM read before initial descriptions completed: completed=%d active=%d", completed[0], active)
				}
				dmRead = true
			})
			client := diskConsistencyNBSStub{
				list: func(context.Context) ([]string, error) { return ids, nil },
				describe: func(ctx context.Context, id string) (nbs.DiskParams, error) {
					mu.Lock()
					stage := calls[id]
					calls[id]++
					if stage > 1 || stage == 1 && !dmRead {
						t.Errorf("unexpected describe stage %d for %q, dmRead=%v", stage, id, dmRead)
						mu.Unlock()
						return nbs.DiskParams{}, errors.New("unexpected describe stage")
					}
					active++
					maxActive = max(maxActive, active)
					mu.Unlock()
					started[stage] <- id
					select {
					case <-release[stage]:
					case <-ctx.Done():
					}
					mu.Lock()
					active--
					completed[stage]++
					mu.Unlock()
					return nbs.DiskParams{IsSystem: true}, ctx.Err()
				},
			}
			var result *diskConsistencyCheckResult
			var err error
			done := make(chan struct{})
			go func() {
				defer close(done)
				result, err = checkDiskConsistency(ctx, client, storage, "cell", parallelism)
			}()
			t.Cleanup(func() { cancel(); <-done })
			for stage := range started {
				for i := 0; i < parallelism; i++ {
					select {
					case <-started[stage]:
					case <-ctx.Done():
						t.Fatal("describes did not reach requested parallelism")
					}
				}
				close(release[stage])
			}
			select {
			case <-done:
			case <-ctx.Done():
				t.Fatal("consistency check did not finish")
			}
			require.NoError(t, err)
			require.Len(t, result.DesynchronizedBaseDisks, count)
			require.Equal(t, parallelism, maxActive)
			require.Equal(t, [2]int{count, count}, completed)
			require.Zero(t, active)
			for _, id := range ids {
				require.Equal(t, 2, calls[id])
			}
		})
	}
}

func TestDiskConsistencyCancellationDuringConfirmation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	storage := newDiskConsistencyStorage(t, []pool_storage.BaseDiskForCheck{
		{ID: "a", ZoneID: "cell", Status: "ready"},
		{ID: "b", ZoneID: "cell", Status: "ready"},
		{ID: "c", ZoneID: "cell", Status: "ready"},
	}, nil)
	calls := 0
	confirmed := ""
	client := diskConsistencyNBSStub{
		list: func(context.Context) ([]string, error) { return nil, nil },
		describe: func(ctx context.Context, id string) (nbs.DiskParams, error) {
			calls++
			if calls == 1 {
				confirmed = id
				return nbs.DiskParams{}, diskConsistencyNotFound()
			}
			cancel()
			return nbs.DiskParams{}, ctx.Err()
		},
	}
	result, err := checkDiskConsistency(ctx, client, storage, "cell", 1)
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, result.Interrupted)
	require.Equal(t, 2, calls)
	require.Equal(t, []diskConsistencyBaseDisk{{
		DiskID: confirmed, ExistsIn: "dm", DMStatus: "ready", OverlayDiskIDs: []string{},
	}}, result.DesynchronizedBaseDisks)
	require.NotEmpty(t, result.Warnings)
}

func TestDiskConsistencyConfirmationErrorsDoNotCancel(t *testing.T) {
	storage := newDiskConsistencyStorage(t, nil, nil)
	var mu sync.Mutex
	calls := make(map[string]int)
	client := diskConsistencyNBSStub{
		list: func(context.Context) ([]string, error) { return []string{"bad", "good"}, nil },
		describe: func(ctx context.Context, id string) (nbs.DiskParams, error) {
			mu.Lock()
			calls[id]++
			count := calls[id]
			mu.Unlock()
			if id == "bad" && count == 2 {
				return nbs.DiskParams{}, context.DeadlineExceeded
			}
			return nbs.DiskParams{IsSystem: true}, nil
		},
	}
	result, err := checkDiskConsistency(context.Background(), client, storage, "cell", 2)
	require.Error(t, err)
	require.False(t, result.Interrupted)
	require.Equal(t, map[string]int{"bad": 2, "good": 2}, calls)
	require.Equal(t, []diskConsistencyBaseDisk{{
		DiskID: "good", ExistsIn: "nbs", OverlayDiskIDs: []string{},
	}}, result.DesynchronizedBaseDisks)
	require.Len(t, result.UncheckedDisks, 1)
	require.Equal(t, "bad", result.UncheckedDisks[0].DiskID)
	require.Empty(t, result.Warnings)
}

func TestDiskConsistencyEmptyAndInvalidParallelism(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		storage := newDiskConsistencyStorage(t, nil, nil)
		client := diskConsistencyNBSStub{
			list: func(context.Context) ([]string, error) { return nil, nil },
		}
		result, err := checkDiskConsistency(context.Background(), client, storage, "cell", 3)
		require.NoError(t, err)
		require.NotNil(t, result.DesynchronizedBaseDisks)
		require.Empty(t, result.DesynchronizedBaseDisks)
		require.NotNil(t, result.UncheckedDisks)
		require.Empty(t, result.UncheckedDisks)
		require.NotNil(t, result.Warnings)
		require.Empty(t, result.Warnings)
		require.False(t, result.Interrupted)
	})
	for _, parallelism := range []int{-1, 0} {
		t.Run(fmt.Sprint(parallelism), func(t *testing.T) {
			result, err := checkDiskConsistency(context.Background(), nil, nil, "cell", parallelism)
			require.Error(t, err)
			require.Nil(t, result)
		})
	}
}
