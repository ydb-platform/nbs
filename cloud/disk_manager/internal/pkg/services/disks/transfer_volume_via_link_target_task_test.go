package disks

import (
	"testing"

	"github.com/stretchr/testify/require"
	nbs_client "github.com/ydb-platform/nbs/cloud/blockstore/public/sdk/go/client"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	core_protos "github.com/ydb-platform/nbs/cloud/storage/core/protos"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

func TestTransferReusesOnlyItsOwnTarget(t *testing.T) {
	for _, test := range []struct {
		name       string
		sameCell   bool
		physicalID string
		sourceTag  string
	}{
		{"forward", true, "leader", "leader"},
		{"reverse", true, "leader-copy", "leader-copy"},
		{"cross-cell", false, "leader-copy", "source-cell/leader-copy"},
	} {
		t.Run(test.name, func(t *testing.T) {
			e := newVolumeTransferTest(t, test.sameCell)
			link := e.link
			link.LeaderDiskID = test.physicalID
			if test.physicalID != "leader" {
				link.FollowerDiskID = "leader"
			}

			// Lose the reply after sending Create for exactly these two volumes.
			e.allowSaves()
			e.task.state.SrcDisk.DiskId = link.LeaderDiskID
			e.task.state.DstDisk.DiskId = link.FollowerDiskID
			retry := errors.NewRetriableErrorf("lost CreateVolume reply")
			e.expectCreateTarget(link).Return(retry).Once()
			err := e.task.ensureTarget(e.ctx, e.exec, e.task.volumeLink())
			require.ErrorIs(t, err, retry)
			require.False(t, e.task.state.TargetCreated)
			saved, err := e.task.Save()
			require.NoError(t, err)
			e.restartTask(saved)

			// The next worker can reuse only this task's tagged follower.
			volume := nbs.PhysicalVolume{
				MediaKind:   core_protos.EStorageMediaKind_STORAGE_MEDIA_SSD,
				BlockSize:   4096,
				BlocksCount: 10,
				Tags: map[string]string{
					"source-disk-id":      test.sourceTag,
					"volume-link-task-id": "task-id",
				},
			}

			e.expectTargetRead(link).Return(volume, nil).Once()

			err = e.task.ensureTarget(e.ctx, e.exec, e.task.volumeLink())
			require.NoError(t, err)
			e.pair.AssertNumberOfCalls(t, "CreateVolumeLinkTarget", 1)
			require.True(t, e.task.state.TargetCreated)
			e.assertExpectations()
		})
	}
}

func TestTransferRejectsConflictingTarget(t *testing.T) {
	for _, field := range []string{"owner", "source", "kind", "block-size", "blocks-count"} {
		t.Run(field, func(t *testing.T) {
			e := newVolumeTransferTest(t, false)
			volume := e.ownedTarget(e.link)
			switch field {
			case "owner":
				volume.Tags["volume-link-task-id"] = "another-task"
			case "source":
				volume.Tags["source-disk-id"] = "other-cell/leader"
			case "kind":
				volume.MediaKind = core_protos.EStorageMediaKind_STORAGE_MEDIA_HDD
			case "block-size":
				volume.BlockSize *= 2
			case "blocks-count":
				volume.BlocksCount++
			}

			// Verify the volume actually present after an idempotent Create.
			e.expectCreateTarget(e.link).Return(nil).Once()
			e.expectTargetRead(e.link).Return(volume, nil).Once()

			err := e.task.ensureTarget(e.ctx, e.exec, e.link)
			require.ErrorIs(t, err, errors.NewEmptyNonRetriableError())
			require.False(t, e.task.state.TargetCreated)
			e.assertExpectations()
		})
	}
}

func TestTransferCleanupLeavesUnownedTargets(t *testing.T) {
	for _, name := range []string{"absent", "another-task", "another-source"} {
		t.Run(name, func(t *testing.T) {
			e := newVolumeTransferTest(t, true)
			e.link.LeaderDiskID = "leader-copy"
			e.link.FollowerDiskID = "leader"
			e.task.state.SrcDisk.DiskId = "leader-copy"
			e.task.state.DstDisk.DiskId = "leader"
			e.task.state.FailurePending = true
			e.task.state.ErrorMessage = "original transfer failure"

			// Rollback must not delete L-copy when L is missing or foreign.
			volume := e.ownedTarget(e.link)
			var describeErr error
			switch name {
			case "absent":
				describeErr = &nbs_client.ClientError{Code: nbs_client.E_NOT_FOUND}
			case "another-task":
				volume.Tags["volume-link-task-id"] = "another-task"
			case "another-source":
				volume.Tags["source-disk-id"] = "another-source"
			}

			e.expectTargetRead(e.link).Return(volume, describeErr).Once()
			e.expectFailureRelease()

			err := e.task.Run(e.ctx, e.exec)
			require.ErrorContains(t, err, "original transfer failure")
			require.True(t, e.task.state.LockReleased)
			e.assertExpectations()
		})
	}
}

func TestTransferFinalizesOnlyOwnedTags(t *testing.T) {
	for _, sourceTag := range []bool{true, false} {
		e := newVolumeTransferTest(t, false)
		e.allowSaves()

		// During handover NBS may remove the source tag itself.
		volume := e.ownedTarget(e.link)
		volume.Tags["keep"] = "custom"
		remove := []string{"volume-link-task-id=task-id"}
		if sourceTag {
			remove = append(remove, "source-disk-id=source-cell/leader")
		} else {
			delete(volume.Tags, "source-disk-id")
		}

		e.expectTargetRead(e.link).Return(volume, nil).Once()
		e.target.On(
			"RemoveVolumeTags",
			e.ctx,
			e.link.FollowerDiskID,
			volume.ConfigVersion,
			remove,
		).Return(nil).Once()

		e.expectTargetRead(e.link).Return(nbs.PhysicalVolume{}, nil).Once()
		require.NoError(t, e.task.finalizeTarget(e.ctx, e.exec, e.link))

		// Replaying finalization after a lost reply must preserve other tags.
		volume.Tags = map[string]string{"keep": "custom"}
		e.expectTargetRead(e.link).Return(volume, nil).Once()
		require.NoError(t, e.task.finalizeTarget(e.ctx, e.exec, e.link))
		e.assertExpectations()
	}
}

func TestTransferRechecksOwnerAfterTagVersionConflict(t *testing.T) {
	e := newVolumeTransferTest(t, false)
	e.allowSaves()
	volume := e.ownedTarget(e.link)
	delete(volume.Tags, "source-disk-id")
	e.expectTargetRead(e.link).Return(volume, nil).Once()
	e.target.On(
		"RemoveVolumeTags",
		e.ctx,
		e.link.FollowerDiskID,
		volume.ConfigVersion,
		[]string{"volume-link-task-id=task-id"},
	).Return(errors.NewRetriableErrorf("config version changed")).Once()

	// A failed conditional update must make the task read the owner again.
	err := e.task.finalizeTarget(e.ctx, e.exec, e.link)
	require.True(t, errors.CanRetry(err))

	replacement := e.ownedTarget(e.link)
	replacement.ConfigVersion++
	replacement.Tags["volume-link-task-id"] = "another-task"
	e.expectTargetRead(e.link).Return(replacement, nil).Once()
	err = e.task.finalizeTarget(e.ctx, e.exec, e.link)
	require.ErrorContains(t, err, "ownership")
	e.target.AssertNumberOfCalls(t, "RemoveVolumeTags", 1)
	e.assertExpectations()
}

func TestTransferRejectsUntaggedTargetBeforeFinalization(t *testing.T) {
	e := newVolumeTransferTest(t, false)
	e.expectTargetRead(e.link).Return(nbs.PhysicalVolume{}, nil).Once()

	err := e.task.finalizeTarget(e.ctx, e.exec, e.link)
	require.ErrorContains(t, err, "ownership")
	require.False(t, e.task.state.TagRemovalStarted)
	e.assertExpectations()
}

func TestTransferRechecksTagsAfterNoopRemoval(t *testing.T) {
	e := newVolumeTransferTest(t, false)
	e.allowSaves()
	volume := e.ownedTarget(e.link)
	delete(volume.Tags, "source-disk-id")
	e.expectTargetRead(e.link).Return(volume, nil).Once()
	e.target.On(
		"RemoveVolumeTags",
		e.ctx,
		e.link.FollowerDiskID,
		volume.ConfigVersion,
		[]string{"volume-link-task-id=task-id"},
	).Return(nil).Once()

	// Another owner changed the tag before NBS processed the removal.
	replacement := e.ownedTarget(e.link)
	replacement.Tags["volume-link-task-id"] = "replacement"
	e.expectTargetRead(e.link).Return(replacement, nil).Once()
	err := e.task.finalizeTarget(e.ctx, e.exec, e.link)
	require.ErrorContains(t, err, "still has transfer tags")
	require.False(t, e.task.state.TargetFinalized)
	e.assertExpectations()
}
