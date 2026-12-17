package disks

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gofrs/uuid"
	"github.com/golang/protobuf/proto"

	cells_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/common"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/protos"
	pool_storage "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

type restoreDisksTask struct {
	restoreConfig  *config.DisksRestoreConfig
	storage        resources.Storage
	poolStorage    pool_storage.Storage
	nbsFactory     nbs.Factory
	disabledZones  *common.DisabledZones
	basePrefix     string
	proxyPrefix    string
	batchSize      int
	concurrency    int
	requestTimeout time.Duration
	request        *protos.RestoreDisksRequest
	state          *protos.RestoreDisksTaskState
	failedIDs      map[string]struct{}
	unresolvedIDs  map[string]struct{}

	cellsConfig *cells_config.CellsConfig
}

// Inventory is rebuilt on each run; task state records progress cursors.
type recoveryInventory struct {
	diskIDs                   []string
	diskIDsExistingInDatabase map[string]bool
	undescribedDiskIDs        []string
	baseDiskIDs               map[string]bool
	descriptions              map[string]nbs.DiskParams
	systemDiskIDs             map[string]bool
}

type diskDescription struct {
	id     string
	params nbs.DiskParams
	err    error
}

func (t *restoreDisksTask) Save() ([]byte, error) {
	return proto.Marshal(t.state)
}

func (t *restoreDisksTask) Load(request, state []byte) error {
	t.request = &protos.RestoreDisksRequest{}

	t.state = &protos.RestoreDisksTaskState{}

	if err := proto.Unmarshal(request, t.request); err != nil {
		return err
	}

	if err := proto.Unmarshal(state, t.state); err != nil {
		return err
	}

	t.initReportedIDs()
	return nil
}

func (t *restoreDisksTask) initReportedIDs() {
	maxReportedIDs := int(t.restoreConfig.GetMaxReportedIDs())
	t.failedIDs = make(map[string]struct{}, len(t.state.FailedDiskIds))
	for _, id := range t.state.FailedDiskIds {
		t.failedIDs[id] = struct{}{}
	}

	t.unresolvedIDs = make(
		map[string]struct{},
		len(t.state.UnresolvedBaseDiskIds),
	)
	for _, baseDiskID := range t.state.UnresolvedBaseDiskIds {
		t.unresolvedIDs[baseDiskID] = struct{}{}
	}

	if len(t.state.FailedDiskIds) > maxReportedIDs {
		t.state.FailedDiskIds = t.state.FailedDiskIds[:maxReportedIDs]
		t.state.FailedDiskIdsTruncated = true
	}

	if len(t.state.UnresolvedBaseDiskIds) > maxReportedIDs {
		t.state.UnresolvedBaseDiskIds =
			t.state.UnresolvedBaseDiskIds[:maxReportedIDs]
		t.state.UnresolvedBaseDiskIdsTruncated = true
	}
}

func (t *restoreDisksTask) GetMetadata(context.Context) (proto.Message, error) {
	return t.GetResponse(), nil
}

func (t *restoreDisksTask) GetResponse() proto.Message {
	unresolvedTruncated := t.state.GetUnresolvedBaseDiskIdsTruncated()
	return &protos.RestoreDisksResponse{
		Restored:                       t.state.GetRestored(),
		FailedDiskIds:                  t.state.GetFailedDiskIds(),
		UnresolvedBaseDiskIds:          t.state.GetUnresolvedBaseDiskIds(),
		FailedDiskIdsTruncated:         t.state.GetFailedDiskIdsTruncated(),
		UnresolvedBaseDiskIdsTruncated: unresolvedTruncated,
	}
}

func (t *restoreDisksTask) Cancel(
	context.Context,
	tasks.ExecutionContext,
) error {

	// Retain restored disk metadata and slots on cancellation.
	return nil
}

func (t *restoreDisksTask) failed(ctx context.Context, id string, err error) {
	logging.Error(
		ctx,
		"RestoreDisks cell=%q disk=%q: %v",
		t.request.CellId,
		id,
		err,
	)
	if t.failedIDs == nil {
		t.initReportedIDs()
	}

	ids, truncated := t.appendReportedID(t.state.FailedDiskIds, t.failedIDs, id)
	t.state.FailedDiskIds = ids
	t.state.FailedDiskIdsTruncated =
		t.state.FailedDiskIdsTruncated || truncated
}

func (t *restoreDisksTask) unresolved(
	ctx context.Context,
	baseDiskID, reason string,
) {

	logging.Warn(
		ctx,
		"RestoreDisks preserving base cell=%q disk=%q: %v",
		t.request.CellId,
		baseDiskID,
		reason,
	)
	if t.unresolvedIDs == nil {
		t.initReportedIDs()
	}

	ids, truncated := t.appendReportedID(
		t.state.UnresolvedBaseDiskIds,
		t.unresolvedIDs,
		baseDiskID,
	)
	t.state.UnresolvedBaseDiskIds = ids
	t.state.UnresolvedBaseDiskIdsTruncated =
		t.state.UnresolvedBaseDiskIdsTruncated || truncated
}

// Each worker describes one volume at a time. Results and diagnostic state are
// collected by the caller, so workers never mutate shared maps or task state.
func (t *restoreDisksTask) describeDisks(
	ctx context.Context,
	client nbs.Client,
) (*recoveryInventory, error) {

	ids, err := client.List(ctx)
	if err != nil {
		return nil, err
	}

	// TODO: Reconcile identical disk IDs across cells during migration.
	// An unfinished destination copy must not become the authoritative disk.
	existingIDs, err := t.storage.ListDiskIDs(ctx)
	if err != nil {
		return nil, err
	}

	existing := make(map[string]bool, len(existingIDs))
	for _, id := range existingIDs {
		existing[id] = true
	}

	sort.Strings(ids)
	diskIDs := ids

	descriptions := make(map[string]nbs.DiskParams, len(diskIDs))

	inventory := &recoveryInventory{
		diskIDs:                   diskIDs,
		diskIDsExistingInDatabase: existing,
		baseDiskIDs:               make(map[string]bool),
		descriptions:              descriptions,
		systemDiskIDs:             make(map[string]bool),
	}

	jobs := make(chan string)
	workerCount := t.concurrency
	if workerCount > len(diskIDs) {
		workerCount = len(diskIDs)
	}

	results := make(chan diskDescription, workerCount)
	var workers sync.WaitGroup
	for i := 0; i < workerCount; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for id := range jobs {
				params, err := client.Describe(ctx, id)
				select {
				case results <- diskDescription{
					id:     id,
					params: params,
					err:    err,
				}:
				case <-ctx.Done():
					return
				}
			}
		}()
	}

	go func() {
		defer close(jobs)
		for _, id := range diskIDs {
			select {
			case jobs <- id:
			case <-ctx.Done():
				return
			}
		}
	}()
	go func() {
		workers.Wait()
		close(results)
	}()
	for result := range results {
		if result.err != nil {
			inventory.undescribedDiskIDs = append(
				inventory.undescribedDiskIDs,
				result.id,
			)
			t.failed(ctx, result.id, result.err)
			continue
		}

		inventory.descriptions[result.id] = result.params
	}

	if err = ctx.Err(); err != nil {
		return nil, err
	}

	if len(inventory.undescribedDiskIDs) != 0 {
		sort.Strings(inventory.undescribedDiskIDs)
		undescribedDiskIDs := inventory.undescribedDiskIDs
		limit := int(t.restoreConfig.GetMaxReportedIDs())
		if len(undescribedDiskIDs) > limit {
			undescribedDiskIDs = undescribedDiskIDs[:limit]
		}

		omitted := len(inventory.undescribedDiskIDs) - len(undescribedDiskIDs)
		logging.Warn(
			ctx,
			"RestoreDisks cell=%q: failed to describe disks %q (omitted=%d); "+
				"base disks might have missing slots",
			t.request.CellId,
			undescribedDiskIDs,
			omitted,
		)
	}

	for _, id := range diskIDs {
		p := inventory.descriptions[id]
		isProxy :=
			(t.proxyPrefix != "" && strings.HasPrefix(id, t.proxyPrefix)) ||
				strings.HasPrefix(id, "proxy-") ||
				strings.HasPrefix(id, "proxy_")
		if isProxy {
			logging.Warn(
				ctx,
				"RestoreDisks cell=%q: found proxy overlay disk=%q base=%q",
				t.request.CellId,
				id,
				p.BaseDiskID,
			)
		}

		if t.isBaseDiskID(id) {
			inventory.baseDiskIDs[id] = true
		}

		if p.IsSystem || t.isBaseDiskID(id) || isProxy {
			inventory.systemDiskIDs[id] = true
		}
	}

	// Referenced IDs identify legacy bases even without a service marker.
	for id, p := range inventory.descriptions {
		if !inventory.systemDiskIDs[id] && p.BaseDiskID != "" {
			inventory.baseDiskIDs[p.BaseDiskID] = true
		}
	}

	for baseDiskID := range inventory.baseDiskIDs {
		inventory.systemDiskIDs[baseDiskID] = true
	}

	return inventory, nil
}

// New base disks have a prefix; legacy base disks can use a bare UUIDv4.
func (t *restoreDisksTask) isBaseDiskID(id string) bool {
	if isUUIDv4(id) {
		return true
	}

	for _, prefix := range []string{"base-", t.basePrefix} {
		if prefix != "" && strings.HasPrefix(id, prefix) &&
			isUUIDv4(strings.TrimPrefix(id, prefix)) {
			return true
		}
	}

	return false
}

func isUUIDv4(id string) bool {
	// FromString also accepts compact, braced and URN forms. Disk IDs use
	// the 36-character form with hyphens.
	if len(id) != 36 {
		return false
	}

	parsed, err := uuid.FromString(id)
	return err == nil && parsed.Version() == 4 &&
		parsed.Variant() == uuid.VariantRFC4122
}

func validDiskSize(p nbs.DiskParams) bool {
	return p.BlockSize != 0 &&
		p.BlocksCount <= math.MaxUint64/uint64(p.BlockSize)
}

func (t *restoreDisksTask) restorePools(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	client nbs.Client,
	inventory *recoveryInventory,
) error {

	slotsByBaseDiskID := make(map[string][]pool_storage.RestoredBaseDiskSlot)
	unsafeBaseDiskIDs := make(map[string]bool)
	for _, id := range inventory.diskIDs {
		p, ok := inventory.descriptions[id]
		if !ok || p.BaseDiskID == "" {
			continue
		}

		if inventory.systemDiskIDs[id] || !validDiskSize(p) {
			unsafeBaseDiskIDs[p.BaseDiskID] = true
			continue
		}

		base, ok := inventory.descriptions[p.BaseDiskID]
		if !ok || !validDiskSize(base) || p.BaseDiskCheckpointID == "" {
			unsafeBaseDiskIDs[p.BaseDiskID] = true
			continue
		}

		slotsByBaseDiskID[p.BaseDiskID] = append(
			slotsByBaseDiskID[p.BaseDiskID],
			pool_storage.RestoredBaseDiskSlot{
				BaseDiskID:   p.BaseDiskID,
				CheckpointID: p.BaseDiskCheckpointID,
				BaseDiskSize: base.BlocksCount * uint64(base.BlockSize),
				Slot: pool_storage.Slot{
					OverlayDisk: &types.Disk{
						DiskId: id,
						ZoneId: t.request.CellId,
					},
					OverlayDiskKind: p.Kind,
					OverlayDiskSize: p.BlocksCount * uint64(p.BlockSize),
				},
			},
		)
	}

	baseDiskIDs := make([]string, 0, len(inventory.baseDiskIDs))
	for baseDiskID := range inventory.baseDiskIDs {
		baseDiskIDs = append(baseDiskIDs, baseDiskID)
	}

	sort.Strings(baseDiskIDs)
	var batch []pool_storage.RestoredBaseDiskSlot
	var batchBaseDiskIDs []string
	var lastBaseDiskID string
	processed := 0
	flush := func() error {
		if len(batch) != 0 {
			writeCtx, cancel := context.WithTimeout(ctx, t.requestTimeout)
			err := t.poolStorage.RestoreBaseDiskSlots(writeCtx, batch)
			cancel()
			if ctx.Err() != nil {
				return ctx.Err()
			}

			if err != nil {
				for _, baseDiskID := range batchBaseDiskIDs {
					t.unresolved(ctx, baseDiskID, err.Error())
				}
			}
		}

		t.state.LastBaseDiskId = lastBaseDiskID
		if err := execCtx.SaveState(ctx); err != nil {
			return err
		}

		batch = nil
		batchBaseDiskIDs = nil
		processed = 0
		return nil
	}

	for _, baseDiskID := range baseDiskIDs {
		if baseDiskID <= t.state.LastBaseDiskId {
			continue
		}

		if err := ctx.Err(); err != nil {
			return err
		}

		lastBaseDiskID = baseDiskID
		processed++
		slots := slotsByBaseDiskID[baseDiskID]
		if len(slots) == 0 {
			if unsafeBaseDiskIDs[baseDiskID] {
				t.unresolved(ctx, baseDiskID, "unresolved dependents")
			} else {
				logging.Warn(
					ctx,
					"RestoreDisks preserving base cell=%q disk=%q: no slots",
					t.request.CellId,
					baseDiskID,
				)
			}
		} else {
			err := t.validateBaseDiskCheckpoints(ctx, client, baseDiskID, slots)
			if ctx.Err() != nil {
				return ctx.Err()
			}

			if err != nil {
				t.unresolved(ctx, baseDiskID, err.Error())
			} else {
				batch = append(batch, slots...)
				batchBaseDiskIDs = append(batchBaseDiskIDs, baseDiskID)
				if unsafeBaseDiskIDs[baseDiskID] {
					t.unresolved(ctx, baseDiskID, "unresolved dependents")
				}
			}
		}

		if processed == t.batchSize {
			if err := flush(); err != nil {
				return err
			}
		}
	}

	if processed != 0 {
		return flush()
	}

	return nil
}

func (t *restoreDisksTask) validateBaseDiskCheckpoints(
	ctx context.Context,
	client nbs.Client,
	baseDiskID string,
	slots []pool_storage.RestoredBaseDiskSlot,
) error {

	checkpoints, err := client.GetCheckpoints(ctx, baseDiskID)
	if err != nil {
		return err
	}

	checkpointIDs := make(map[string]bool, len(checkpoints))
	for _, checkpointID := range checkpoints {
		checkpointIDs[checkpointID] = true
	}

	// All slots must reference the same checkpoint ID, which is the image ID.
	for _, slot := range slots {
		if !checkpointIDs[slot.CheckpointID] ||
			slot.CheckpointID != slots[0].CheckpointID {
			return fmt.Errorf("missing checkpoint or conflicting image IDs")
		}
	}

	return nil
}

func (t *restoreDisksTask) prepareDisk(
	ctx context.Context,
	client nbs.Client,
	id string,
	p nbs.DiskParams,
) (resources.DiskMeta, error) {

	existing, err := t.storage.GetDiskMeta(ctx, id)
	if err != nil {
		return resources.DiskMeta{}, err
	}

	if existing != nil {
		if existing.ZoneID != t.request.CellId {
			return resources.DiskMeta{}, fmt.Errorf(
				"disk already belongs to cell %q",
				existing.ZoneID,
			)
		}

		// Replay must not delete checkpoints again or reset lifecycle state.
		return *existing, nil
	}

	if !validDiskSize(p) {
		return resources.DiskMeta{}, fmt.Errorf(
			"invalid disk size or block size",
		)
	}

	d := resources.DiskMeta{
		ID:                   id,
		ZoneID:               t.request.CellId,
		BlocksCount:          p.BlocksCount,
		BlockSize:            p.BlockSize,
		Kind:                 common.DiskKindToString(p.Kind),
		CloudID:              p.CloudID,
		FolderID:             p.FolderID,
		PlacementGroupID:     p.PlacementGroupID,
		BaseDiskID:           p.BaseDiskID,
		BaseDiskCheckpointID: p.BaseDiskCheckpointID,
	}

	if p.BaseDiskID != "" {
		if p.BaseDiskCheckpointID == "" {
			return d, fmt.Errorf("missing overlay base checkpoint")
		}

		// Pool base disks use the source image ID as their checkpoint ID.
		// The overlay stores that same ID in BaseDiskCheckpointId in NBS.
		d.SrcImageID = p.BaseDiskCheckpointID
	}

	if p.CreationTs > math.MaxInt64 {
		return d, fmt.Errorf("invalid NBS creation timestamp")
	}

	if p.CreationTs != 0 {
		d.CreatedAt = time.UnixMicro(int64(p.CreationTs))
	}

	checkpoints, err := client.GetCheckpoints(ctx, id)
	if err != nil {
		return d, err
	}

	for _, cp := range checkpoints {
		if err = client.DeleteCheckpoint(ctx, id, cp); err != nil {
			return d, err
		}
	}

	return d, nil
}

// Per-disk conflicts are reported by storage.
// Transaction errors affect the whole batch.
func (t *restoreDisksTask) insertDiskMetadataBatch(
	ctx context.Context,
	disks []resources.DiskMeta,
) error {

	if len(disks) == 0 {
		return nil
	}

	writeCtx, cancel := context.WithTimeout(ctx, t.requestTimeout)
	failed, err := t.storage.InsertMissingReadyDisks(writeCtx, disks)
	cancel()
	if ctx.Err() != nil {
		return ctx.Err()
	}

	if err != nil {
		for _, disk := range disks {
			t.failed(ctx, disk.ID, err)
		}

		return nil
	}

	for _, disk := range failed {
		t.failed(ctx, disk.DiskID, disk.Error)
	}

	t.state.Restored += uint64(len(disks) - len(failed))
	return nil
}

func (t *restoreDisksTask) restoreDisks(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	client nbs.Client,
	inventory *recoveryInventory,
) error {

	var batch []resources.DiskMeta
	var lastDiskID string
	processed := 0
	flush := func() error {
		if err := t.insertDiskMetadataBatch(ctx, batch); err != nil {
			return err
		}

		t.state.LastDiskId = lastDiskID
		if err := execCtx.SaveState(ctx); err != nil {
			return err
		}

		batch = nil
		processed = 0
		return nil
	}

	for _, id := range inventory.diskIDs {
		if id <= t.state.LastDiskId {
			continue
		}

		if err := ctx.Err(); err != nil {
			return err
		}

		lastDiskID = id
		processed++
		p, described := inventory.descriptions[id]
		if described && !inventory.systemDiskIDs[id] &&
			!inventory.diskIDsExistingInDatabase[id] {
			prepareCtx, cancel := context.WithTimeout(ctx, t.requestTimeout)
			d, err := t.prepareDisk(prepareCtx, client, id, p)
			cancel()
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}

				t.failed(ctx, id, err)
			} else {
				batch = append(batch, d)
			}
		}

		if processed == t.batchSize {
			if err := flush(); err != nil {
				return err
			}
		}
	}

	if processed != 0 {
		return flush()
	}

	return nil
}

func (t *restoreDisksTask) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	if t.batchSize <= 0 || t.concurrency <= 0 ||
		t.requestTimeout <= 0 || t.request.CellId == "" {
		return errors.NewNonRetriableErrorf(
			"invalid RestoreDisks configuration or cell",
		)
	}

	if t.disabledZones.IsDisabled(t.request.CellId) {
		return common.NewDisabledZoneError(
			"cell %q is disabled",
			t.request.CellId,
		)
	}

	for zone, cells := range t.cellsConfig.GetCells() {
		if t.disabledZones.IsDisabled(zone) &&
			common.Find(cells.GetCells(), t.request.CellId) {
			return common.NewDisabledZoneError(
				"cell %q belongs to disabled zone %q",
				t.request.CellId,
				zone,
			)
		}
	}

	t.initReportedIDs()
	client, err := t.nbsFactory.GetClient(ctx, t.request.CellId)
	if err != nil {
		return err
	}

	inventory, err := t.describeDisks(ctx, client)
	if err != nil {
		return err
	}

	if !t.state.PoolsRestored {
		if err = t.restorePools(ctx, execCtx, client, inventory); err != nil {
			return err
		}

		t.state.PoolsRestored = true
		if err = execCtx.SaveState(ctx); err != nil {
			return err
		}
	}

	if err = t.restoreDisks(ctx, execCtx, client, inventory); err != nil {
		return err
	}

	logging.Info(
		ctx,
		"RestoreDisks cell=%q restored=%v failed=%v unresolved_bases=%v",
		t.request.CellId,
		t.state.Restored,
		t.state.FailedDiskIds,
		t.state.UnresolvedBaseDiskIds,
	)
	return nil
}

func (t *restoreDisksTask) appendReportedID(
	ids []string,
	seen map[string]struct{},
	id string,
) ([]string, bool) {

	if _, ok := seen[id]; ok {
		return ids, false
	}

	seen[id] = struct{}{}

	if len(ids) >= int(t.restoreConfig.GetMaxReportedIDs()) {
		return ids, true
	}

	return append(ids, id), false
}
