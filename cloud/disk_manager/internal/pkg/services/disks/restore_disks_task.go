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
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

type restoreDisksTask struct {
	restoreConfig  *config.DisksRestoreConfig
	storage        resources.Storage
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

	cellsConfig *cells_config.CellsConfig
}

// Inventory is rebuilt on each run; task state records progress cursors.
type recoveryInventory struct {
	diskIDs       []string
	descriptions  map[string]nbs.DiskParams
	systemDiskIDs map[string]bool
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

	if len(t.state.FailedDiskIds) > maxReportedIDs {
		t.state.FailedDiskIds = t.state.FailedDiskIds[:maxReportedIDs]
		t.state.FailedDiskIdsTruncated = true
	}
}

func (t *restoreDisksTask) GetMetadata(context.Context) (proto.Message, error) {
	return t.GetResponse(), nil
}

func (t *restoreDisksTask) GetResponse() proto.Message {
	return &protos.RestoreDisksResponse{
		Restored:               t.state.GetRestored(),
		FailedDiskIds:          t.state.GetFailedDiskIds(),
		FailedDiskIdsTruncated: t.state.GetFailedDiskIdsTruncated(),
	}
}

func (t *restoreDisksTask) Cancel(
	context.Context,
	tasks.ExecutionContext,
) error {

	// Retain restored disk metadata on cancellation.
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
	diskIDs := ids[:0]
	for _, id := range ids {
		if !existing[id] {
			diskIDs = append(diskIDs, id)
		}
	}

	inventory := &recoveryInventory{
		diskIDs:       diskIDs,
		descriptions:  make(map[string]nbs.DiskParams, len(diskIDs)),
		systemDiskIDs: make(map[string]bool),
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
			t.failed(ctx, result.id, result.err)
			continue
		}

		inventory.descriptions[result.id] = result.params
	}

	if err = ctx.Err(); err != nil {
		return nil, err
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

		if p.IsSystem || t.isBaseDiskID(id) || isProxy {
			inventory.systemDiskIDs[id] = true
		}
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
		if described && !inventory.systemDiskIDs[id] {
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

	if err = t.restoreDisks(ctx, execCtx, client, inventory); err != nil {
		return err
	}

	logging.Info(
		ctx,
		"RestoreDisks cell=%q restored=%v failed=%v",
		t.request.CellId,
		t.state.Restored,
		t.state.FailedDiskIds,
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
