package cells

import (
	"cmp"
	"context"
	"slices"
	"sync"

	"golang.org/x/exp/maps"
	"golang.org/x/sync/errgroup"

	cells_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/common"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/util"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

type cellSelector struct {
	config     *cells_config.CellsConfig
	storage    storage.Storage
	nbsFactory nbs.Factory
	nfsFactory nfs.Factory
}

func NewCellSelector(
	config *cells_config.CellsConfig,
	storage storage.Storage,
	nbsFactory nbs.Factory,
	nfsFactory nfs.Factory,
) CellSelector {

	return &cellSelector{
		config:     config,
		storage:    storage,
		nbsFactory: nbsFactory,
		nfsFactory: nfsFactory,
	}
}

////////////////////////////////////////////////////////////////////////////////

// If config is nil, returns copy of disk with original zone ID.
func (s *cellSelector) ReplaceZoneIdWithCellIdInDiskMeta(
	ctx context.Context,
	storage resources.Storage,
	disk *types.Disk,
) (*types.Disk, error) {

	if s.config == nil {
		return &types.Disk{
			DiskId: disk.DiskId,
			ZoneId: disk.ZoneId,
		}, nil
	}

	diskMeta, err := storage.GetDiskMeta(ctx, disk.DiskId)
	if err != nil {
		return nil, err
	}
	if diskMeta == nil {
		return nil, errors.NewNonCancellableErrorf(
			"no such disk: %v",
			disk.DiskId,
		)
	}

	// A correct zone ID must be provided; using a cell ID will cause a failure.
	if !s.ZoneContainsCell(disk.ZoneId, diskMeta.ZoneID) {
		return nil, errors.NewNonCancellableErrorf(
			"disk %s is not in zone %s",
			disk.DiskId,
			disk.ZoneId,
		)
	}

	return &types.Disk{
		DiskId: disk.DiskId,
		ZoneId: diskMeta.ZoneID,
	}, nil
}

func (s *cellSelector) SelectCellForDisk(
	ctx context.Context,
	zoneID string,
	folderID string,
	kind types.DiskKind,
	requireExactCellIDMatch bool,
) (nbs.Client, error) {

	cellID, err := s.selectCellForDisk(
		ctx,
		zoneID,
		folderID,
		kind,
		requireExactCellIDMatch,
	)
	if err != nil {
		return nil, err
	}

	return s.nbsFactory.GetClient(ctx, cellID)
}

func (s *cellSelector) SelectCellForPlacementGroup(
	ctx context.Context,
	zoneID string,
) (nbs.Client, error) {

	cellID, err := s.selectCellForPlacementGroup(ctx, zoneID)
	if err != nil {
		return nil, err
	}

	return s.nbsFactory.GetClient(ctx, cellID)
}

func (s *cellSelector) SelectCellForLocalDisk(
	ctx context.Context,
	zoneID string,
	agentIDs []string,
) (nbs.Client, error) {

	if s.config == nil {
		return s.nbsFactory.GetClient(ctx, zoneID)
	}

	cells := s.getCells(zoneID)
	if len(cells) == 0 {
		if s.isCell(zoneID) {
			return s.nbsFactory.GetClient(ctx, zoneID)
		}

		return nil, errors.NewNonCancellableErrorf(
			"incorrect zone ID provided: %q",
			zoneID,
		)
	}

	if len(agentIDs) != 1 {
		return nil, errors.NewNonCancellableErrorf(
			"cell for local disk may be selected, only when one agentID provided, not %v",
			len(agentIDs),
		)
	}

	errGroup := errgroup.Group{}

	selectedClient := make(chan nbs.Client, 1)

	var sendClientOnce sync.Once

	for _, cellID := range cells {
		errGroup.Go(func(cellID string) func() error {
			return func() error {
				client, err := s.nbsFactory.GetClient(ctx, cellID)
				if err != nil {
					return err
				}

				availableStorageInfos, err := client.QueryAvailableStorage(
					ctx,
					agentIDs,
				)
				if err != nil {
					return err
				}

				if !s.isAgentAvailable(availableStorageInfos) {
					return nil
				}

				// Found a valid cell - send its client once.
				sendClientOnce.Do(func() {
					selectedClient <- client
				})

				return nil
			}
		}(cellID))
	}

	err := errGroup.Wait()

	select {
	case client := <-selectedClient:
		return client, nil
	default:
		if err != nil {
			return nil, err
		}

		return nil, errors.NewNonRetriableErrorf(
			"no cells with such agents in zone %v available: %v",
			zoneID,
			agentIDs,
		)
	}
}

func (s *cellSelector) SelectCellForFilesystem(
	ctx context.Context,
	zoneID string,
	folderID string,
) (nfs.Client, error) {

	cellID, err := s.selectCellForFilesystem(zoneID, folderID)
	if err != nil {
		return nil, err
	}

	return s.nfsFactory.NewClient(ctx, cellID)
}

func (s *cellSelector) ZoneContainsCell(zoneID string, cellID string) bool {
	cells, ok := s.config.GetCells()[zoneID]
	if !ok {
		return false
	}

	return slices.Contains(cells.GetCells(), cellID) ||
		slices.Contains(maps.Values(cells.GetDiskKindToDedicatedCell()), cellID)
}

func (s *cellSelector) ResolveCells(zoneID string) ([]string, error) {
	if s.config == nil {
		return []string{zoneID}, nil
	}

	return s.resolveCells(zoneID)
}

func (s *cellSelector) CellsBelongToSameZone(
	sourceCellID string,
	targetCellID string,
) bool {

	if sourceCellID == "" || targetCellID == "" {
		return false
	}

	if sourceCellID == targetCellID {
		return true
	}

	// The main cell of a public zone can be addressed by the zone ID.
	for zoneID := range s.config.GetCells() {
		contains := func(cellID string) bool {
			return cellID == zoneID || s.ZoneContainsCell(zoneID, cellID)
		}

		if contains(sourceCellID) && contains(targetCellID) {
			return true
		}
	}

	return false
}

////////////////////////////////////////////////////////////////////////////////

func (s *cellSelector) getCells(zoneID string) []string {
	cells, ok := s.config.Cells[zoneID]
	if !ok {
		return []string{}
	}

	return cells.Cells
}

func (s *cellSelector) getDedicatedCellForDiskKind(
	zoneID string,
	kind types.DiskKind,
) (string, bool) {

	cells, ok := s.config.GetCells()[zoneID]
	if !ok {
		return "", false
	}

	kindStr := common.DiskKindToString(kind)
	cellID, ok := cells.GetDiskKindToDedicatedCell()[kindStr]
	return cellID, ok
}

func (s *cellSelector) getDedicatedDiskKindForCell(cellID string) (string, bool) {
	for _, cells := range s.config.GetCells() {
		for kind, dedicatedCellID := range cells.GetDiskKindToDedicatedCell() {
			if dedicatedCellID == cellID {
				return kind, true
			}
		}
	}

	return "", false
}

func (s *cellSelector) isFolderAllowed(folderID string) bool {
	if slices.Contains(s.config.GetFolderDenyList(), folderID) {
		return false
	}

	return len(s.config.GetFolderAllowList()) == 0 ||
		slices.Contains(s.config.GetFolderAllowList(), folderID)
}

func (s *cellSelector) isCell(cellID string) bool {
	for zoneID := range s.config.Cells {
		if s.ZoneContainsCell(zoneID, cellID) {
			return true
		}
	}

	return false
}

func (s *cellSelector) isAgentAvailable(
	availableStorageInfos []nbs.AvailableStorageInfo,
) bool {

	if len(availableStorageInfos) == 0 {
		return false
	}

	// If the only available storage info is empty, agent is
	// unavailable.
	if len(availableStorageInfos) == 1 &&
		availableStorageInfos[0].ChunkSize == 0 &&
		availableStorageInfos[0].ChunkCount == 0 {
		return false
	}

	return true
}

func (s *cellSelector) resolveCells(zoneID string) ([]string, error) {
	cells := s.getCells(zoneID)

	if len(cells) == 0 {
		if s.isCell(zoneID) {
			return []string{zoneID}, nil
		}

		return nil, errors.NewNonCancellableErrorf(
			"incorrect zone ID provided: %q",
			zoneID,
		)
	}

	return cells, nil
}

func (s *cellSelector) selectCellForDisk(
	ctx context.Context,
	zoneID string,
	folderID string,
	kind types.DiskKind,
	requireExactCellIDMatch bool,
) (string, error) {

	if s.config == nil {
		return zoneID, nil
	}

	cellID, ok := s.getDedicatedCellForDiskKind(zoneID, kind)
	if ok && !requireExactCellIDMatch {
		return cellID, nil
	}

	dedicatedKind, ok := s.getDedicatedDiskKindForCell(zoneID)
	if ok && dedicatedKind != common.DiskKindToString(kind) {
		return "", errors.NewNonCancellableErrorf(
			"cell %q is dedicated to %v disks",
			zoneID,
			dedicatedKind,
		)
	}

	if !s.isFolderAllowed(folderID) {
		return zoneID, nil
	}

	cells := s.getCells(zoneID)

	if len(cells) == 0 {
		if s.isCell(zoneID) {
			return zoneID, nil
		}

		return "", errors.NewNonCancellableErrorf(
			"incorrect zone ID provided: %q",
			zoneID,
		)
	} else if requireExactCellIDMatch {
		return zoneID, nil
	}

	switch s.config.GetCellSelectionPolicy() {
	case cells_config.CellSelectionPolicy_FIRST_IN_CONFIG:
		return cells[0], nil
	case cells_config.CellSelectionPolicy_MAX_FREE_BYTES:
		capacities, err := s.storage.GetRecentClusterCapacities(
			ctx,
			zoneID,
			kind,
		)
		if err != nil {
			return "", err
		}

		if len(capacities) == 0 {
			logging.Warn(
				ctx,
				"no capacities found for zone %v, "+
					"using first cell in config: %v",
				zoneID,
				cells[0],
			)

			return cells[0], nil
		}

		mostFree := slices.MaxFunc(
			capacities,
			func(a, b storage.ClusterCapacity) int {
				return cmp.Compare(a.FreeBytes, b.FreeBytes)
			})

		return mostFree.CellID, nil
	default:
		return "", errors.NewNonCancellableErrorf(
			"unknown cell selection policy: %v",
			s.config.GetCellSelectionPolicy().String(),
		)
	}
}

func (s *cellSelector) getRecentAggregatedClusterCapacities(
	ctx context.Context,
	zoneID string,
) ([]storage.ClusterCapacity, error) {

	diskKinds := util.GetAllDiskKinds()

	aggregated := make(map[string]*storage.ClusterCapacity)

	for _, kind := range diskKinds {
		capacities, err := s.storage.GetRecentClusterCapacities(
			ctx,
			zoneID,
			kind,
		)
		if err != nil {
			return nil, err
		}

		for _, c := range capacities {
			if agg, ok := aggregated[c.CellID]; ok {
				agg.TotalBytes += c.TotalBytes
				agg.FreeBytes += c.FreeBytes
			} else {
				aggregated[c.CellID] = &storage.ClusterCapacity{
					ZoneID:     c.ZoneID,
					CellID:     c.CellID,
					TotalBytes: c.TotalBytes,
					FreeBytes:  c.FreeBytes,
				}
			}
		}
	}

	result := make([]storage.ClusterCapacity, 0, len(aggregated))
	for _, c := range aggregated {
		result = append(result, *c)
	}

	return result, nil
}

func (s *cellSelector) selectCellForPlacementGroup(
	ctx context.Context,
	zoneID string,
) (string, error) {

	if s.config == nil {
		return zoneID, nil
	}

	dedicatedKind, ok := s.getDedicatedDiskKindForCell(zoneID)
	if ok {
		return "", errors.NewNonCancellableErrorf(
			"cell %q is dedicated to %v disks",
			zoneID,
			dedicatedKind,
		)
	}

	cells, err := s.ResolveCells(zoneID)
	if err != nil {
		return "", err
	}

	switch s.config.GetCellSelectionPolicy() {
	case cells_config.CellSelectionPolicy_FIRST_IN_CONFIG:
		return cells[0], nil
	case cells_config.CellSelectionPolicy_MAX_FREE_BYTES:
		capacities, err := s.getRecentAggregatedClusterCapacities(ctx, zoneID)
		if err != nil {
			return "", err
		}

		capacities = slices.DeleteFunc(capacities, func(c storage.ClusterCapacity) bool {
			return !slices.Contains(cells, c.CellID)
		})

		if len(capacities) == 0 {
			logging.Warn(
				ctx,
				"no capacities found for zone %v, "+
					"using first cell in config: %v",
				zoneID,
				cells[0],
			)

			return cells[0], nil
		}

		mostFree := slices.MaxFunc(
			capacities,
			func(a, b storage.ClusterCapacity) int {
				return cmp.Compare(a.FreeBytes, b.FreeBytes)
			})

		return mostFree.CellID, nil
	default:
		return "", errors.NewNonCancellableErrorf(
			"unknown cell selection policy: %v",
			s.config.GetCellSelectionPolicy().String(),
		)
	}
}

func (s *cellSelector) selectCellForFilesystem(
	zoneID string,
	folderID string,
) (string, error) {

	if s.config == nil {
		return zoneID, nil
	}

	if !s.isFolderAllowed(folderID) {
		return zoneID, nil
	}

	cells := s.getCells(zoneID)

	if len(cells) == 0 {
		if s.isCell(zoneID) {
			return zoneID, nil
		}

		return "", errors.NewNonCancellableErrorf(
			"incorrect zone ID provided: %q",
			zoneID,
		)
	}

	switch s.config.GetCellSelectionPolicy() {
	case cells_config.CellSelectionPolicy_FIRST_IN_CONFIG:
		return cells[0], nil
	default:
		return "", errors.NewNonCancellableErrorf(
			"unknown cell selection policy: %v",
			s.config.GetCellSelectionPolicy().String(),
		)
	}
}
