package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

const deletionQueueTableName = "deletion_queue"

type deletionQueueYDB struct {
	db         *persistence.YDBClient
	tablesPath string
}

func NewDeletionQueue(
	config *server_config.DisabledZonesConfig,
	db *persistence.YDBClient,
) zones.DeletionQueue {

	return &deletionQueueYDB{
		db:         db,
		tablesPath: db.AbsolutePath(config.GetStorageFolder()),
	}
}

////////////////////////////////////////////////////////////////////////////////

func (q *deletionQueueYDB) Put(
	ctx context.Context,
	entry zones.DeletionEntry,
) error {

	payload, err := json.Marshal(entry.Payload)
	if err != nil {
		return errors.NewNonRetriableErrorf(
			"failed to marshal deletion payload of %v %v: %w",
			entry.Kind,
			entry.ID,
			err,
		)
	}

	if entry.CreatedAt.IsZero() {
		entry.CreatedAt = time.Now()
	}

	_, err = q.db.ExecuteRW(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $zone_id as Utf8;
		declare $kind as Utf8;
		declare $id as Utf8;
		declare $payload as String;
		declare $created_at as Timestamp;

		upsert into %v (zone_id, kind, id, payload, created_at)
		values ($zone_id, $kind, $id, $payload, $created_at)
	`, q.tablesPath, deletionQueueTableName),
		persistence.ValueParam("$zone_id", persistence.UTF8Value(entry.ZoneID)),
		persistence.ValueParam("$kind", persistence.UTF8Value(string(entry.Kind))),
		persistence.ValueParam("$id", persistence.UTF8Value(entry.ID)),
		persistence.ValueParam("$payload", persistence.StringValue(payload)),
		persistence.ValueParam("$created_at", persistence.TimestampValue(entry.CreatedAt)),
	)
	return err
}

func (q *deletionQueueYDB) List(
	ctx context.Context,
	excludedZones []string,
	limit uint64,
) ([]zones.DeletionEntry, error) {

	var zoneValues []persistence.Value
	for _, zoneID := range excludedZones {
		zoneValues = append(zoneValues, persistence.UTF8Value(zoneID))
	}
	excluded := persistence.ZeroValue(persistence.List(persistence.TypeUTF8))
	if len(zoneValues) != 0 {
		excluded = persistence.ListValue(zoneValues...)
	}

	var entries []zones.DeletionEntry
	err := q.db.Execute(
		ctx,
		func(ctx context.Context, session *persistence.Session) error {
			res, err := session.ExecuteRO(ctx, fmt.Sprintf(`
				--!syntax_v1
				pragma TablePathPrefix = "%v";
				pragma AnsiInForEmptyOrNullableItemsCollections;
				declare $excluded_zones as List<Utf8>;
				declare $limit as Uint64;

				select *
				from %v
				where zone_id not in $excluded_zones
				limit $limit
			`, q.tablesPath, deletionQueueTableName),
				persistence.ValueParam("$excluded_zones", excluded),
				persistence.ValueParam("$limit", persistence.Uint64Value(limit)),
			)
			if err != nil {
				return err
			}
			defer res.Close()

			entries, err = scanDeletionEntries(ctx, res)
			return err
		},
	)
	return entries, err
}

func (q *deletionQueueYDB) Remove(
	ctx context.Context,
	entry zones.DeletionEntry,
) error {

	_, err := q.db.ExecuteRW(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $zone_id as Utf8;
		declare $kind as Utf8;
		declare $id as Utf8;

		delete from %v
		where zone_id = $zone_id and kind = $kind and id = $id
	`, q.tablesPath, deletionQueueTableName),
		persistence.ValueParam("$zone_id", persistence.UTF8Value(entry.ZoneID)),
		persistence.ValueParam("$kind", persistence.UTF8Value(string(entry.Kind))),
		persistence.ValueParam("$id", persistence.UTF8Value(entry.ID)),
	)
	return err
}

////////////////////////////////////////////////////////////////////////////////

func scanDeletionEntries(
	ctx context.Context,
	res persistence.Result,
) ([]zones.DeletionEntry, error) {

	var entries []zones.DeletionEntry
	for res.NextResultSet(ctx) {
		for res.NextRow() {
			var entry zones.DeletionEntry
			var kind string
			var payload []byte

			err := res.ScanNamed(
				persistence.OptionalWithDefault("zone_id", &entry.ZoneID),
				persistence.OptionalWithDefault("kind", &kind),
				persistence.OptionalWithDefault("id", &entry.ID),
				persistence.OptionalWithDefault("payload", &payload),
				persistence.OptionalWithDefault("created_at", &entry.CreatedAt),
			)
			if err != nil {
				return nil, err
			}

			entry.Kind = zones.DeletionKind(kind)
			if len(payload) != 0 {
				err = json.Unmarshal(payload, &entry.Payload)
				if err != nil {
					return nil, errors.NewNonRetriableErrorf(
						"failed to unmarshal deletion payload of %v %v: %w",
						kind,
						entry.ID,
						err,
					)
				}
			}

			entries = append(entries, entry)
		}
	}

	return entries, res.Err()
}

////////////////////////////////////////////////////////////////////////////////

func deletionQueueTableDescription() persistence.CreateTableDescription {
	return persistence.NewCreateTableDescription(
		persistence.WithColumn("zone_id", persistence.Optional(persistence.TypeUTF8)),
		persistence.WithColumn("kind", persistence.Optional(persistence.TypeUTF8)),
		persistence.WithColumn("id", persistence.Optional(persistence.TypeUTF8)),
		persistence.WithColumn("payload", persistence.Optional(persistence.TypeString)),
		persistence.WithColumn("created_at", persistence.Optional(persistence.TypeTimestamp)),
		persistence.WithPrimaryKeyColumn("zone_id", "kind", "id"),
	)
}

func CreateYDBTables(
	ctx context.Context,
	config *server_config.DisabledZonesConfig,
	db *persistence.YDBClient,
	dropUnusedColumns bool,
) error {

	logging.Info(
		ctx,
		"Creating tables for zones in %v",
		db.AbsolutePath(config.GetStorageFolder()),
	)

	err := db.CreateOrAlterTable(
		ctx,
		config.GetStorageFolder(),
		deletionQueueTableName,
		deletionQueueTableDescription(),
		dropUnusedColumns,
	)
	if err != nil {
		return err
	}

	logging.Info(ctx, "Created %v table", deletionQueueTableName)
	return nil
}
