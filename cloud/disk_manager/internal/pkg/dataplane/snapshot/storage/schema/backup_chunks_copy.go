package schema

import (
	"context"

	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

func CreateBackupChunksCopyTables(
	ctx context.Context,
	folder string,
	db *persistence.YDBClient,
) error {

	tables := map[string]persistence.CreateTableDescription{
		"copy_inventory": persistence.NewCreateTableDescription(
			persistence.WithColumn(
				"id",
				persistence.Optional(persistence.TypeUint64),
			),
			persistence.WithColumn(
				"token",
				persistence.Optional(persistence.TypeUTF8),
			),
			persistence.WithColumn(
				"next_batch",
				persistence.Optional(persistence.TypeUint64),
			),
			persistence.WithColumn(
				"complete",
				persistence.Optional(persistence.TypeBool),
			),
			persistence.WithPrimaryKeyColumn("id"),
		),
		"copy_batches": persistence.NewCreateTableDescription(
			persistence.WithColumn(
				"id",
				persistence.Optional(persistence.TypeUint64),
			),
			persistence.WithColumn(
				"chunks",
				persistence.Optional(persistence.TypeUTF8),
			),
			persistence.WithPrimaryKeyColumn("id"),
		),
	}

	for name, description := range tables {
		if err := db.CreateOrAlterTable(
			ctx, folder, name, description, false,
		); err != nil {
			return err
		}
	}

	return nil
}
