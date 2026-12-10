package resources

import (
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

func checkExportIdentity(resourceID string, taskID string) error {
	if len(resourceID) == 0 || len(taskID) == 0 {
		return errors.NewNonRetriableErrorf(
			"export identity must be specified",
		)
	}

	return nil
}

// Reports whether the export task has to write its hold of the resource.
// exportTaskID is the task that holds the resource now.
func needsExportHold(
	resourceID string,
	taskID string,
	found bool,
	ready bool,
	exportTaskID string,
) (bool, error) {

	if found && exportTaskID == taskID {
		// Should be idempotent, also after the deletion has marked the
		// resource: the export stops on its own when it sees the mark.
		return false, nil
	}

	if !found || !ready {
		reason := "not found"
		if found {
			reason = "not ready"
		}

		return false, errors.NewSilentNonRetriableError(
			&NotReadyForExportError{ResourceID: resourceID, Reason: reason},
		)
	}

	if len(exportTaskID) != 0 {
		// A resource has one export at a time.
		return false, errors.NewSilentNonRetriableError(
			&ExportInProgressError{
				ResourceID: resourceID,
				TaskID:     exportTaskID,
			},
		)
	}

	return true, nil
}
