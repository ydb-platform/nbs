/*******************************************************************************

Read-only Blockstore configuration monitoring. The Static column shows
local values saved before CMS; Dynamic shows private_database_config.
ConfigsManager owns the renderer and updates its monitoring metadata.
Configuration inputs must remain valid during RenderHtml().

*******************************************************************************/

#pragma once

#include <cloud/blockstore/config/blockstore.pb.h>
#include <cloud/blockstore/libs/config/blockstore_config.h>

#include <cloud/storage/core/libs/config/config_preparation_diagnostics.h>

#include <util/datetime/base.h>
#include <util/generic/string.h>

namespace NCloud::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

// Accepted configuration origin and whether a runtime delivery changed its
// values.
enum class EConfigUpdateStatus
{
    Startup,
    StartupPartiallyApplied,
    Runtime,
    RuntimeUnchanged,
    RuntimePartiallyApplied,
};

// Monitoring metadata owned by the renderer and updated by ConfigsManager.
struct TBlockstoreConfigRendererData
{
    // Accepted private CMS source from node startup, before normalization or
    // merging; owned by the renderer and never replaced on deliveries.
    NProto::TBlockstoreConfig StartupDynamicConfig;

    // Manager startup time or receipt time of the last accepted runtime update.
    // Zero until ConfigsManager initializes the renderer during Bootstrap().
    TInstant LastUpdateTime;

    // Accepted delivery outcome: startup, runtime, unchanged or partially
    // applied.
    EConfigUpdateStatus UpdateStatus = EConfigUpdateStatus::Startup;

    // Section rejection reasons from startup or the last accepted delivery.
    // Empty after a fully accepted delivery.
    TString RejectedSectionsReason;

    // Rejection reason for the last delivery.
    // Empty after an accepted delivery (fully or partially).
    TString RejectedUpdateReason;

    // Presence of private_database_config, including an empty section.
    bool DynamicConfigPresent = false;

    // Ignored changes for the current configuration and accepted input.
    NConfig::TConfigPreparationDiagnostics CurrentConfigPreparationDiagnostics;

    // Startup source preparation and normalization diagnostics; unchanged after
    // initialization, including indices of skipped startup rules.
    NConfig::TConfigPreparationDiagnostics
        StartupDynamicConfigPreparationDiagnostics;
};

// HTML renderer for local config saved before CMS, private YAML, ICB overrides
// and current effective values. Default-construct it in ConfigsManager, update
// Data on config delivery, and borrow configuration inputs only during
// rendering.
class TBlockstoreConfigRenderer
{
public:
    // Monitoring metadata owned by this renderer; updated only by its actor.
    TBlockstoreConfigRendererData Data;

    // Render the configuration sources, ICB overrides, and effective values as
    // an HTML page with collapsible top-level sections.
    TString RenderHtml(
        const IBlockstoreConfig& config,
        const NProto::TBlockstoreConfig& staticConfig,
        const NProto::TBlockstoreConfig& dynamicConfig) const;
};

}   // namespace NCloud::NBlockStore
