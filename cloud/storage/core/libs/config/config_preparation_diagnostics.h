/*******************************************************************************

Configuration preparation diagnostics.

Reports own schema paths, public element labels and ignore reasons without
recording configuration values or private collection keys.

*******************************************************************************/

#pragma once

#include <util/generic/hash.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

namespace NCloud::NConfig {

// Reason for an ignored value or rejected change at a schema path.
enum class EConfigIgnoreReason
{
    // Runtime updates are forbidden by the field or an ancestor's marker.
    RuntimeUpdateForbidden,

    // The oneof selection is fixed at startup, including an unset selection.
    OneofSwitchForbidden,

    // Values must come from static configuration under the current policy and
    // static base. Restarting with the same base does not allow dynamic values.
    StaticOnly,

    // The element has no supported content and is skipped.
    UnsupportedElement,
};

// Ignored element change from source preparation or a runtime section policy.
struct TIgnoredElement
{
    // Canonical schema path of the collection, including its [] suffix.
    TString CollectionPath;

    // Public element name or original input index.
    TString Element;

    // Policy reason for the unapplied change.
    EConfigIgnoreReason Reason;

    // Element removal was requested.
    bool Removed = false;

    bool operator==(const TIgnoredElement&) const = default;
};

// Ignored values and rejected changes from configuration preparation.
// The report owns its paths and reasons. Paths contain schema names only;
// parameter values and private collection keys are never recorded.
struct TConfigPreparationDiagnostics
{
    // Ignored values or rejected changes by schema path, one reason per path
    // without a count limit.
    //
    // Build lookup keys with TConfigSchemaPath during your own traversal:
    // 1. Call path.Enter(*field), then IgnoredPaths.find(path.GetPath()).
    // 2. Call path.Leave() after the field and its children; use Y_DEFER.
    // Include absent fields so rejected removals can also be found.
    //
    // Paths are relative to the root and use exact proto names:
    // - Parent.Field: a scalar value or a change in message presence.
    // - Parent.Items[]: the complete repeated/map field, without element paths.
    // - Parent.Choice: a oneof group; member paths use Parent.Member.Field.
    //
    // For a non-null field->real_containing_oneof(), enter the group from the
    // member's parent, look up its path, then leave before entering the member.
    // A rejected oneof switch (OneofSwitchForbidden) restores the whole group
    // from startup. Allow field updates when the selection is unchanged.
    //
    // Use a message's path + "." as a prefix to find its descendant paths.
    THashMap<TString, EConfigIgnoreReason> IgnoredPaths;

    // Ignored element changes. Duplicate records are allowed.
    TVector<TIgnoredElement> IgnoredElements;

    bool operator==(const TConfigPreparationDiagnostics&) const = default;

    // Append source diagnostics, preserving existing reasons for shared paths.
    void Append(const TConfigPreparationDiagnostics& source);
};

}   // namespace NCloud::NConfig
