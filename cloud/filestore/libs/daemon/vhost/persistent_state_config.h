#pragma once

#include <cloud/filestore/libs/endpoint_vhost/public.h>

#include <cloud/storage/core/libs/common/error.h>

#include <util/generic/string.h>

namespace NCloud::NFileStore::NDaemon {

////////////////////////////////////////////////////////////////////////////////

// Temporary helper for the transition from three per-component path fields
// to a single PersistentStateDirectoryPath.
// Compare the non-empty values across all four fields. Return their common
// value, return an empty string if all four are empty, and return an error
// on a conflict.
TResultOrError<TString> ResolvePersistentStateDirectoryPath(
    const NVhost::TVhostServiceConfig& config);

////////////////////////////////////////////////////////////////////////////////

}   // namespace NCloud::NFileStore::NDaemon
