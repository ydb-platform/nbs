#pragma once

#include "public.h"

#include <cloud/filestore/public/api/protos/fs.pb.h>

#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/protos/media.pb.h>

#include <util/generic/strbuf.h>
#include <util/generic/string.h>

namespace NCloud::NFileStore {

////////////////////////////////////////////////////////////////////////////////

TResultOrError<NCloud::NProto::EStorageMediaKind> ParseFileStoreMediaKind(
    TStringBuf s);

TString FastShardStorageKindToString(
    NCloud::NProto::NFastShard::EFastShardStorageKind kind);

TResultOrError<NCloud::NProto::NFastShard::EFastShardStorageKind>
ParseFastShardStorageKind(TStringBuf s);

}   // namespace NCloud::NFileStore
