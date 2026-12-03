#include "mediakind.h"

#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <util/string/builder.h>

namespace NCloud::NFileStore {

////////////////////////////////////////////////////////////////////////////////

TResultOrError<NCloud::NProto::EStorageMediaKind> ParseFileStoreMediaKind(
    TStringBuf s)
{
    if (s == "ssd") {
        return NCloud::NProto::STORAGE_MEDIA_SSD;
    }

    if (s == "hdd" || s == "hybrid" || s == "default") {
        return NCloud::NProto::STORAGE_MEDIA_HDD;
    }

    return MakeError(
        E_ARGUMENT,
        TStringBuilder()
            << "invalid storage media kind: " << s
            << ", should be one of 'ssd', 'hdd', 'hybrid', 'default'");
}

////////////////////////////////////////////////////////////////////////////////

TString FastShardStorageKindToString(
    NCloud::NProto::NFastShard::EFastShardStorageKind kind)
{
    switch (kind) {
        case NCloud::NProto::NFastShard::FAST_SHARD_STORAGE_NONREPL:
            return "nonrepl";
        case NCloud::NProto::NFastShard::FAST_SHARD_STORAGE_QUORUM_MIRROR:
            return "quorum_mirror";
        default:
            return "unknown";
    }
}

TResultOrError<NCloud::NProto::NFastShard::EFastShardStorageKind>
ParseFastShardStorageKind(TStringBuf s)
{
    if (s == "nonrepl") {
        return NCloud::NProto::NFastShard::FAST_SHARD_STORAGE_NONREPL;
    }

    if (s == "quorum_mirror") {
        return NCloud::NProto::NFastShard::FAST_SHARD_STORAGE_QUORUM_MIRROR;
    }

    return MakeError(
        E_ARGUMENT,
        TStringBuilder()
            << "invalid fast shard storage kind: " << s
            << ", should be one of 'nonrepl', 'quorum_mirror'");
}

}   // namespace NCloud::NFileStore
