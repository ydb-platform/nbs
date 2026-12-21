#include "test_fast_shard.h"

#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/storage/core/libs/common/error.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

using namespace NThreading;

TFuture<NProto::TCreateSessionInternalResponse>
TTestFastShard::CreateSessionInternal(
    NProto::TCreateSessionInternalRequest request)
{
    Y_UNUSED(request);
    return MakeFuture(NProto::TCreateSessionInternalResponse{});
}

TFuture<NProto::TResetSessionResponse> TTestFastShard::ResetSession(
    NProto::TResetSessionRequest request)
{
    Y_UNUSED(request);
    return MakeFuture(NProto::TResetSessionResponse{});
}

TFuture<NProto::TDestroySessionInternalResponse>
TTestFastShard::DestroySessionInternal(
    NProto::TDestroySessionInternalRequest request)
{
    Y_UNUSED(request);
    return MakeFuture(NProto::TDestroySessionInternalResponse{});
}

TFuture<NCloud::NProto::TError> TTestFastShard::Init()
{
    return InitResult.GetFuture();
}

TFuture<NCloud::NProto::TError> TTestFastShard::Format()
{
    return MakeFuture(MakeError(E_NOT_IMPLEMENTED));
}

NThreading::TFuture<NCloud::NProto::TError> TTestFastShard::TearDown()
{
    TornDown = true;
    return MakeFuture(MakeError(S_OK));
}

TFuture<NCloud::NProto::TError> TTestFastShard::CollectStats(
    NFastShard::TFileSystemShardStats* stats) const
{
    Y_UNUSED(stats);

    return MakeFuture(MakeError(E_NOT_IMPLEMENTED));
}

TFuture<NCloud::NProto::TError> TTestFastShard::CollectBasicStats(
    NFastShard::TFileSystemShardStats* stats) const
{
    ++CollectBasicStatsCallCount;
    *stats = BasicStats;
    return MakeFuture(BasicStatsError);
}

void TTestFastShard::DumpLayoutHtml(IOutputStream& out) const
{
    Y_UNUSED(out);
}

void TTestFastShard::DumpLayoutJson(IOutputStream& out) const
{
    Y_UNUSED(out);
}

NProto::TError TTestFastShard::ValidateConfigUpdate(
    const NCloud::NProto::NFastShard::TFastShardConfig&,
    const NCloud::NProto::NFastShard::TFastShardConfig&) const
{
    return ValidateConfigUpdateResult;
}

////////////////////////////////////////////////////////////////////////////////

auto TTestFastShards::CreateShard(
    const TString& fileSystemId,
    const TString& clientId,
    const NCloud::NProto::NFastShard::TFastShardConfig& config,
    ui32 shardNo,
    ui64 generation) -> TResultOrError<NFastShard::IFileSystemShardPtr>
{
    Y_UNUSED(fileSystemId, shardNo);

    if (HasError(CreateError)) {
        return CreateError;
    }

    Created.push_back(std::make_shared<TTestFastShard>());
    Created.back()->ClientId = clientId;
    Created.back()->Generation = generation;
    Created.back()->Config = config;
    return NFastShard::IFileSystemShardPtr(Created.back());
}

void TTestFastShards::Start()
{
}

void TTestFastShards::Stop()
{
}

}   // namespace NCloud::NFileStore::NStorage
