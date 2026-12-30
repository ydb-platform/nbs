#include "fs.h"

#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/storage/core/libs/common/error.h>

#include <util/stream/output.h>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

struct TFileSystemShardStub: IFileSystemShard
{
    template <typename TResponse, typename TRequest>
    NThreading::TFuture<TResponse> NotImplemented(TRequest request)
    {
        Y_UNUSED(request);

        TResponse response;
        *response.MutableError() = MakeError(E_NOT_IMPLEMENTED);
        return NThreading::MakeFuture(std::move(response));
    }

#define FAST_SHARD_DEFINE_METHOD(name, ns, ...)                                \
    NThreading::TFuture<ns::T##name##Response> name(                           \
        ns::T##name##Request request) override                                 \
    {                                                                          \
        return NotImplemented<ns::T##name##Response>(std::move(request));      \
    }                                                                          \
    // FAST_SHARD_DEFINE_METHOD

    FAST_SHARD_PUBLIC_METHODS(FAST_SHARD_DEFINE_METHOD, NFileStore::NProto)

#undef FAST_SHARD_DEFINE_METHOD

    [[nodiscard]] NThreading::TFuture<NCloud::NProto::TError> Init() override
    {
        return NThreading::MakeFuture(NCloud::NProto::TError{});
    }

    [[nodiscard]] NThreading::TFuture<NCloud::NProto::TError>
    Format() override
    {
        return NThreading::MakeFuture(MakeError(E_NOT_IMPLEMENTED));
    }

    NThreading::TFuture<NCloud::NProto::TError> TearDown() override
    {
        return NThreading::MakeFuture(MakeError(E_NOT_IMPLEMENTED));
    }

    [[nodiscard]] NThreading::TFuture<NCloud::NProto::TError> CollectStats(
        TFileSystemShardStats* stats) const override
    {
        Y_UNUSED(stats);

        return NThreading::MakeFuture(MakeError(E_NOT_IMPLEMENTED));
    }

    [[nodiscard]] NThreading::TFuture<NCloud::NProto::TError>
    CollectBasicStats(TFileSystemShardStats* stats) const override
    {
        Y_UNUSED(stats);

        return NThreading::MakeFuture(MakeError(E_NOT_IMPLEMENTED));
    }

    void DumpLayoutHtml(IOutputStream& out) const override
    {
        Y_UNUSED(out);
    }

    void DumpLayoutJson(IOutputStream& out) const override
    {
        out << "{}";
    }

    [[nodiscard]] NCloud::NProto::TError ValidateConfigUpdate(
        const NCloud::NProto::NFastShard::TFastShardConfig&,
        const NCloud::NProto::NFastShard::TFastShardConfig&) const override
    {
        return {};
    }
};

////////////////////////////////////////////////////////////////////////////////

IFileSystemShardPtr CreateFileSystemShardStub()
{
    return std::make_shared<TFileSystemShardStub>();
}

////////////////////////////////////////////////////////////////////////////////

void FillFastShardStats(
    const TFileSystemShardStats& stats,
    NCloud::NProto::NFastShard::TFastShardStats* proto)
{
    proto->SetUsedNodeCount(stats.UsedNodeCount);
    proto->SetTotalNodeCount(stats.TotalNodeCount);
    proto->SetUsedNameCount(stats.UsedNameCount);
    proto->SetTotalNameCount(stats.TotalNameCount);
    proto->SetUsedHandleCount(stats.UsedHandleCount);
    proto->SetTotalHandleCount(stats.TotalHandleCount);
    proto->SetUsedPageCount(stats.UsedPageCount);
    proto->SetTotalPageCount(stats.TotalPageCount);
    proto->SetLastNodeId(stats.LastNodeId);
    proto->SetLastHandleId(stats.LastHandleId);
    proto->SetLastSessionKey(stats.LastSessionKey);
    proto->SetUsedSessionCount(stats.UsedSessionCount);
    proto->SetTotalSessionCount(stats.TotalSessionCount);
    proto->SetUsedLockCount(stats.UsedLockCount);
    proto->SetTotalLockCount(stats.TotalLockCount);
    proto->SetUsedDupCacheEntryCount(stats.UsedDupCacheEntryCount);
    proto->SetTotalDupCacheEntryCount(stats.TotalDupCacheEntryCount);
}

}   // namespace NCloud::NFastShard
