#pragma once

#include <cloud/fastshard/libs/filesystem/iface/fs.h>

#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/storage/core/libs/common/error.h>

#include <library/cpp/threading/future/future.h>

#include <util/generic/vector.h>

#include <memory>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

struct TNotImplementedFastShard: NFastShard::IFileSystemShard
{
#define FAST_SHARD_NOT_IMPLEMENTED(name, ns, ...)                              \
    NThreading::TFuture<ns::T##name##Response> name(                           \
        ns::T##name##Request request) override                                 \
    {                                                                          \
        return Serve<ns::T##name##Response>(std::move(request));               \
    }                                                                          \
    // FAST_SHARD_NOT_IMPLEMENTED

    FAST_SHARD_PUBLIC_METHODS(FAST_SHARD_NOT_IMPLEMENTED, NProto)

protected:
    template <typename TResponse, typename TRequest>
    static NThreading::TFuture<TResponse> Serve(TRequest request)
    {
        Y_UNUSED(request);

        TResponse response;
        *response.MutableError() = MakeError(E_NOT_IMPLEMENTED);
        return NThreading::MakeFuture(std::move(response));
    }

    template <typename TResponse>
    static NThreading::TFuture<TResponse> Serve(
        NProto::TReadDataRequest request)
    {
        TResponse response;
        response.SetBuffer(TString(request.GetLength(), 'x'));
        return NThreading::MakeFuture(std::move(response));
    }

#undef FAST_SHARD_NOT_IMPLEMENTED
};

// FastShard stub for test purposes
struct TTestFastShard: TNotImplementedFastShard
{
    NThreading::TPromise<NCloud::NProto::TError> InitResult =
        NThreading::NewPromise<NCloud::NProto::TError>();
    bool TornDown = false;
    TString ClientId;
    ui64 Generation = 0;
    NCloud::NProto::NFastShard::TFastShardConfig Config;
    NProto::TError ValidateConfigUpdateResult;
    // Returned by CollectBasicStats.
    NFastShard::TFileSystemShardStats BasicStats;
    NCloud::NProto::TError BasicStatsError;
    mutable ui32 CollectBasicStatsCallCount = 0;

    NThreading::TFuture<NProto::TCreateSessionInternalResponse>
    CreateSessionInternal(
        NProto::TCreateSessionInternalRequest request) override;
    NThreading::TFuture<NProto::TResetSessionResponse> ResetSession(
        NProto::TResetSessionRequest request) override;
    NThreading::TFuture<NProto::TDestroySessionInternalResponse>
    DestroySessionInternal(
        NProto::TDestroySessionInternalRequest request) override;

    NThreading::TFuture<NCloud::NProto::TError> Init() override;
    NThreading::TFuture<NCloud::NProto::TError> Format() override;
    NThreading::TFuture<NCloud::NProto::TError> TearDown() override;
    NThreading::TFuture<NCloud::NProto::TError> CollectStats(
        NFastShard::TFileSystemShardStats* stats) const override;
    NThreading::TFuture<NCloud::NProto::TError> CollectBasicStats(
        NFastShard::TFileSystemShardStats* stats) const override;
    void DumpLayoutHtml(IOutputStream& out) const override;
    void DumpLayoutJson(IOutputStream& out) const override;

    NProto::TError ValidateConfigUpdate(
        const NCloud::NProto::NFastShard::TFastShardConfig& oldConfig,
        const NCloud::NProto::NFastShard::TFastShardConfig& newConfig)
        const override;
};

inline NCloud::NProto::NFastShard::TFastShardConfig MemConfig()
{
    NCloud::NProto::NFastShard::TFastShardConfig config;
    config.MutableMemConfig();
    return config;
}

inline NCloud::NProto::NFastShard::TFastShardConfig
PersistentConfig(ui32 pageSize = 0)
{
    NCloud::NProto::NFastShard::TFastShardConfig config;
    config.MutablePersistentConfig()->SetPageSize(pageSize);
    return config;
}

// Every shard the tablet asked for, in order: each boot asks for a new one.
// Goes into TTestEnvConfig::FastShardFactory.
struct TTestFastShards: NFastShard::IFileSystemShardFactory
{
    TVector<std::shared_ptr<TTestFastShard>> Created;
    // Fails the creation if set.
    NProto::TError CreateError;

    TResultOrError<NFastShard::IFileSystemShardPtr> CreateShard(
        const TString& fileSystemId,
        const TString& clientId,
        const NCloud::NProto::NFastShard::TFastShardConfig& config,
        ui32 shardNo,
        ui64 generation) override;

    void Start() override;
    void Stop() override;
};

}   // namespace NCloud::NFileStore::NStorage
