#pragma once

#include <cloud/blockstore/libs/common/block_range.h>
#include <cloud/blockstore/libs/storage/api/cell_proxy.h>
#include <cloud/blockstore/libs/storage/api/service.h>
#include <cloud/blockstore/libs/storage/api/ss_proxy.h>
#include <cloud/blockstore/libs/storage/api/volume.h>
#include <cloud/blockstore/libs/storage/core/public.h>
#include <cloud/blockstore/libs/storage/core/request_info.h>
#include <cloud/blockstore/libs/storage/model/log_title.h>
#include <cloud/blockstore/libs/storage/model/requests_in_progress.h>
#include <cloud/blockstore/libs/storage/partition_nonrepl/get_device_for_range_companion.h>
#include <cloud/blockstore/libs/storage/volume/model/follower_disk.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>

#include <util/datetime/base.h>

namespace NCloud::NBlockStore::NStorage {

///////////////////////////////////////////////////////////////////////////////

class TVolumeAsPartitionActor final
    : public NActors::TActorBootstrapped<TVolumeAsPartitionActor>
{
    using TBase = NActors::TActorBootstrapped<TVolumeAsPartitionActor>;

public:
    enum class EState
    {
        Describing,
        Ready,
        Error,
        Zombie,
    };

    enum class ERequestType
    {
        WriteBlocks,
        WriteBlocksLocal,
        ZeroBlocks,
    };

private:
    struct TRequestCtx
    {
        const NActors::TActorId Sender;
        const ui64 Cookie = 0;
        const ERequestType RequestType = ERequestType::WriteBlocks;
    };

    const TChildLogTitle LogTitle;
    const ui32 OriginalBlockSize;
    const TDuration ShutdownTimeout;
    const TLeaderFollowerLink Link;
    IStoragePtr RemoteStorage;

    EState State = EState::Describing;
    ui64 BlockCount = 0;
    ui32 BlockSize = 0;
    TRequestsInProgress<EAllowedRequests::WriteOnly, ui64, TRequestCtx>
        RequestsInProgress;
    TGetDeviceForRangeCompanion GetDeviceForRangeCompanion{
        TGetDeviceForRangeCompanion::EAllowedOperation::None};

    TRequestInfoPtr Poisoner;

public:
    TVolumeAsPartitionActor(
        TChildLogTitle logTitle,
        ui32 originalBlockSize,
        TLeaderFollowerLink link,
        TDuration shutdownTimeout);

    ~TVolumeAsPartitionActor() override;

    virtual void Bootstrap(const NActors::TActorContext& ctx);

private:
    bool CheckRange(TBlockRange64 range) const;
    void RequestRemoteResources(const NActors::TActorContext& ctx);
    void HandleRemoteError(const NActors::TActorContext& ctx,
                           const NProto::TError& error);
    void HandleRemoteDescribe(
        const TEvCellProxy::TEvDescribeVolumeResponse::TPtr& ev,
        const NActors::TActorContext& ctx);

    template <typename TEvent>
    void ForwardRequestToFollower(
        const TEvent& ev,
        const NActors::TActorContext& ctx,
        ERequestType requestType,
        TBlockRange64 range);

    template <typename TRequest>
    void SendRemoteCopy(
        const NActors::TActorContext& ctx,
        ui64 requestId,
        TBlockRange64 range,
        TRequest& msg);

    template <typename TMethod>
    void ForwardResponse(
        const typename TMethod::TResponse::TPtr& ev,
        const NActors::TActorContext& ctx);

    template <typename TMethod>
    void ReplyUndelivery(const NActors::TActorContext& ctx, ui64 cookie);

    template <typename TMethod>
    void ReplyInvalidState(
        const typename TMethod::TRequest::TPtr& ev,
        const NActors::TActorContext& ctx);

    template <typename TMethod>
    void ReplyInvalidRange(
        const typename TMethod::TRequest::TPtr& ev,
        const NActors::TActorContext& ctx,
        ERequestType requestType);

    void DoWriteBlocks(
        const TEvService::TEvWriteBlocksRequest::TPtr& ev,
        const NActors::TActorContext& ctx,
        ERequestType requestType);

    void ReplyAndDie(const NActors::TActorContext& ctx);
    void CancelRequests(const NActors::TActorContext& ctx);

    void HandleDescribeVolumeResponse(
        const TEvSSProxy::TEvDescribeVolumeResponse::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleWriteBlocks(
        const TEvService::TEvWriteBlocksRequest::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleWriteBlocksLocal(
        const TEvService::TEvWriteBlocksLocalRequest::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleZeroBlocks(
        const TEvService::TEvZeroBlocksRequest::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandlePoisonPill(
        const NActors::TEvents::TEvPoisonPill::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleShutdownTimeout(
        const NActors::TEvents::TEvWakeup::TPtr& ev,
        const NActors::TActorContext& ctx);

private:
    STFUNC(StateWork);
};

///////////////////////////////////////////////////////////////////////////////

}   // namespace NCloud::NBlockStore::NStorage
