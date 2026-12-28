#pragma once

#include "part_events_private.h"

#include <cloud/blockstore/libs/storage/core/pending_request.h>
#include <cloud/blockstore/libs/storage/core/public.h>
#include <cloud/blockstore/libs/storage/core/request_info.h>
#include <cloud/blockstore/libs/storage/model/log_title.h>

#include <cloud/storage/core/libs/common/backoff_delay_provider.h>

#include <contrib/ydb/core/tablet_flat/tablet_flat_executor.h>
#include <contrib/ydb/library/actors/core/log.h>
#include <contrib/ydb/library/actors/core/scheduler_cookie.h>

#include <util/generic/deque.h>

#include <optional>
#include <utility>

namespace NCloud::NBlockStore::NStorage::NPartition {

////////////////////////////////////////////////////////////////////////////////

class TExecutorOverloadHandler
{
private:
    using IExecutor =
        NKikimr::NTabletFlatExecutor::NFlatExecutorSetup::IExecutor;

    const TStorageConfig& Config;
    const TLogTitle& LogTitle;
    const IExecutor& Executor;

    TDeque<TPendingRequest> PostponedRequests;
    std::optional<TBackoffDelayProvider> RetryDelayProvider;
    NActors::TSchedulerCookieHolder RetryCookie;

public:
    TExecutorOverloadHandler(
        const TStorageConfig& config,
        const TLogTitle& logTitle,
        const IExecutor& executor);

    [[nodiscard]] bool IsOverloaded() const;

    template <typename TMethod>
    [[nodiscard]] bool PostponeIfOverloaded(
        const typename TMethod::TRequest::TPtr& ev,
        const NActors::TActorContext& ctx)
    {
        if (!IsOverloaded()) {
            return false;
        }

        auto requestInfo = CreateRequestInfo<TMethod>(
            ev->Sender,
            ev->Cookie,
            ev->Get()->CallContext);
        PostponedRequests.emplace_back(
            NActors::IEventHandlePtr(ev.Release()),
            std::move(requestInfo));
        ScheduleRetry(ctx);

        LOG_WARN(
            ctx,
            TBlockStoreComponents::PARTITION,
            "%s Tablet executor overloaded, postponing %s (%zu queued)",
            LogTitle.GetWithTime().c_str(),
            TMethod::Name,
            PostponedRequests.size());

        return true;
    }

    void HandleRetry(
        const TEvPartitionPrivate::TEvRetryPostponedRequests::TPtr& ev,
        const NActors::TActorContext& ctx);

    void ReleaseRequests(const NActors::TActorContext& ctx);
    void CancelRequests(const NActors::TActorContext& ctx);

private:
    void ScheduleRetry(const NActors::TActorContext& ctx);
    void ResetRetry();
};

}   // namespace NCloud::NBlockStore::NStorage::NPartition
