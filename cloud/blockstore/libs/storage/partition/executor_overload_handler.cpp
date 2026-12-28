#include "executor_overload_handler.h"

#include <cloud/blockstore/libs/storage/core/config.h>

#include <contrib/ydb/library/actors/core/actor.h>

namespace NCloud::NBlockStore::NStorage::NPartition {

using namespace NActors;

////////////////////////////////////////////////////////////////////////////////

TExecutorOverloadHandler::TExecutorOverloadHandler(
    const TStorageConfig& config,
    const TLogTitle& logTitle,
    const IExecutor& executor)
    : Config(config)
    , LogTitle(logTitle)
    , Executor(executor)
{}

bool TExecutorOverloadHandler::IsOverloaded() const
{
    const auto threshold = Config.GetTabletExecutorRejectionThreshold();
    return threshold && Executor.GetRejectProbability() * 100 > threshold;
}

void TExecutorOverloadHandler::ScheduleRetry(const TActorContext& ctx)
{
    if (RetryCookie.Get()) {
        return;
    }

    const auto delay =
        Max(Config.GetTabletExecutorRejectionRetryTimeout(),
            TDuration::MilliSeconds(1));
    RetryCookie.Reset(ISchedulerCookie::Make3Way());
    ctx.Schedule(
        delay,
        new TEvPartitionPrivate::TEvRetryPostponedRequests(RetryCookie.Get()),
        RetryCookie.Get());
}

void TExecutorOverloadHandler::HandleRetry(
    const TEvPartitionPrivate::TEvRetryPostponedRequests::TPtr& ev,
    const TActorContext& ctx)
{
    if (!ev->Get()->Cookie.DetachEvent()) {
        return;
    }

    if (IsOverloaded()) {
        RetryCookie.Detach();
        ScheduleRetry(ctx);
        return;
    }

    ReleaseRequests(ctx);
}

void TExecutorOverloadHandler::ReleaseRequests(const TActorContext& ctx)
{
    RetryCookie.Detach();
    SendPendingRequests(ctx, PostponedRequests);
}

void TExecutorOverloadHandler::CancelRequests(const TActorContext& ctx)
{
    RetryCookie.Detach();
    CancelPendingRequests(ctx, PostponedRequests);
}

}   // namespace NCloud::NBlockStore::NStorage::NPartition
