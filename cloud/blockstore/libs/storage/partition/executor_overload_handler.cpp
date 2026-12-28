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

    if (!RetryDelayProvider) {
        RetryDelayProvider.emplace(
            Max(Config.GetTabletExecutorRejectionRetryTimeout(),
                TDuration::MilliSeconds(1)),
            TDuration::Seconds(5));
    }

    RetryCookie.Reset(ISchedulerCookie::Make3Way());
    ctx.Schedule(
        RetryDelayProvider->GetDelayAndIncrease(),
        new TEvPartitionPrivate::TEvRetryPostponedRequests(RetryCookie.Get()),
        RetryCookie.Get());
}

void TExecutorOverloadHandler::ResetRetry()
{
    // A new overload must start at the configured delay even if the previous
    // retry was still pending when the executor relaxed.
    RetryCookie.Detach();
    RetryDelayProvider.reset();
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
    ResetRetry();
    SendPendingRequests(ctx, PostponedRequests);
}

void TExecutorOverloadHandler::CancelRequests(const TActorContext& ctx)
{
    ResetRetry();
    CancelPendingRequests(ctx, PostponedRequests);
}

}   // namespace NCloud::NBlockStore::NStorage::NPartition
