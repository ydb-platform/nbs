#include "tablet_actor.h"

#include <cloud/filestore/private/api/protos/tablet.pb.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;
using namespace NKikimr;

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleAdapterCleanupSessions(
    const TEvIndexTabletPrivate::TEvCleanupSessionsRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();
    Y_UNUSED(msg);

    CleanupSessionsScheduled = false;

    Metrics->SessionCleanupAttempts.fetch_add(
        1,
        std::memory_order_relaxed);

    // TODO(#6958): implement session cleanup for fastshard
    using TResponse = TEvIndexTabletPrivate::TEvCleanupSessionsResponse;
    auto response = std::make_unique<TResponse>();
    NCloud::Reply(ctx, *ev, std::move(response));

    ScheduleCleanupSessions(ctx);
}

void TIndexTabletActor::HandleAdapterDescribeSessions(
    const TEvIndexTablet::TEvDescribeSessionsRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();
    Y_UNUSED(msg);

    auto response =
        std::make_unique<TEvIndexTablet::TEvDescribeSessionsResponse>();

    // TODO(#6958): implement session listing for fastshard

    NCloud::Reply(ctx, *ev, std::move(response));
}

void TIndexTabletActor::HandleAdapterSyncShardSessions(
    const TEvIndexTablet::TEvSyncShardSessionsRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();
    Y_UNUSED(msg);

    auto response =
        std::make_unique<TEvIndexTablet::TEvSyncShardSessionsResponse>();

    // TODO(#6958): implement session sync for fastshard

    NCloud::Reply(ctx, *ev, std::move(response));
}

}   // namespace NCloud::NFileStore::NStorage
