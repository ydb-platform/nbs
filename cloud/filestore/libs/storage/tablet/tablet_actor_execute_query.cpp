#include "tablet_actor.h"

namespace NCloud::NFileStore::NStorage {

using namespace NActors;
using namespace NKikimr::NTabletFlatExecutor;

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleExecuteQuery(
    const TEvIndexTabletPrivate::TEvExecuteQueryRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();
    auto requestInfo =
        CreateRequestInfo(ev->Sender, ev->Cookie, msg->CallContext);

    auto query = NQuery::Parse(msg->Query);
    if (HasError(query.GetError())) {
        NCloud::Reply(
            ctx,
            *requestInfo,
            std::make_unique<TEvIndexTabletPrivate::TEvExecuteQueryResponse>(
                query.GetError()));
        return;
    }

    AddInFlightRequest<TEvIndexTabletPrivate::TExecuteQueryMethod>(
        *requestInfo);

    ExecuteTx<TExecuteQuery>(
        ctx,
        std::move(requestInfo),
        query.ExtractResult());
}

bool TIndexTabletActor::PrepareTx_ExecuteQuery(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TExecuteQuery& args)
{
    Y_UNUSED(ctx);

    if (!args.BoundQuery) {
        auto bound = NQuery::Bind(std::move(args.Query), tx.DB.GetScheme());
        if (HasError(bound.GetError())) {
            args.Error = bound.GetError();
            return true;
        }
        args.BoundQuery = bound.ExtractResult();
    }

    auto result = NQuery::Execute(tx.DB, *args.BoundQuery);
    if (result.GetError().GetCode() == E_REJECTED) {
        return false;
    }
    if (HasError(result.GetError())) {
        args.Error = result.GetError();
        return true;
    }

    args.Result = result.ExtractResult();
    return true;
}

void TIndexTabletActor::ExecuteTx_ExecuteQuery(
    const TActorContext&,
    TTransactionContext&,
    TTxIndexTablet::TExecuteQuery&)
{}

void TIndexTabletActor::CompleteTx_ExecuteQuery(
    const TActorContext& ctx,
    TTxIndexTablet::TExecuteQuery& args)
{
    RemoveInFlightRequest(*args.RequestInfo);

    auto response =
        std::make_unique<TEvIndexTabletPrivate::TEvExecuteQueryResponse>(
            std::move(args.Error));
    response->Result = std::move(args.Result);
    NCloud::Reply(ctx, *args.RequestInfo, std::move(response));
}

}   // namespace NCloud::NFileStore::NStorage
