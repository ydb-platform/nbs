#include "tablet_actor.h"

#include "shard_request_actor.h"

#include <util/string/join.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

using namespace NKikimr;
using namespace NKikimr::NTabletFlatExecutor;

namespace {

////////////////////////////////////////////////////////////////////////////////

NProto::TError ValidateQuotaName(const TString& name)
{
    if (name.empty()) {
        return MakeError(E_ARGUMENT, "quota name must be non-empty");
    }

    if (name.size() > MaxQuotaName) {
        return MakeError(E_ARGUMENT, "quota name is too long");
    }

    return {};
}

template <typename TRequest>
NProto::TError ValidateQuotaKey(bool isMainTablet, const TRequest& request)
{
    // the main tablet assigns quota ids, the shards receive them from it
    if (isMainTablet) {
        if (!request.HasName()) {
            return MakeError(E_ARGUMENT, "quota name must be set");
        }

        return {};
    }

    if (!request.GetQuotaId()) {
        return MakeError(E_ARGUMENT, "quotaId must be non-zero");
    }

    return {};
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleSetQuota(
    const TEvService::TEvSetQuotaRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto validator = [this](const NProto::TSetQuotaRequest& request)
    {
        auto error = ValidateQuotaKey(IsMainTablet(), request);
        if (!HasError(error) && IsMainTablet()) {
            error = ValidateQuotaName(request.GetName());
        }
        return error;
    };

    if (!AcceptRequestNoSession<TEvService::TSetQuotaMethod>(
            ev,
            ctx,
            validator))
    {
        return;
    }

    auto* msg = ev->Get();

    auto requestInfo = CreateRequestInfo(
        ev->Sender,
        ev->Cookie,
        msg->CallContext);
    requestInfo->StartedTs = ctx.Now();

    AddInFlightRequest<TEvService::TSetQuotaMethod>(*requestInfo);

    ExecuteTx<TSetQuota>(
        ctx,
        std::move(requestInfo),
        msg->Record.GetQuotaId(),
        msg->Record.GetName(),
        msg->Record.GetMaxBytes(),
        msg->Record.GetMaxNodes());
}

bool TIndexTabletActor::PrepareTx_SetQuota(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TSetQuota& args)
{
    Y_UNUSED(ctx, tx, args);

    return true;
}

void TIndexTabletActor::ExecuteTx_SetQuota(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TSetQuota& args)
{
    auto db = CreateIndexTabletDatabase(tx.DB);

    ui32 quotaId = args.QuotaId;
    if (!quotaId) {
        // main tablet: the name is the idempotency key
        if (const auto* existing = FindQuotaByName(args.Name)) {
            quotaId = existing->GetQuotaId();
        }
    }

    // only the main tablet decides which quotas exist: a shard may still hold
    // quotas deleted on the main tablet until it is synchronized
    if (IsMainTablet() && !quotaId && GetQuotaCount() >= MaxQuotas) {
        args.Error = MakeError(E_ARGUMENT, "too many quotas");
        return;
    }

    args.Quota = SetQuota(
        *db,
        quotaId,
        args.Name,
        args.MaxBytes,
        args.MaxNodes,
        ctx.Now());
}

void TIndexTabletActor::CompleteTx_SetQuota(
    const TActorContext& ctx,
    TTxIndexTablet::TSetQuota& args)
{
    RemoveInFlightRequest(*args.RequestInfo);

    auto response =
        std::make_unique<TEvService::TEvSetQuotaResponse>(args.Error);
    if (!HasError(args.Error)) {
        *response->Record.MutableQuota() = args.Quota;
    }

    CompleteResponse<TEvService::TSetQuotaMethod>(
        response->Record,
        args.RequestInfo->CallContext,
        ctx);

    // only the main tablet propagates quota changes to the shards
    const auto& shards = GetFileSystem().GetShardFileSystemIds();
    auto shardIds = IsMainTablet()
                        ? TVector<TString>(shards.begin(), shards.end())
                        : TVector<TString>();
    if (HasError(args.Error) || shardIds.empty()) {
        NCloud::Reply(ctx, *args.RequestInfo, std::move(response));
        return;
    }

    LOG_INFO(
        ctx,
        TFileStoreComponents::TABLET,
        "%s Propagating SetQuota %u (%s) to shards (%s)",
        LogTag.c_str(),
        args.Quota.GetQuotaId(),
        args.Quota.GetName().c_str(),
        JoinSeq(",", shardIds).c_str());

    NProto::TSetQuotaRequest request;
    request.SetQuotaId(args.Quota.GetQuotaId());
    request.SetMaxBytes(args.MaxBytes);
    request.SetMaxNodes(args.MaxNodes);

    auto actor = std::make_unique<TShardRequestActor<
        TEvService::TEvSetQuotaRequest,
        TEvService::TEvSetQuotaResponse>>(
        LogTag,
        SelfId(),
        std::move(args.RequestInfo),
        std::move(request),
        std::move(shardIds),
        std::move(response));

    auto actorId = NCloud::Register(ctx, std::move(actor));
    WorkerActors.insert(actorId);
}

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleDeleteQuota(
    const TEvService::TEvDeleteQuotaRequest::TPtr& ev,
    const TActorContext& ctx)
{
    // the name itself is not validated: a name which no quota can have is
    // the same as a non-existent quota
    auto validator = [this](const NProto::TDeleteQuotaRequest& request)
    {
        return ValidateQuotaKey(IsMainTablet(), request);
    };

    if (!AcceptRequestNoSession<TEvService::TDeleteQuotaMethod>(
            ev,
            ctx,
            validator))
    {
        return;
    }

    auto* msg = ev->Get();

    auto requestInfo = CreateRequestInfo(
        ev->Sender,
        ev->Cookie,
        msg->CallContext);
    requestInfo->StartedTs = ctx.Now();

    AddInFlightRequest<TEvService::TDeleteQuotaMethod>(*requestInfo);

    ExecuteTx<TDeleteQuota>(
        ctx,
        std::move(requestInfo),
        msg->Record.GetQuotaId(),
        msg->Record.GetName());
}

bool TIndexTabletActor::PrepareTx_DeleteQuota(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TDeleteQuota& args)
{
    Y_UNUSED(ctx, tx, args);

    return true;
}

void TIndexTabletActor::ExecuteTx_DeleteQuota(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TDeleteQuota& args)
{
    Y_UNUSED(ctx);

    ui32 quotaId = args.QuotaId;
    if (!quotaId) {
        // main tablet: deleting a non-existent quota is a no-op
        const auto* quota = FindQuotaByName(args.Name);
        if (!quota) {
            return;
        }
        quotaId = quota->GetQuotaId();
    }

    auto db = CreateIndexTabletDatabase(tx.DB);
    DeleteQuota(*db, quotaId);
    args.DeletedQuotaId = quotaId;
}

void TIndexTabletActor::CompleteTx_DeleteQuota(
    const TActorContext& ctx,
    TTxIndexTablet::TDeleteQuota& args)
{
    RemoveInFlightRequest(*args.RequestInfo);

    auto response =
        std::make_unique<TEvService::TEvDeleteQuotaResponse>(args.Error);

    CompleteResponse<TEvService::TDeleteQuotaMethod>(
        response->Record,
        args.RequestInfo->CallContext,
        ctx);

    // only the main tablet propagates quota changes to the shards
    const auto& shards = GetFileSystem().GetShardFileSystemIds();
    auto shardIds = IsMainTablet()
                        ? TVector<TString>(shards.begin(), shards.end())
                        : TVector<TString>();
    if (HasError(args.Error) || !args.DeletedQuotaId || shardIds.empty()) {
        NCloud::Reply(ctx, *args.RequestInfo, std::move(response));
        return;
    }

    // if the propagation fails, the shards keep the quota until they are
    // synchronized with the main tablet: a retry by name is a no-op, since
    // the name is already gone
    LOG_INFO(
        ctx,
        TFileStoreComponents::TABLET,
        "%s Propagating DeleteQuota %u to shards (%s)",
        LogTag.c_str(),
        args.DeletedQuotaId,
        JoinSeq(",", shardIds).c_str());

    NProto::TDeleteQuotaRequest request;
    request.SetQuotaId(args.DeletedQuotaId);

    auto actor = std::make_unique<TShardRequestActor<
        TEvService::TEvDeleteQuotaRequest,
        TEvService::TEvDeleteQuotaResponse>>(
        LogTag,
        SelfId(),
        std::move(args.RequestInfo),
        std::move(request),
        std::move(shardIds),
        std::move(response));

    auto actorId = NCloud::Register(ctx, std::move(actor));
    WorkerActors.insert(actorId);
}

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleListQuotas(
    const TEvService::TEvListQuotasRequest::TPtr& ev,
    const TActorContext& ctx)
{
    if (!AcceptRequestNoSession<TEvService::TListQuotasMethod>(
            ev,
            ctx,
            {} /* validator */))
    {
        return;
    }

    auto* msg = ev->Get();

    auto response = std::make_unique<TEvService::TEvListQuotasResponse>();

    auto quotas = GetQuotas();
    for (auto& quota: quotas) {
        *response->Record.AddQuotas() = std::move(quota);
    }

    for (const auto& usage: GetQuotaUsages()) {
        auto* proto = response->Record.AddUsages();
        proto->SetQuotaId(usage.QuotaId);
        proto->SetUsedBytes(usage.UsedBytes);
        proto->SetUsedNodes(usage.UsedNodes);
    }

    CompleteResponse<TEvService::TListQuotasMethod>(
        response->Record,
        msg->CallContext,
        ctx);

    NCloud::Reply(ctx, *ev, std::move(response));
}

}   // namespace NCloud::NFileStore::NStorage
