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

        return ValidateQuotaName(request.GetName());
    }

    if (!request.GetQuotaId()) {
        return MakeError(E_ARGUMENT, "quotaId must be non-zero");
    }

    return {};
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleCreateQuota(
    const TEvService::TEvCreateQuotaRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto validator = [this](const NProto::TCreateQuotaRequest& request)
    {
        return ValidateQuotaKey(IsMainTablet(), request);
    };

    if (!AcceptRequestNoSession<TEvService::TCreateQuotaMethod>(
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

    AddInFlightRequest<TEvService::TCreateQuotaMethod>(*requestInfo);

    ExecuteTx<TCreateQuota>(
        ctx,
        std::move(requestInfo),
        msg->Record.GetQuotaId(),
        msg->Record.GetName(),
        msg->Record.GetMaxBytes(),
        msg->Record.GetMaxNodes());
}

bool TIndexTabletActor::PrepareTx_CreateQuota(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TCreateQuota& args)
{
    Y_UNUSED(ctx, tx, args);

    return true;
}

void TIndexTabletActor::ExecuteTx_CreateQuota(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TCreateQuota& args)
{
    auto db = CreateIndexTabletDatabase(tx.DB);

    if (!args.QuotaId) {
        // main tablet: a repeated create changes nothing, the limits are
        // replaced by UpdateQuota only
        if (const auto* existing = FindQuotaByName(args.Name)) {
            if (existing->GetMaxBytes() != args.MaxBytes ||
                existing->GetMaxNodes() != args.MaxNodes)
            {
                args.Error = MakeError(
                    E_ARGUMENT,
                    "quota already exists with other limits");
                return;
            }

            // not an error: the quota is sent to the shards again, the
            // previous attempt might have not reached all of them
            args.Error = MakeError(S_ALREADY, "quota already exists");
            args.Quota = *existing;
            return;
        }
    }

    // only the main tablet decides which quotas exist: a shard may still hold
    // quotas deleted on the main tablet until it is synchronized
    if (IsMainTablet() && GetQuotaCount() >= MaxQuotas) {
        args.Error = MakeError(E_ARGUMENT, "too many quotas");
        return;
    }

    // a shard gets the id from the main tablet and applies the limits as is
    args.Quota = SetQuota(
        *db,
        args.QuotaId,
        args.Name,
        args.MaxBytes,
        args.MaxNodes,
        ctx.Now());
}

void TIndexTabletActor::CompleteTx_CreateQuota(
    const TActorContext& ctx,
    TTxIndexTablet::TCreateQuota& args)
{
    RemoveInFlightRequest(*args.RequestInfo);

    auto response =
        std::make_unique<TEvService::TEvCreateQuotaResponse>(args.Error);
    if (!HasError(args.Error)) {
        *response->Record.MutableQuota() = args.Quota;
    }

    CompleteResponse<TEvService::TCreateQuotaMethod>(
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
        "%s Propagating CreateQuota %u (%s) to shards (%s)",
        LogTag.c_str(),
        args.Quota.GetQuotaId(),
        args.Quota.GetName().c_str(),
        JoinSeq(",", shardIds).c_str());

    NProto::TCreateQuotaRequest request;
    request.SetQuotaId(args.Quota.GetQuotaId());
    request.SetMaxBytes(args.MaxBytes);
    request.SetMaxNodes(args.MaxNodes);

    auto actor = std::make_unique<TShardRequestActor<
        TEvService::TEvCreateQuotaRequest,
        TEvService::TEvCreateQuotaResponse>>(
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

void TIndexTabletActor::HandleUpdateQuota(
    const TEvService::TEvUpdateQuotaRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto validator = [this](const NProto::TUpdateQuotaRequest& request)
    {
        return ValidateQuotaKey(IsMainTablet(), request);
    };

    if (!AcceptRequestNoSession<TEvService::TUpdateQuotaMethod>(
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

    AddInFlightRequest<TEvService::TUpdateQuotaMethod>(*requestInfo);

    ExecuteTx<TUpdateQuota>(
        ctx,
        std::move(requestInfo),
        msg->Record.GetQuotaId(),
        msg->Record.GetName(),
        msg->Record.GetMaxBytes(),
        msg->Record.GetMaxNodes());
}

bool TIndexTabletActor::PrepareTx_UpdateQuota(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TUpdateQuota& args)
{
    Y_UNUSED(ctx, tx, args);

    return true;
}

void TIndexTabletActor::ExecuteTx_UpdateQuota(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TUpdateQuota& args)
{
    auto db = CreateIndexTabletDatabase(tx.DB);

    ui32 quotaId = args.QuotaId;
    if (!quotaId) {
        // main tablet: only an existing quota can be updated
        const auto* existing = FindQuotaByName(args.Name);
        if (!existing) {
            args.Error = MakeError(E_NOT_FOUND, "quota does not exist");
            return;
        }
        quotaId = existing->GetQuotaId();
    }

    // a shard gets the id from the main tablet and applies the limits as is
    args.Quota = SetQuota(
        *db,
        quotaId,
        args.Name,
        args.MaxBytes,
        args.MaxNodes,
        ctx.Now());
}

void TIndexTabletActor::CompleteTx_UpdateQuota(
    const TActorContext& ctx,
    TTxIndexTablet::TUpdateQuota& args)
{
    RemoveInFlightRequest(*args.RequestInfo);

    auto response =
        std::make_unique<TEvService::TEvUpdateQuotaResponse>(args.Error);
    if (!HasError(args.Error)) {
        *response->Record.MutableQuota() = args.Quota;
    }

    CompleteResponse<TEvService::TUpdateQuotaMethod>(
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
        "%s Propagating UpdateQuota %u (%s) to shards (%s)",
        LogTag.c_str(),
        args.Quota.GetQuotaId(),
        args.Quota.GetName().c_str(),
        JoinSeq(",", shardIds).c_str());

    NProto::TUpdateQuotaRequest request;
    request.SetQuotaId(args.Quota.GetQuotaId());
    request.SetMaxBytes(args.MaxBytes);
    request.SetMaxNodes(args.MaxNodes);

    auto actor = std::make_unique<TShardRequestActor<
        TEvService::TEvUpdateQuotaRequest,
        TEvService::TEvUpdateQuotaResponse>>(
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
