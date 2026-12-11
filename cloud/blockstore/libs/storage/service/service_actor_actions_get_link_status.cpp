#include "service_actor.h"

#include <cloud/blockstore/libs/kikimr/helpers.h>
#include <cloud/blockstore/libs/storage/api/cell_proxy.h>
#include <cloud/blockstore/libs/storage/api/volume.h>
#include <cloud/blockstore/libs/storage/api/volume_proxy.h>
#include <cloud/blockstore/libs/storage/core/probes.h>
#include <cloud/blockstore/libs/storage/core/proto_helpers.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>
#include <contrib/ydb/library/actors/core/events.h>
#include <contrib/ydb/library/actors/core/hfunc.h>
#include <contrib/ydb/library/actors/core/log.h>

#include <library/cpp/json/json_reader.h>

#include <google/protobuf/util/json_util.h>

#include <util/string/builder.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

LWTRACE_USING(BLOCKSTORE_STORAGE_PROVIDER)

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 QueryLeader = 1;
constexpr ui64 QueryFollower = 2;

constexpr auto CellProxyRequestTimeout = TDuration::Seconds(30);

////////////////////////////////////////////////////////////////////////////////

void SendLocalLinkStatusRequest(
    const TActorContext& ctx,
    const TCallContextPtr& callContext,
    NProto::TGetLinkStatusRequest&& lookup,
    ui64 cookie)
{
    // Use the link's cells to choose exact matching, including forwarded reads.
    lookup.ClearHeaders();
    if (lookup.GetLeaderCellId() != lookup.GetFollowerCellId()) {
        lookup.MutableHeaders()->SetExactDiskIdMatch(true);
    }

    auto request = std::make_unique<TEvVolume::TEvGetLinkStatusRequest>(
        callContext,
        std::move(lookup));
    NCloud::Send(ctx, MakeVolumeProxyServiceId(), std::move(request), cookie);
}

using TActionResponse = TEvService::TEvExecuteActionResponse;

std::unique_ptr<TActionResponse> MakeStatusActionResponse(
    const NProto::TGetLinkStatusResponse& status)
{
    if (HasError(status.GetError())) {
        return std::make_unique<TActionResponse>(status.GetError());
    }

    auto response = std::make_unique<TActionResponse>();
    const auto encoded = google::protobuf::util::MessageToJsonString(
        status,
        response->Record.MutableOutput());
    if (!encoded.ok()) {
        return std::make_unique<TActionResponse>(
            MakeError(E_FAIL, encoded.ToString()));
    }
    return response;
}

void ReplyToStatusAction(
    const TActorContext& ctx,
    TRequestInfo& requestInfo,
    const char* traceName,
    std::unique_ptr<TActionResponse> response)
{
    LWTRACK(
        ResponseSent_Service,
        requestInfo.CallContext->LWOrbit,
        traceName,
        requestInfo.CallContext->RequestId);
    NCloud::Reply(ctx, requestInfo, std::move(response));
}

////////////////////////////////////////////////////////////////////////////////

// One local read. The calling getlinkstatus actor owns the fallback decision.
class TGetLinkStatusOnVolumeActor final
    : public TActorBootstrapped<TGetLinkStatusOnVolumeActor>
{
private:
    const TRequestInfoPtr RequestInfo;
    NProto::TGetLinkStatusRequest Lookup;

public:
    TGetLinkStatusOnVolumeActor(
        TRequestInfoPtr requestInfo,
        NProto::TGetLinkStatusRequest lookup)
        : RequestInfo(std::move(requestInfo))
        , Lookup(std::move(lookup))
    {}

    void Bootstrap(const TActorContext& ctx)
    {
        Become(&TThis::StateWork);
        SendLocalLinkStatusRequest(
            ctx,
            RequestInfo->CallContext,
            std::move(Lookup),
            0);
    }

private:
    STFUNC(StateWork)
    {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvVolume::TEvGetLinkStatusResponse, HandleResponse);
            default:
                HandleUnexpectedEvent(
                    ev,
                    TBlockStoreComponents::SERVICE,
                    __PRETTY_FUNCTION__);
        }
    }

    void HandleResponse(
        const TEvVolume::TEvGetLinkStatusResponse::TPtr& ev,
        const TActorContext& ctx)
    {
        ReplyToStatusAction(
            ctx,
            *RequestInfo,
            "ExecuteAction_getlinkstatusonvolume",
            MakeStatusActionResponse(ev->Get()->Record));
        Die(ctx);
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TRequest
{
    TString LeaderDiskId;
    TString LeaderCellId;
    TString FollowerDiskId;
    TString FollowerCellId;

    NProto::TError Parse(const TString& inputStr);
};

class TGetLinkStatusActionActor final
    : public TActorBootstrapped<TGetLinkStatusActionActor>
{
private:
    const TRequestInfoPtr RequestInfo;
    const TString Input;
    const TString CellId;
    TRequest Request;

public:
    TGetLinkStatusActionActor(
        TRequestInfoPtr requestInfo,
        TString input,
        TString cellId);

    void Bootstrap(const TActorContext& ctx);

private:
    void SendRequestToLeader(const TActorContext& ctx);
    void SendRequestToFollower(const TActorContext& ctx);
    void SendRequest(
        const TActorContext& ctx,
        const TString& diskId,
        const TString& cellId,
        ui64 cookie);
    void SendRequestViaCellProxy(
        const TActorContext& ctx,
        const NProto::TGetLinkStatusRequest& record,
        ui64 cookie);

    void ReplyAndDie(
        const TActorContext& ctx,
        std::unique_ptr<TActionResponse> response);
    void HandleResponse(
        const TActorContext& ctx,
        ui64 cookie,
        std::unique_ptr<TActionResponse> response);

private:
    STFUNC(StateWork);

    void HandleGetLinkStatusResponse(
        const TEvVolume::TEvGetLinkStatusResponse::TPtr& ev,
        const TActorContext& ctx);
    void HandleCellProxyResponse(
        const TEvCellProxy::TEvExecuteActionResponse::TPtr& ev,
        const TActorContext& ctx);
};

////////////////////////////////////////////////////////////////////////////////

NProto::TError TRequest::Parse(const TString& inputStr)
{
    NJson::TJsonValue input;
    if (!NJson::ReadJsonTree(inputStr, &input, false)) {
        return MakeError(E_ARGUMENT, "Input should be in JSON format");
    }

    auto getValue = [&input](const TString& key)
    {
        return input.Has(key) ? input[key].GetStringRobust() : TString();
    };

    LeaderDiskId = getValue("LeaderDiskId");
    LeaderCellId = getValue("LeaderCellId");
    FollowerDiskId = getValue("FollowerDiskId");
    FollowerCellId = getValue("FollowerCellId");

    if (!LeaderDiskId || !FollowerDiskId) {
        return MakeError(
            E_ARGUMENT,
            "LeaderDiskId and FollowerDiskId should be defined");
    }

    return MakeError(S_OK);
}

TGetLinkStatusActionActor::TGetLinkStatusActionActor(
    TRequestInfoPtr requestInfo,
    TString input,
    TString cellId)
    : RequestInfo(std::move(requestInfo))
    , Input(std::move(input))
    , CellId(std::move(cellId))
{}

void TGetLinkStatusActionActor::Bootstrap(const TActorContext& ctx)
{
    auto error = Request.Parse(Input);
    if (HasError(error)) {
        ReplyAndDie(ctx, std::make_unique<TActionResponse>(error));
        return;
    }
    if (!Request.LeaderCellId) {
        Request.LeaderCellId = CellId;
    }
    if (!Request.FollowerCellId) {
        Request.FollowerCellId = Request.LeaderCellId;
    }

    if (!Request.LeaderCellId && Request.FollowerCellId) {
        ReplyAndDie(
            ctx,
            std::make_unique<TActionResponse>(MakeError(
                E_ARGUMENT,
                "LeaderCellId is required for a cross-cell lookup")));
        return;
    }

    Become(&TThis::StateWork);
    SendRequestToLeader(ctx);
}

void TGetLinkStatusActionActor::SendRequestToLeader(const TActorContext& ctx)
{
    SendRequest(ctx, Request.LeaderDiskId, Request.LeaderCellId, QueryLeader);
}

void TGetLinkStatusActionActor::SendRequestToFollower(const TActorContext& ctx)
{
    SendRequest(
        ctx,
        Request.FollowerDiskId,
        Request.FollowerCellId,
        QueryFollower);
}

void TGetLinkStatusActionActor::SendRequest(
    const TActorContext& ctx,
    const TString& diskId,
    const TString& cellId,
    ui64 cookie)
{
    NProto::TGetLinkStatusRequest record;
    record.SetDiskId(diskId);
    record.SetLeaderDiskId(Request.LeaderDiskId);
    record.SetLeaderCellId(Request.LeaderCellId);
    record.SetFollowerDiskId(Request.FollowerDiskId);
    record.SetFollowerCellId(Request.FollowerCellId);

    // DM can name the cell of a local link even when NBS has no CellId.
    const bool localLinkWithoutCellId =
        !CellId && Request.LeaderCellId == Request.FollowerCellId;

    if (cellId != CellId && !localLinkWithoutCellId) {
        record.MutableHeaders()->SetCellId(cellId);
        SendRequestViaCellProxy(ctx, record, cookie);
        return;
    }

    SendLocalLinkStatusRequest(
        ctx,
        RequestInfo->CallContext,
        std::move(record),
        cookie);
}

void TGetLinkStatusActionActor::SendRequestViaCellProxy(
    const TActorContext& ctx,
    const NProto::TGetLinkStatusRequest& record,
    ui64 cookie)
{
    NProto::TExecuteActionRequest action;
    const auto status = google::protobuf::util::MessageToJsonString(
        record,
        action.MutableInput());
    if (!status.ok()) {
        ReplyAndDie(
            ctx,
            std::make_unique<TActionResponse>(
                MakeError(E_FAIL, status.ToString())));
        return;
    }

    // A peer without addressed lookups must reject this request. Its
    // getlinkstatus ignores DiskId and starts a new search at the source.
    action.SetAction("getlinkstatusonvolume");
    NCloud::Send(
        ctx,
        MakeCellProxyServiceId(),
        std::make_unique<TEvCellProxy::TEvExecuteActionRequest>(
            RequestInfo->CallContext,
            record.GetHeaders().GetCellId(),
            std::move(action),
            CellProxyRequestTimeout),
        cookie);
}

void TGetLinkStatusActionActor::ReplyAndDie(
    const TActorContext& ctx,
    std::unique_ptr<TActionResponse> response)
{
    ReplyToStatusAction(
        ctx,
        *RequestInfo,
        "ExecuteAction_getlinkstatus",
        std::move(response));
    Die(ctx);
}

////////////////////////////////////////////////////////////////////////////////

STFUNC(TGetLinkStatusActionActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvVolume::TEvGetLinkStatusResponse, HandleGetLinkStatusResponse);
        HFunc(TEvCellProxy::TEvExecuteActionResponse, HandleCellProxyResponse);

        default:
            HandleUnexpectedEvent(
                ev,
                TBlockStoreComponents::SERVICE,
                __PRETTY_FUNCTION__);
            break;
    }
}

void TGetLinkStatusActionActor::HandleGetLinkStatusResponse(
    const TEvVolume::TEvGetLinkStatusResponse::TPtr& ev,
    const TActorContext& ctx)
{
    HandleResponse(
        ctx,
        ev->Cookie,
        MakeStatusActionResponse(ev->Get()->Record));
}

void TGetLinkStatusActionActor::HandleCellProxyResponse(
    const TEvCellProxy::TEvExecuteActionResponse::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();
    auto response = std::make_unique<TActionResponse>(msg->GetError());
    if (!HasError(response->GetError())) {
        // Validate the status and keep the peer's JSON, including new fields.
        NProto::TGetLinkStatusResponse peerStatus;
        google::protobuf::util::JsonParseOptions options;
        options.ignore_unknown_fields = true;
        const auto parsed = google::protobuf::util::JsonStringToMessage(
            msg->Output,
            &peerStatus,
            options);
        if (!parsed.ok()) {
            *response->Record.MutableError() =
                MakeError(E_FAIL, parsed.ToString());
        } else if (HasError(peerStatus.GetError())) {
            *response->Record.MutableError() = peerStatus.GetError();
        } else if (peerStatus.GetStatus() == NProto::LINK_STATUS_NONE) {
            *response->Record.MutableError() =
                MakeError(E_FAIL, "Peer returned no volume link status");
        } else {
            response->Record.SetOutput(std::move(msg->Output));
        }
    }
    HandleResponse(ctx, ev->Cookie, std::move(response));
}

void TGetLinkStatusActionActor::HandleResponse(
    const TActorContext& ctx,
    ui64 cookie,
    std::unique_ptr<TActionResponse> response)
{
    // A live source returns LINK_STATUS_NOT_FOUND before the link is created.
    if (cookie == QueryLeader &&
        IsNotFoundSchemeShardError(response->GetError()))
    {
        SendRequestToFollower(ctx);
        return;
    }
    ReplyAndDie(ctx, std::move(response));
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TResultOrError<IActorPtr> TServiceActor::CreateGetLinkStatusActionActor(
    TRequestInfoPtr requestInfo,
    TString input)
{
    return {std::make_unique<TGetLinkStatusActionActor>(
        std::move(requestInfo),
        std::move(input),
        CellId)};
}

TResultOrError<IActorPtr> TServiceActor::CreateGetLinkStatusOnVolumeActionActor(
    TRequestInfoPtr requestInfo,
    TString input)
{
    NProto::TGetLinkStatusRequest lookup;
    const auto parsed =
        google::protobuf::util::JsonStringToMessage(input, &lookup);
    if (!parsed.ok()) {
        return MakeError(E_ARGUMENT, parsed.ToString());
    }
    const auto& diskId = lookup.GetDiskId();
    const TString targetCellId = lookup.GetHeaders().GetCellId();
    if (!diskId || !targetCellId || !lookup.GetLeaderDiskId() ||
        !lookup.GetFollowerDiskId() || !lookup.GetLeaderCellId() ||
        !lookup.GetFollowerCellId())
    {
        return MakeError(
            E_ARGUMENT,
            "The volume address and both link endpoints are required");
    }

    // Both endpoints can have the same DiskId. Keep the intended cell in the
    // volume request so a stale CellProxy route cannot select the other end.
    if (targetCellId != CellId) {
        return MakeError(
            E_REJECTED,
            TStringBuilder()
                << "Link status lookup for cell " << targetCellId.Quote()
                << " reached cell " << CellId.Quote());
    }
    const bool isLeader = diskId == lookup.GetLeaderDiskId() &&
                          CellId == lookup.GetLeaderCellId();
    const bool isFollower = diskId == lookup.GetFollowerDiskId() &&
                            CellId == lookup.GetFollowerCellId();
    if (!isLeader && !isFollower) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder()
                << "DiskId " << diskId.Quote() << " in cell " << CellId.Quote()
                << " does not match leader " << lookup.GetLeaderCellId().Quote()
                << "/" << lookup.GetLeaderDiskId().Quote() << " or follower "
                << lookup.GetFollowerCellId().Quote() << "/"
                << lookup.GetFollowerDiskId().Quote());
    }

    return {std::make_unique<TGetLinkStatusOnVolumeActor>(
        std::move(requestInfo),
        std::move(lookup))};
}

}   // namespace NCloud::NBlockStore::NStorage
