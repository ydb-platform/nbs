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
#include <library/cpp/json/json_writer.h>

#include <google/protobuf/util/json_util.h>

#include <util/string/builder.h>

#include <optional>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

LWTRACE_USING(BLOCKSTORE_STORAGE_PROVIDER)

namespace {

////////////////////////////////////////////////////////////////////////////////

using TActionResponse = TEvService::TEvExecuteActionResponse;

// The cookie identifies which endpoint replied. RequestedEndpoint tells
// the actor whether the caller already selected that endpoint.
enum EEndpoint : ui64
{
    LeaderEndpoint = 1,
    FollowerEndpoint = 2,
};

constexpr auto CellProxyRequestTimeout = TDuration::Seconds(30);

////////////////////////////////////////////////////////////////////////////////

NProto::TError ValidatePeerStatus(const TString& output)
{
    NProto::TGetLinkStatusResponse status;
    google::protobuf::util::JsonParseOptions options;
    options.ignore_unknown_fields = true;
    const auto parsed =
        google::protobuf::util::JsonStringToMessage(output, &status, options);
    if (!parsed.ok()) {
        return MakeError(E_FAIL, parsed.ToString());
    }
    if (HasError(status.GetError())) {
        return status.GetError();
    }
    if (status.GetStatus() == NProto::LINK_STATUS_NONE) {
        return MakeError(E_FAIL, "Peer returned no volume link status");
    }
    return {};
}

////////////////////////////////////////////////////////////////////////////////

struct TRequest
{
    TString LeaderDiskId;
    TString LeaderCellId;
    TString FollowerDiskId;
    TString FollowerCellId;

    // A forwarded request reads only this endpoint. An ordinary poll
    // leaves it unset and starts at the leader.
    std::optional<EEndpoint> RequestedEndpoint;

    NProto::TError Parse(const TString& inputStr, const TString& localCellId);

    const TString& GetDiskId(EEndpoint endpoint) const
    {
        return endpoint == LeaderEndpoint ? LeaderDiskId : FollowerDiskId;
    }

    const TString& GetCellId(EEndpoint endpoint) const
    {
        return endpoint == LeaderEndpoint ? LeaderCellId : FollowerCellId;
    }

    bool IsCrossCellLink() const
    {
        return LeaderCellId && FollowerCellId && LeaderCellId != FollowerCellId;
    }

private:
    NProto::TError ResolveRequestedEndpoint(
        const TString& endpoint,
        const TString& localCellId);
};

// A client asks for the status of a link. Look up the leader first and
// fall back to the follower only after the leader volume has been removed.
// A peer sets RequestedEndpoint to read only the selected local volume.
// Restarting the search there could send the request back to the leader.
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
    void SendRequest(const TActorContext& ctx, EEndpoint endpoint);
    void SendLocalRequest(const TActorContext& ctx, EEndpoint endpoint);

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

NProto::TError TRequest::Parse(
    const TString& inputStr,
    const TString& localCellId)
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

    if (input.Has("RequestedEndpoint")) {
        return ResolveRequestedEndpoint(
            input["RequestedEndpoint"].GetString(),
            localCellId);
    }

    return {};
}

NProto::TError TRequest::ResolveRequestedEndpoint(
    const TString& endpoint,
    const TString& localCellId)
{
    if (endpoint != "Leader" && endpoint != "Follower") {
        return MakeError(
            E_ARGUMENT,
            "RequestedEndpoint must be Leader or Follower");
    }
    if (!LeaderCellId || !FollowerCellId) {
        return MakeError(
            E_ARGUMENT,
            "RequestedEndpoint requires LeaderCellId and FollowerCellId");
    }

    // Disk IDs may coincide. Check the selected cell before reading
    // locally so a stale route cannot silently select the other end.
    const auto requested =
        endpoint == "Leader" ? LeaderEndpoint : FollowerEndpoint;
    const auto& requestedCellId = GetCellId(requested);
    if (requestedCellId != localCellId) {
        return MakeError(
            E_REJECTED,
            TStringBuilder()
                << "Link status lookup for cell " << requestedCellId.Quote()
                << " reached cell " << localCellId.Quote());
    }
    RequestedEndpoint = requested;

    return {};
}

////////////////////////////////////////////////////////////////////////////////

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
    auto error = Request.Parse(Input, CellId);
    if (HasError(error)) {
        ReplyAndDie(ctx, std::make_unique<TActionResponse>(error));
        return;
    }

    Become(&TThis::StateWork);
    if (Request.RequestedEndpoint) {
        SendLocalRequest(ctx, *Request.RequestedEndpoint);
        return;
    }

    if (!Request.LeaderCellId) {
        Request.LeaderCellId = CellId;
    }
    if (!Request.FollowerCellId) {
        Request.FollowerCellId = Request.LeaderCellId;
    }

    SendRequest(ctx, LeaderEndpoint);
}

void TGetLinkStatusActionActor::SendRequest(
    const TActorContext& ctx,
    EEndpoint endpoint)
{
    const auto& requestedCellId = Request.GetCellId(endpoint);

    // On a node without a cell ID, keep both reads local unless the
    // request explicitly places the two volumes in different cells.
    if (requestedCellId == CellId || (!CellId && !Request.IsCrossCellLink())) {
        SendLocalRequest(ctx, endpoint);
        return;
    }

    // The peer must read this endpoint once, even if the leader is gone.
    NJson::TJsonValue input;
    input["LeaderDiskId"] = Request.LeaderDiskId;
    input["LeaderCellId"] = Request.LeaderCellId;
    input["FollowerDiskId"] = Request.FollowerDiskId;
    input["FollowerCellId"] = Request.FollowerCellId;
    input["RequestedEndpoint"] =
        endpoint == LeaderEndpoint ? "Leader" : "Follower";

    NProto::TExecuteActionRequest action;
    action.SetAction("getlinkstatus");
    action.SetInput(NJson::WriteJson(input, false));
    NCloud::Send(
        ctx,
        MakeCellProxyServiceId(),
        std::make_unique<TEvCellProxy::TEvExecuteActionRequest>(
            RequestInfo->CallContext,
            requestedCellId,
            std::move(action),
            CellProxyRequestTimeout),
        endpoint);
}

void TGetLinkStatusActionActor::SendLocalRequest(
    const TActorContext& ctx,
    EEndpoint endpoint)
{
    auto request = std::make_unique<TEvVolume::TEvGetLinkStatusRequest>(
        RequestInfo->CallContext);
    request->Record.SetDiskId(Request.GetDiskId(endpoint));
    request->Record.SetLeaderDiskId(Request.LeaderDiskId);
    request->Record.SetLeaderCellId(Request.LeaderCellId);
    request->Record.SetFollowerDiskId(Request.FollowerDiskId);
    request->Record.SetFollowerCellId(Request.FollowerCellId);

    // Keep the -copy alias for same-cell links. Across cells we must
    // address the exact physical volume, regardless of the entry cell.
    if (Request.IsCrossCellLink()) {
        request->Record.MutableHeaders()->SetExactDiskIdMatch(true);
    }

    NCloud::Send(ctx, MakeVolumeProxyServiceId(), std::move(request), endpoint);
}

void TGetLinkStatusActionActor::ReplyAndDie(
    const TActorContext& ctx,
    std::unique_ptr<TActionResponse> response)
{
    LWTRACK(
        ResponseSent_Service,
        RequestInfo->CallContext->LWOrbit,
        "ExecuteAction_getlinkstatus",
        RequestInfo->CallContext->RequestId);
    NCloud::Reply(ctx, *RequestInfo, std::move(response));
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
    const auto& status = ev->Get()->Record;
    auto response = std::make_unique<TActionResponse>();
    if (HasError(status.GetError())) {
        *response->Record.MutableError() = status.GetError();
    } else {
        const auto encoded = google::protobuf::util::MessageToJsonString(
            status,
            response->Record.MutableOutput());
        if (!encoded.ok()) {
            response->Record.ClearOutput();
            *response->Record.MutableError() =
                MakeError(E_FAIL, encoded.ToString());
        }
    }
    HandleResponse(ctx, ev->Cookie, std::move(response));
}

void TGetLinkStatusActionActor::HandleCellProxyResponse(
    const TEvCellProxy::TEvExecuteActionResponse::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();
    auto response = std::make_unique<TActionResponse>(msg->GetError());
    if (!HasError(msg->GetError())) {
        auto error = ValidatePeerStatus(msg->Output);
        if (HasError(error)) {
            *response->Record.MutableError() = std::move(error);
        } else {
            // Keep fields added by newer peers.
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
    // Only the actor handling the original poll may fall back to the follower.
    // A forwarded read must report a missing leader back to that actor.
    // LINK_STATUS_NOT_FOUND is a valid reply from an existing leader.
    if (!Request.RequestedEndpoint && cookie == LeaderEndpoint &&
        IsNotFoundSchemeShardError(response->GetError()))
    {
        SendRequest(ctx, FollowerEndpoint);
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

}   // namespace NCloud::NBlockStore::NStorage
