#include "service_actor.h"

#include <cloud/blockstore/libs/kikimr/helpers.h>
#include <cloud/blockstore/libs/storage/api/service.h>
#include <cloud/blockstore/libs/storage/api/volume.h>
#include <cloud/blockstore/libs/storage/api/volume_proxy.h>
#include <cloud/blockstore/libs/storage/core/probes.h>

#include <cloud/storage/core/libs/common/error.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>
#include <contrib/ydb/library/actors/core/hfunc.h>

#include <util/string/builder.h>

#include <google/protobuf/util/json_util.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

LWTRACE_USING(BLOCKSTORE_STORAGE_PROVIDER)

namespace {

////////////////////////////////////////////////////////////////////////////////

class TScanDiskActor final: public TActorBootstrapped<TScanDiskActor>
{
private:
    const TRequestInfoPtr RequestInfo;
    const TString Input;

public:
    TScanDiskActor(TRequestInfoPtr requestInfo, TString input);

    void Bootstrap(const TActorContext& ctx);

private:
    void ReplyAndDie(
        const TActorContext& ctx,
        std::unique_ptr<TEvService::TEvExecuteActionResponse> response);

private:
    STFUNC(StateWork);

    void HandleScanDiskBatchResponse(
        const TEvVolume::TEvScanDiskBatchResponse::TPtr& ev,
        const TActorContext& ctx);
};

////////////////////////////////////////////////////////////////////////////////

TScanDiskActor::TScanDiskActor(TRequestInfoPtr requestInfo, TString input)
    : RequestInfo(std::move(requestInfo))
    , Input(std::move(input))
{}

void TScanDiskActor::Bootstrap(const TActorContext& ctx)
{
    auto request = std::make_unique<TEvVolume::TEvScanDiskBatchRequest>();
    auto& record = request->Record;

    const auto status =
        google::protobuf::util::JsonStringToMessage(Input, &record);
    if (!status.ok()) {
        ReplyAndDie(
            ctx,
            std::make_unique<TEvService::TEvExecuteActionResponse>(MakeError(
                E_ARGUMENT,
                TStringBuilder()
                    << "Failed to parse input as TScanDiskBatchRequest: "
                    << status.ToString())));
        return;
    }

    if (!record.GetDiskId()) {
        ReplyAndDie(
            ctx,
            std::make_unique<TEvService::TEvExecuteActionResponse>(
                MakeError(E_ARGUMENT, "DiskId is required")));
        return;
    }

    // Request headers are set by NBS, not by the caller.
    record.ClearHeaders();
    record.MutableHeaders()->SetExactDiskIdMatch(true);

    Become(&TThis::StateWork);

    NCloud::Send(ctx, MakeVolumeProxyServiceId(), std::move(request));
}

void TScanDiskActor::ReplyAndDie(
    const TActorContext& ctx,
    std::unique_ptr<TEvService::TEvExecuteActionResponse> response)
{
    LWTRACK(
        ResponseSent_Service,
        RequestInfo->CallContext->LWOrbit,
        "ExecuteAction_scandisk",
        RequestInfo->CallContext->RequestId);

    NCloud::Reply(ctx, *RequestInfo, std::move(response));
    Die(ctx);
}

////////////////////////////////////////////////////////////////////////////////

STFUNC(TScanDiskActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvVolume::TEvScanDiskBatchResponse, HandleScanDiskBatchResponse);

        default:
            HandleUnexpectedEvent(
                ev,
                TBlockStoreComponents::SERVICE,
                __PRETTY_FUNCTION__);
            break;
    }
}

void TScanDiskActor::HandleScanDiskBatchResponse(
    const TEvVolume::TEvScanDiskBatchResponse::TPtr& ev,
    const TActorContext& ctx)
{
    auto& record = ev->Get()->Record;
    if (HasError(record.GetError())) {
        ReplyAndDie(
            ctx,
            std::make_unique<TEvService::TEvExecuteActionResponse>(
                record.GetError()));
        return;
    }

    // The action response carries the error, and response headers are
    // internal.
    record.ClearError();
    record.ClearHeaders();

    auto response = std::make_unique<TEvService::TEvExecuteActionResponse>();
    google::protobuf::util::MessageToJsonString(
        record,
        response->Record.MutableOutput());
    ReplyAndDie(ctx, std::move(response));
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TResultOrError<IActorPtr> TServiceActor::CreateScanDiskActionActor(
    TRequestInfoPtr requestInfo,
    TString input)
{
    return {std::make_unique<TScanDiskActor>(
        std::move(requestInfo),
        std::move(input))};
}

}   // namespace NCloud::NBlockStore::NStorage
