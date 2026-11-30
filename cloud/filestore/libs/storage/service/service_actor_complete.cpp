#include "service_actor.h"

#include <cloud/filestore/libs/diagnostics/profile_log_events.h>
#include <cloud/filestore/libs/diagnostics/throttler_info_serializer.h>
#include <cloud/filestore/libs/diagnostics/trace_serializer.h>
#include <cloud/filestore/libs/storage/api/tablet.h>
#include <cloud/filestore/libs/storage/api/tablet_proxy.h>
#include <cloud/filestore/libs/storage/core/probes.h>

#include <cloud/storage/core/libs/common/verify.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

using namespace NKikimr;

namespace {

LWTRACE_USING(FILESTORE_STORAGE_PROVIDER);

////////////////////////////////////////////////////////////////////////////////

template <typename TProtoResponse>
void CalculateResponseChecksums(
    const TChecksumCalcInfo::TIovecs& iovecs,
    const TProtoResponse& response,
    ui32 blockSize,
    NProto::TProfileLogRequestInfo& profileLogRequest)
{
    Y_UNUSED(iovecs);
    Y_UNUSED(response);
    Y_UNUSED(blockSize);
    Y_UNUSED(profileLogRequest);
}

void CalculateResponseChecksums(
    const TChecksumCalcInfo::TIovecs& iovecs,
    const NProto::TReadDataResponse& response,
    ui32 blockSize,
    NProto::TProfileLogRequestInfo& profileLogRequest)
{
    CalculateReadDataResponseChecksums(
        iovecs,
        response,
        blockSize,
        profileLogRequest);
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

template<typename TMethod>
bool CompleteRequestImpl(
    const TActorContext& ctx,
    typename TMethod::TResponse::ProtoRecordType& record,
    TInFlightRequest *request,
    TInFlightRequestStorage& requestStorage,
    ui64 requestCookie)
{
    if (record.GetError().GetCode() == E_FS_INVALID_SESSION
            && request->CallContext->ShardId)
    {
        // The shard hasn't got the session yet or has lost it. The service
        // creates the session there and completes the request then, see
        // TStorageServiceActor::HandleInvalidShardSession.
        auto msg = std::make_unique<TEvServicePrivate::TEvInvalidShardSession>(
            record.GetError());
        msg->RequestCookie = requestCookie;
        msg->MakeResponse =
            [] (const NProto::TError& error) -> NActors::IEventBasePtr {
                return std::make_unique<typename TMethod::TResponse>(error);
            };
        NCloud::Send(ctx, MakeStorageServiceId(), std::move(msg));
        return false;
    }

    LOG_DEBUG(ctx, TFileStoreComponents::SERVICE,
        "#%lu completed %s (%s)",
        request->CallContext->RequestId,
        TMethod::Name,
        FormatError(record.GetError()).c_str());

    const auto& checksumCalcInfo = request->GetChecksumCalcInfo();
    if (checksumCalcInfo.BlockChecksumsEnabled) {
        CalculateResponseChecksums(
            checksumCalcInfo.Iovecs,
            record,
            checksumCalcInfo.BlockSize,
            request->AccessProfileLogRequest());
    }

    FinalizeProfileLogRequestInfo(request->AccessProfileLogRequest(), record);
    HandleThrottlerInfo(*request->CallContext, record);

    FILESTORE_TRACK(
        ResponseSent_Service,
        request->CallContext,
        TMethod::Name);

    const auto& error = record.GetError();
    requestStorage.CompleteAndErase(
        ctx.Now(),
        error,
        *request,
        requestCookie);

    return true;
}

template<typename TMethod>
void TStorageServiceActor::CompleteRequest(
    const TActorContext& ctx,
    const typename TMethod::TResponse::TPtr& ev)
{
    auto* msg = ev->Get();

    auto* request = FindInFlightRequest(ev->Cookie);
    if (!request) {
        LOG_CRIT(ctx, TFileStoreComponents::SERVICE,
            "failed to complete %s: invalid cookie (%d)",
            TMethod::Name,
            ev->Cookie);
        return;
    }

    //
    // Copying the contents that we'll need from request before completing it
    // to be able to erase it immediately. Prior to this immediate erase we had
    // async erase in HandleUpdateStats() so this request couldn't be used after
    // completion anyway.
    //

    auto callContext = request->CallContext;
    const auto requestSender = request->Sender;
    const ui64 initialCookie = request->Cookie;

    const bool completed = CompleteRequestImpl<TMethod>(
        ctx,
        msg->Record,
        request,
        *InFlightRequests,
        ev->Cookie);
    if (!completed) {
        return;
    }

    STORAGE_VERIFY_C(
        ev->HasEvent(),
        TWellKnownEntityTypes::FILESYSTEM,
        callContext->FileSystemId,
        "unexpected missing event before forwarding");
    TAutoPtr<IEventHandle> event = new IEventHandle(
        requestSender,
        ev->Sender,
        ev->ReleaseBase().Release(),
        ev->Flags,
        initialCookie,
        nullptr /* forwardOnNondelivery */);

    ctx.Send(event);
}

////////////////////////////////////////////////////////////////////////////////

#define FILESTORE_IMPLEMENT_RESPONSE(name, ns)                                 \
    void TStorageServiceActor::Handle##name(                                   \
        const ns::TEv##name##Response::TPtr& ev,                               \
        const TActorContext& ctx)                                              \
    {                                                                          \
        CompleteRequest<ns::T##name##Method>(ctx, ev);                         \
    }

    FILESTORE_REMOTE_SERVICE(FILESTORE_IMPLEMENT_RESPONSE, TEvService)

#undef FILESTORE_IMPLEMENT_RESPONSE


}   // namespace NCloud::NFileStore::NStorage
