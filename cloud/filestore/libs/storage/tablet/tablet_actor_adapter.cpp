#include "tablet_actor.h"

#include <cloud/storage/core/libs/common/future_helper.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

namespace {

////////////////////////////////////////////////////////////////////////////////

template <typename TMethod>
void UpdateAdapterMetrics(TTabletMetrics& m, ui64 requestBytes, TDuration d)
{
    Y_UNUSED(m, requestBytes, d);
}

#define ADAPTER_METRICS_REQUESTS_PUBLIC(xxx, ...)                              \
    xxx(ReadData,                                       __VA_ARGS__)           \
    xxx(WriteData,                                      __VA_ARGS__)           \
    xxx(GetNodeAttr,                                    __VA_ARGS__)           \
    xxx(CreateHandle,                                   __VA_ARGS__)           \
    xxx(DestroyHandle,                                  __VA_ARGS__)           \
    xxx(CreateNode,                                     __VA_ARGS__)           \
    xxx(UnlinkNode,                                     __VA_ARGS__)           \
    xxx(GetNodeXAttr,                                   __VA_ARGS__)           \
// ADAPTER_METRICS_REQUESTS_PUBLIC

#define DECLARE_UPDATE_ADAPTER_METRICS(name, ns)                               \
template <>                                                                    \
void UpdateAdapterMetrics<ns::T##name##Method>(                                \
    TTabletMetrics& m,                                                         \
    ui64 requestBytes,                                                         \
    TDuration d)                                                               \
{                                                                              \
    m.name.Update(1, requestBytes, d);                                         \
}                                                                              \
// DECLARE_UPDATE_ADAPTER_METRICS

ADAPTER_METRICS_REQUESTS_PUBLIC(DECLARE_UPDATE_ADAPTER_METRICS, TEvService)

#undef DECLARE_UPDATE_ADAPTER_METRICS

////////////////////////////////////////////////////////////////////////////////

template <typename TResponse>
void AugmentResponse(TResponse& responseProto)
{
    Y_UNUSED(responseProto);
}

void AugmentResponse(NProto::TCreateSessionInternalResponse& responseProto)
{
    responseProto.SetAdapterModeEnabled(true);
}

template <typename TMethod>
void OnResponse(
    TActorSystem* actorSystem,
    const TStorageConfig& config,
    const ITraceSerializerPtr& traceSerializer,
    TSystemCounters& systemCounters,
    TTabletMetrics& metrics,
    const TString& fileSystemId,
    const TString& logTag,
    TCallContextPtr callContext,
    TActorId sender,
    ui64 cookie,
    TInstant startedTs,
    ui64 requestBytes,
    typename TMethod::TResponse::ProtoRecordType responseProto)
{
    AugmentResponse(responseProto);
    auto response =
        std::make_unique<typename TMethod::TResponse>(std::move(responseProto));

    bool builtTraceInfo = false;
    NStorage::CompleteResponse<TMethod>(
        config,
        traceSerializer,
        systemCounters,
        fileSystemId,
        true /* isFastShard */,
        metrics,
        response->Record,
        callContext,
        &builtTraceInfo);

    LOG_DEBUG(*actorSystem, TFileStoreComponents::TABLET,
        "%s %s: #%lu completed (%s), trace-info: %d",
        logTag.c_str(),
        TMethod::Name,
        callContext->RequestId,
        FormatError(response->Record.GetError()).c_str(),
        builtTraceInfo);
    LOG_TRACE(*actorSystem, TFileStoreComponents::TABLET,
        "%s %s #%lu response: %s",
        logTag.c_str(),
        TMethod::Name,
        callContext->RequestId,
        TProtoMessagePrinter().ToString(response->Record).c_str());

    actorSystem->Send(sender, response.release(), 0 /* flags */, cookie);

    UpdateAdapterMetrics<TMethod>(
        metrics,
        requestBytes,
        actorSystem->Timestamp() - startedTs);
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

#define FILESTORE_IMPLEMENT_ADAPTER_REQUEST_IN_ACTOR(name, ns)                 \
void TIndexTabletActor::HandleAdapter##name(                                   \
    const ns::TEv##name##Request::TPtr& ev,                                    \
    const NActors::TActorContext& ctx)                                         \
{                                                                              \
    auto* msg = ev->Get();                                                     \
    LOG_TRACE(ctx, TFileStoreComponents::TABLET,                               \
        "%s " Y_STRINGIZE(name) " request %s",                                 \
        LogTag.c_str(),                                                        \
        ProtoMessagePrinter.ToString(msg->Record).c_str());                    \
    using TMethod = ns::T##name##Method;                                       \
    const bool accepted = AcceptRequestNoSession<TMethod>(                     \
        ev,                                                                    \
        ctx,                                                                   \
        [] (const TMethod::TRequest::ProtoRecordType&) {                       \
            return MakeError(S_OK);                                            \
        });                                                                    \
    if (!accepted) {                                                           \
        return;                                                                \
    }                                                                          \
                                                                               \
    auto* actorSystem = ctx.ActorSystem();                                     \
    auto config = Config;                                                      \
    auto traceSerializer = TraceSerializer;                                    \
    auto systemCounters = SystemCounters;                                      \
    auto metrics = Metrics;                                                    \
    auto fileSystemId = GetFileSystemId();                                     \
    auto logTag = LogTag;                                                      \
    auto callContext = msg->CallContext;                                       \
    auto sender = ev->Sender;                                                  \
    ui64 cookie = ev->Cookie;                                                  \
    TInstant startedTs = ctx.Now();                                            \
    const ui64 requestBytes = CalculateByteCount(msg->Record);                 \
    /*                                                                         \
     * The shard must not be captured here: the callback runs inside the       \
     * shard's own fiber (during SetValue), so dropping the last shard         \
     * reference there would run the shard destructor - which joins every      \
     * inflight fiber, including the one executing the callback - inside       \
     * that very fiber. The shard destructor waits for all of its fibers,      \
     * so the callback outliving the actor's reference is safe.                \
     */                                                                        \
    FastShard->name(std::move(msg->Record)).Subscribe(                         \
        [=] (const auto& f) {                                                  \
            OnResponse<TMethod>(                                               \
                actorSystem,                                                   \
                *config,                                                       \
                traceSerializer,                                               \
                *systemCounters,                                               \
                *metrics,                                                      \
                fileSystemId,                                                  \
                logTag,                                                        \
                callContext,                                                   \
                sender,                                                        \
                cookie,                                                        \
                startedTs,                                                     \
                requestBytes,                                                  \
                UnsafeExtractValue(f));                                        \
        });                                                                    \
}                                                                              \
// FILESTORE_IMPLEMENT_ADAPTER_REQUEST_IN_ACTOR

FILESTORE_SERVICE_ADAPTER_REQUESTS(
    FILESTORE_IMPLEMENT_ADAPTER_REQUEST_IN_ACTOR,
    TEvService)
FILESTORE_TABLET_ADAPTER_REQUESTS(
    FILESTORE_IMPLEMENT_ADAPTER_REQUEST_IN_ACTOR,
    TEvIndexTablet)

#undef FILESTORE_IMPLEMENT_ADAPTER_REQUEST_IN_ACTOR

}   // namespace NCloud::NFileStore::NStorage
