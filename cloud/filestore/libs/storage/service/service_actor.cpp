#include "service_actor.h"

#include <cloud/filestore/libs/storage/core/system_counters.h>

#include <cloud/storage/core/libs/diagnostics/stats_fetcher.h>

#include <contrib/ydb/core/base/appdata.h>
#include <contrib/ydb/core/mon/mon.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;
using namespace NKikimr;

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 RequestCookieBit = 63;
constexpr ui32 InitialReadDataActorPoolSize = 100;
constexpr ui32 InitialWriteDataActorPoolSize = 100;

////////////////////////////////////////////////////////////////////////////////

TStorageServiceActor::TStorageServiceActor(
        TStorageConfigPtr storageConfig,
        IRequestStatsRegistryPtr statsRegistry,
        IProfileLogPtr profileLog,
        ITraceSerializerPtr traceSerializer,
        TSystemCountersPtr systemCounters,
        NCloud::NStorage::IStatsFetcherPtr statsFetcher)
    : StorageConfig{std::move(storageConfig)}
    , ProfileLog{std::move(profileLog)}
    , TraceSerializer{std::move(traceSerializer)}
    , SystemCounters(std::move(systemCounters))
    , StatsFetcher(std::move(statsFetcher))
    , State{std::make_unique<TStorageServiceState>()}
    , StatsRegistry{std::move(statsRegistry)}
    , InFlightRequests(MakeIntrusive<TInFlightRequestStorage>(ProfileLog))
    , ReadDataActorPool(ProfileLog, TraceSerializer, InFlightRequests)
    , WriteDataActorPool(ProfileLog, TraceSerializer, InFlightRequests)
{}

TStorageServiceActor::~TStorageServiceActor()
{
}

void TStorageServiceActor::Bootstrap(const TActorContext& ctx)
{
    Become(&TThis::StateWork);

    // Start measuring CPU wait
    if (StatsFetcher) {
        StatsFetcher->GetCpuWait();
        LastCpuWaitTs = ctx.Monotonic();
    }
    LastCpuWaitTs = ctx.Monotonic();
    ServiceState = NProto::SERVICE_STATE_RUNNING;

    if (StorageConfig->GetPermanentReadWriteDataActorsEnabled()) {
        ReadDataActorPool.Initialize(ctx, InitialReadDataActorPoolSize);
        WriteDataActorPool.Initialize(ctx, InitialWriteDataActorPoolSize);
    }

    RegisterPages(ctx);
    RegisterCounters(ctx);
    ScheduleUpdateStats(ctx);
}

void TStorageServiceActor::RegisterPages(const NActors::TActorContext& ctx)
{
    auto* appData = AppData(ctx);
    auto* mon = appData->Mon;
    if (mon) {
        auto* rootPage = mon->RegisterIndexPage("filestore", "FileStore");

        mon->RegisterActorPage(rootPage, "service", "Service",
            false, ctx.ActorSystem(), SelfId());
    }
}

void TStorageServiceActor::RegisterCounters(const NActors::TActorContext& ctx)
{
    auto* appData = AppData(ctx);
    auto& counters = appData->Counters;
    auto rootGroup = counters->GetSubgroup("counters", "filestore");
    auto serverCounters = rootGroup->GetSubgroup("component", "server");

    CpuWaitCounter = serverCounters->GetCounter("CpuWait", false);

    auto serviceCounters = rootGroup->GetSubgroup("component", "service");
    TotalFileSystemCount = serviceCounters->GetCounter("FileSystemCount", false);
    TotalTabletCount = serviceCounters->GetCounter("TabletCount", false);
    InFlightRequestCount =
        serviceCounters->GetCounter("InFlightRequestCount", false);
    CompletedRequestCountWithLogData = serviceCounters->GetCounter(
        "CompletedRequestCountWithLogData",
        true);
    CompletedRequestCountWithError = serviceCounters->GetCounter(
        "CompletedRequestCountWithError",
        true);
    CompletedRequestCountWithoutErrorOrLogData = serviceCounters->GetCounter(
        "CompletedRequestCountWithoutErrorOrLogData",
        true);
    HardLinkFromShardDirToMainTabletNodeCount = serviceCounters->GetCounter(
        "HardLinkFromShardDirToMainTabletNodeCount",
        true);
    WriteDataZeroCounters.CheckedBytes =
        serviceCounters->GetCounter("WriteDataZeroCheckedBytes", true);
    WriteDataZeroCounters.ZeroBlockBytes =
        serviceCounters->GetCounter("WriteDataZeroBlockBytes", true);
    WriteDataZeroCounters.ZeroRequestBytes =
        serviceCounters->GetCounter("WriteDataZeroRequestBytes", true);

    auto hddCounters = serviceCounters->GetSubgroup("type", "hdd");
    HddFileSystemCount = hddCounters->GetCounter("FileSystemCount", false);
    HddTabletCount = hddCounters->GetCounter("TabletCount", false);

    auto ssdCounters = serviceCounters->GetSubgroup("type", "ssd");
    SsdFileSystemCount = ssdCounters->GetCounter("FileSystemCount", false);
    SsdTabletCount = ssdCounters->GetCounter("TabletCount", false);

    ReadDataActorPoolSize =
        serviceCounters->GetCounter("ReadDataActorPoolSize");
    ReadDataActorPoolSize->Set(ReadDataActorPool.GetSize());

    WriteDataActorPoolSize =
        serviceCounters->GetCounter("WriteDataActorPoolSize");
    WriteDataActorPoolSize->Set(WriteDataActorPool.GetSize());
}

void TStorageServiceActor::ScheduleUpdateStats(const NActors::TActorContext& ctx)
{
    ctx.Schedule(
        UpdateStatsInterval,
        new TEvServicePrivate::TEvUpdateStats{});
}

std::pair<ui64, TInFlightRequest*> TStorageServiceActor::CreateInFlightRequest(
    const TRequestInfo& info,
    NProto::EStorageMediaKind media,
    IRequestStatsPtr requestStats,
    TInstant start)
{
    return CreateInFlightRequest(
        info,
        media,
        {} /* checksumCalcInfo */,
        std::move(requestStats),
        start);
}

ui64 TStorageServiceActor::GenerateRequestCookie()
{
    return (++InFlightRequestCounter) | (1LLU << RequestCookieBit);
}

bool TStorageServiceActor::ValidateRequestCookie(ui64 cookie)
{
    return (cookie & (1LLU << RequestCookieBit)) != 0;
}

std::pair<ui64, TInFlightRequest*> TStorageServiceActor::CreateInFlightRequest(
    const TRequestInfo& info,
    NProto::EStorageMediaKind mediaKind,
    TChecksumCalcInfo checksumCalcInfo,
    IRequestStatsPtr requestStats,
    TInstant currentTs)
{
    const ui64 requestCookie = GenerateRequestCookie();
    auto* request = InFlightRequests->Register(
        info.Sender,
        info.Cookie,
        info.CallContext,
        mediaKind,
        std::move(checksumCalcInfo),
        std::move(requestStats),
        currentTs,
        requestCookie);

    return std::make_pair(requestCookie, request);
}

TInFlightRequest* TStorageServiceActor::FindInFlightRequest(ui64 requestCookie)
{
    if (!ValidateRequestCookie(requestCookie)) {
        return nullptr;
    }

    return InFlightRequests->Find(requestCookie);
}

TString TStorageServiceActor::LogTag(
    const TString& fsId,
    const TString& clientId,
    const TString& sessionId,
    ui64 seqNo) const
{
    return TStringBuilder() <<
        "[f:" << fsId << ']' <<
        "[c:" << clientId << ']' <<
        "[s:" << sessionId << ']' <<
        "[n:" << seqNo << ']';
}

////////////////////////////////////////////////////////////////////////////////

bool TStorageServiceActor::HandleRequests(STFUNC_SIG)
{
    switch (ev->GetTypeRewrite()) {
    #define FILESTORE_HANDLE_REQUEST_RESPONSE(name, ns) \
        FILESTORE_HANDLE_REQUEST(name, ns)              \
        FILESTORE_HANDLE_RESPONSE(name, ns)             \

        FILESTORE_REMOTE_SERVICE(FILESTORE_HANDLE_REQUEST_RESPONSE, TEvService)
    #undef FILESTORE_HANDLE_REQUEST_RESPONSE

        HFunc(NMon::TEvHttpInfo, HandleHttpInfo);

        HFunc(TEvService::TEvRegisterLocalFileStoreRequest, HandleRegisterLocalFileStore);
        HFunc(TEvService::TEvUnregisterLocalFileStoreRequest, HandleUnregisterLocalFileStore);
        HFunc(TEvService::TEvUpdateRdmaConnection, HandleUpdateRdmaConnection);

        HFunc(TEvServicePrivate::TEvSessionCreated, HandleSessionCreated);
        HFunc(TEvServicePrivate::TEvSessionDestroyed, HandleSessionDestroyed);
        HFunc(TEvServicePrivate::TEvUpdateStats, HandleUpdateStats);
        HFunc(
            TEvServicePrivate::TEvReleaseReadDataActor,
            HandleReleaseReadDataActor);
        HFunc(
            TEvServicePrivate::TEvReleaseWriteDataActor,
            HandleReleaseWriteDataActor);

        default:
            return false;
    }

    return true;
}

STFUNC(TStorageServiceActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        default:
            if (!HandleRequests(ev)) {
                HandleUnexpectedEvent(
                    ev,
                    TFileStoreComponents::SERVICE,
                    __PRETTY_FUNCTION__);
            }
            break;
    }
}

void TStorageServiceActor::HandleRegisterLocalFileStore(
    const TEvService::TEvRegisterLocalFileStoreRequest::TPtr& ev,
    const TActorContext&)
{
    auto* msg = ev->Get();
    if (State) {
        State->RegisterLocalFileStore(
            msg->FileStoreId,
            msg->TabletId,
            msg->Generation,
            msg->IsShard,
            std::move(msg->Config));
    }
}

void TStorageServiceActor::HandleUnregisterLocalFileStore(
    const TEvService::TEvUnregisterLocalFileStoreRequest::TPtr& ev,
    const TActorContext&)
{
    auto* msg = ev->Get();
    if (State) {
        State->UnregisterLocalFileStore(
            msg->FileStoreId,
            msg->Generation);
    }
}

void TStorageServiceActor::HandleUpdateRdmaConnection(
    const TEvService::TEvUpdateRdmaConnection::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    LOG_INFO(ctx, TFileStoreComponents::SERVICE,
        "[f:%s] RDMA endpoint is %s",
        msg->FileSystemId.c_str(),
        msg->Endpoint ? "set" : "removed");

    if (msg->Endpoint) {
        RdmaEndpoints[msg->FileSystemId] = msg->Endpoint;
    } else {
        RdmaEndpoints.erase(msg->FileSystemId);
    }
}

}   // namespace NCloud::NFileStore::NStorage
