#include "session_manager.h"

#include <cloud/blockstore/libs/cells/iface/cell_manager.h>
#include <cloud/blockstore/libs/cells/iface/config.h>
#include <cloud/blockstore/libs/cells/iface/serving_host_observer.h>
#include <cloud/blockstore/libs/client/client.h>
#include <cloud/blockstore/libs/client/config.h>
#include <cloud/blockstore/libs/client/durable.h>
#include <cloud/blockstore/libs/client/session.h>
#include <cloud/blockstore/libs/client/switchable_client.h>
#include <cloud/blockstore/libs/client/switchable_session.h>
#include <cloud/blockstore/libs/client/throttling.h>
#include <cloud/blockstore/libs/common/constants.h>
#include <cloud/blockstore/libs/diagnostics/server_stats.h>
#include <cloud/blockstore/libs/diagnostics/volume_stats.h>
#include <cloud/blockstore/libs/encryption/encryption_client.h>
#include <cloud/blockstore/libs/service/context.h>
#include <cloud/blockstore/libs/service/request_helpers.h>
#include <cloud/blockstore/libs/service/service.h>
#include <cloud/blockstore/libs/service/service_error_transform.h>
#include <cloud/blockstore/libs/service/service_method.h>
#include <cloud/blockstore/libs/service/storage_provider.h>
#include <cloud/blockstore/libs/storage/model/volume_label.h>
#include <cloud/blockstore/libs/validation/validation.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/verify.h>
#include <cloud/storage/core/libs/coroutine/executor.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>
#include <cloud/storage/core/libs/diagnostics/monitoring.h>

#include <contrib/ydb/core/protos/flat_tx_scheme.pb.h>

#include <library/cpp/threading/hot_swap/hot_swap.h>

#include <util/generic/hash.h>
#include <util/string/builder.h>
#include <util/system/mutex.h>

#include <atomic>
#include <utility>

namespace NCloud::NBlockStore::NServer {

using namespace NClient;
using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

enum class ERemoteMountPolicy
{
    None,
    ForceBinding,
    ForceMountAndBinding,
};

////////////////////////////////////////////////////////////////////////////////

enum class ESwitchReason
{
    Redirect,
    Rediscovery,
};

bool IsVolumeNotFound(const NProto::TError& error)
{
    return error.GetCode() == E_NOT_FOUND ||
           error.GetCode() ==
               MAKE_SCHEMESHARD_ERROR(NKikimrScheme::StatusPathDoesNotExist);
}

// A new StartEndpoint gets a fresh identity even when the socket is reused.
// Preserve the original lookup policy across physical session replacements.
struct TEndpointIdentity
{
    TString SocketPath;
    TString LogicalDiskId;
    bool ExactDiskIdMatch;
};

using TEndpointIdentityPtr = std::shared_ptr<const TEndpointIdentity>;

// Each mount has its own registration. An unpublished replacement must never
// attempt recovery through its predecessor and wait for itself.
struct TMountRecovery
{
    const TEndpointIdentityPtr Identity;
    const ui32 BlockSize;
    TString SourceSessionId;
    std::atomic_bool Registered = false;

    TMountRecovery(TEndpointIdentityPtr identity, ui32 blockSize)
        : Identity(std::move(identity))
        , BlockSize(blockSize)
    {}
};

using TMountRecoveryPtr = std::shared_ptr<TMountRecovery>;

class TEndpoint
{
private:
    TExecutor& Executor;
    ISwitchableSessionPtr SwitchableSession;
    const ISessionPtr Session;
    const IBlockStorePtr DataClient;
    const ISwitchableBlockStorePtr SwitchableDataClient;
    const IThrottlerProviderPtr ThrottlerProvider;
    const TString ClientId;
    const TString DiskId;
    NProto::TStartEndpointRequest StartRequest;
    const TString CellId;
    const TMountRecoveryPtr Recovery;

    std::weak_ptr<TSessionSwitchingGuard> SwitchingGuard;
    TString SessionId;
    TString RedirectCellId;

public:
    TEndpoint(
            TExecutor& executor,
            ISwitchableSessionPtr switchableSession,
            ISessionPtr session,
            IBlockStorePtr dataClient,
            ISwitchableBlockStorePtr switchableDataClient,
            IThrottlerProviderPtr throttlerProvider,
            TString clientId,
            TString diskId,
            NProto::TStartEndpointRequest startRequest,
            TString cellId,
            TMountRecoveryPtr recovery)
        : Executor(executor)
        , SwitchableSession(std::move(switchableSession))
        , Session(std::move(session))
        , DataClient(std::move(dataClient))
        , SwitchableDataClient(std::move(switchableDataClient))
        , ThrottlerProvider(std::move(throttlerProvider))
        , ClientId(std::move(clientId))
        , DiskId(std::move(diskId))
        , StartRequest(std::move(startRequest))
        , CellId(std::move(cellId))
        , Recovery(std::move(recovery))
    {}

    NProto::TMountVolumeResponse Start(
        TCallContextPtr callContext,
        NProto::THeaders headers,
        const TString& redirectCellId)
    {
        DataClient->Start();

        headers.SetClientId(ClientId);
        auto future = Session->MountVolume(std::move(callContext), headers);
        const auto& response = Executor.WaitFor(future);

        if (HasError(response)) {
            DataClient->Stop();
        } else {
            SessionId = response.GetSessionId();
            RedirectCellId = redirectCellId;
        }

        return response;
    }

    NProto::TError Stop(TCallContextPtr callContext, NProto::THeaders headers)
    {
        headers.SetClientId(ClientId);
        auto future = Session->UnmountVolume(std::move(callContext), headers);
        const auto& response = Executor.WaitFor(future);

        DataClient->Stop();
        return response.GetError();
    }

    NProto::TError Alter(
        TCallContextPtr callContext,
        NProto::EVolumeAccessMode accessMode,
        NProto::EVolumeMountMode mountMode,
        ui64 mountSeqNumber,
        NProto::THeaders headers)
    {
        headers.SetClientId(ClientId);
        auto future = Session->MountVolume(
            accessMode,
            mountMode,
            mountSeqNumber,
            std::move(callContext),
            headers);
        const auto& response = Executor.WaitFor(future);

        if (!HasError(response)) {
            StartRequest.SetVolumeAccessMode(accessMode);
            StartRequest.SetVolumeMountMode(mountMode);
            StartRequest.SetMountSeqNumber(mountSeqNumber);
        }

        return response.GetError();
    }

    ISessionPtr GetSession() const
    {
        // For consumers, we return the top-level session, which is the
        // SwitchableSession.
        return SwitchableSession;
    }

    TString GetDiskId() const
    {
        return DiskId;
    }

    void MarkRegistered()
    {
        if (Recovery) {
            Recovery->SourceSessionId = SessionId;
            Recovery->Registered = true;
        }
    }

    const TMountRecoveryPtr& GetRecovery() const
    {
        return Recovery;
    }

    // Only wait on a different, already installed session.
    NProto::TMountVolumeResponse WaitForCurrentMount()
    {
        auto future = Session->EnsureVolumeMounted();
        return Executor.WaitFor(future);
    }

    TString GetCellId() const
    {
        return CellId;
    }

    NProto::TClientPerformanceProfile GetPerformanceProfile() const
    {
        return ThrottlerProvider->GetPerformanceProfile(ClientId);
    }

    // Only an explicit redirect pins future metadata requests to a cell.
    const TString& GetRedirectCellId() const
    {
        return RedirectCellId;
    }

    const NProto::THeaders& GetMountHeaders() const
    {
        return StartRequest.GetHeaders();
    }

    NProto::TStartEndpointRequest GetStartRequest() const
    {
        return StartRequest;
    }

    TFuture<void> SwitchSession(TEndpoint& oldEndpoint)
    {
        SwitchableSession = std::move(oldEndpoint.SwitchableSession);

        return SwitchableSession->SwitchSession(
            GetDiskId(),
            SessionId,
            Session,
            SwitchableDataClient);
    }

    // The acquire of the session switching guard must be performed under
    // EndpointLock.
    // If nullptr is returned, then the session switch is already in progress.
    // The caller must keep the guard at all times while the session is being
    // switched.
    [[nodiscard]] TSessionSwitchingGuardPtr AcquireSwitchingGuard()
    {
        if (SwitchingGuard.lock()) {
            // Session switch is already in progress.
            return {};
        }
        auto result = CreateSessionSwitchingGuard(SwitchableDataClient);
        SwitchingGuard = result;
        return result;
    }
};

using TEndpointPtr = std::shared_ptr<TEndpoint>;

struct TMountedEndpoint
{
    TEndpointPtr Endpoint;
    NProto::TVolume Description;
    NProto::TMountVolumeResponse Mount;
};

////////////////////////////////////////////////////////////////////////////////

class TClientBase: public TBlockStoreImpl<TClientBase, IBlockStore>
{
public:
    TClientBase() = default;

    template <typename TMethod>
    TFuture<typename TMethod::TResponse> Execute(
        TCallContextPtr callContext,
        std::shared_ptr<typename TMethod::TRequest> request)
    {
        Y_UNUSED(callContext);
        Y_UNUSED(request);

        return MakeFuture<typename TMethod::TResponse>(TErrorResponse(
            E_NOT_IMPLEMENTED,
            TStringBuilder() << "TClientBase: unsupported request "
                             << TMethod::GetName().Quote()));
    }
};

////////////////////////////////////////////////////////////////////////////////

class TStorageDataClient final
    : public TClientBase
    , public std::enable_shared_from_this<TStorageDataClient>
{
private:
    const IStoragePtr Storage;
    const IBlockStorePtr Service;
    const IServerStatsPtr ServerStats;
    const IVolumeStatsPtr VolumeStats;
    const TString ClientId;
    const TDuration RequestTimeout;
    const ui32 BlockSize;
    const NCells::IServingCellHostObserverPtr CellHostObserver;   // cell mounts
    THotSwap<IVolumeInfoPin> VolumeInfoPin;

public:
    TStorageDataClient(
        IStoragePtr storage,
        IBlockStorePtr service,
        IServerStatsPtr serverStats,
        IVolumeStatsPtr volumeStats,
        TString clientId,
        TDuration requestTimeout,
        ui32 blockSize,
        NCells::IServingCellHostObserverPtr cellHostObserver)
        : Storage(std::move(storage))
        , Service(std::move(service))
        , ServerStats(std::move(serverStats))
        , VolumeStats(std::move(volumeStats))
        , ClientId(std::move(clientId))
        , RequestTimeout(requestTimeout)
        , BlockSize(blockSize)
        , CellHostObserver(std::move(cellHostObserver))
    {}

    ~TStorageDataClient() override
    {
        if (CellHostObserver) {
            CellHostObserver->Detach();
        }
    }

    void Start() override
    {}

    void Stop() override
    {
        UnpinVolumeInfo();
    }

    void PinVolumeInfo(const TString& diskId, const TString& clientId)
    {
        // on every mount, not once: without durable pinning the VolumeInfo can
        // be trimmed and built again by a later mount, losing the host
        if (CellHostObserver) {
            CellHostObserver->Attach(diskId);
        }

        // One-time pinning of the VolumeInfo object until the disk is unmounted
        // or the object is destroyed
        if (VolumeInfoPin.AtomicLoad() != nullptr) {
            return;
        }
        auto pin = VolumeStats->PinVolumeInfo(diskId, clientId);

        VolumeInfoPin.AtomicStore(pin);
    }

    void UnpinVolumeInfo()
    {
        if (CellHostObserver) {
            CellHostObserver->Detach();
        }

        VolumeInfoPin.AtomicStore(nullptr);
    }

    TStorageBuffer AllocateBuffer(size_t bytesCount) override
    {
        return Storage->AllocateBuffer(bytesCount);
    }

#define BLOCKSTORE_IMPLEMENT_METHOD(name, receiver)                            \
    TFuture<NProto::T##name##Response> name(                                   \
        TCallContextPtr callContext,                                           \
        std::shared_ptr<NProto::T##name##Request> request) override            \
    {                                                                          \
        SetBlockSize(*request);                                                \
        PrepareRequestHeaders(*request->MutableHeaders(), *callContext);       \
        return receiver->name(std::move(callContext), std::move(request));     \
    }                                                                          \
// BLOCKSTORE_IMPLEMENT_METHOD

    BLOCKSTORE_IMPLEMENT_METHOD(ReadBlocksLocal, Storage)
    BLOCKSTORE_IMPLEMENT_METHOD(WriteBlocksLocal, Storage)
    BLOCKSTORE_IMPLEMENT_METHOD(ZeroBlocks, Storage)
    BLOCKSTORE_IMPLEMENT_METHOD(ExecuteAction, Service)

#undef BLOCKSTORE_IMPLEMENT_METHOD

    TFuture<NProto::TMountVolumeResponse> MountVolume(
        TCallContextPtr callContext,
        std::shared_ptr<NProto::TMountVolumeRequest> request) override
    {
        const TString instanceId = request->GetInstanceId();
        PrepareRequestHeaders(*request->MutableHeaders(), *callContext);
        auto future = Service->MountVolume(
            std::move(callContext),
            std::move(request));

        return future.Apply(
            [=, weakSelf = weak_from_this()](const auto& f)
            {
                // Notes:
                //  - mount responce and unmount responce can be processed in
                //    any order within different threads
                //  - there is no guaranties that no mount responce shall arrive
                //    and be processed after unmounting or even during or after
                //    TStorageDataClient destroyed

                auto self = weakSelf.lock();
                if (!self) {
                    return f;
                }

                const auto& response = f.GetValue();

                if (!HasError(response) && response.HasVolume()) {
                    self->ServerStats->MountVolume(
                        response.GetVolume(),
                        self->ClientId,
                        instanceId);

                    self->PinVolumeInfo(
                        response.GetVolume().GetDiskId(),
                        self->ClientId);
                }
                return f;
            });
    }

    TFuture<NProto::TUnmountVolumeResponse> UnmountVolume(
        TCallContextPtr callContext,
        std::shared_ptr<NProto::TUnmountVolumeRequest> request) override
    {
        auto diskId = request->GetDiskId();

        PrepareRequestHeaders(*request->MutableHeaders(), *callContext);
        auto future = Service->UnmountVolume(
            std::move(callContext),
            std::move(request));

        return future.Apply(
            [=, weakSelf = weak_from_this()](const auto& f)
            {
                // See Notes in MountVolume()

                auto self = weakSelf.lock();
                if (!self) {
                    // Corresponding VolumeInfo was unpinned when
                    // TStorageDataClient was destroyed
                    return f;
                }

                const auto& response = f.GetValue();

                // Note: top-level endpoint and session deletion performed
                // despite HasError(response)
                if (!HasError(response)) {
                    // Happy-path unmount and VolumeInfo unpin
                    self->UnpinVolumeInfo();
                    self->ServerStats->UnmountVolume(
                        diskId,
                        self->ClientId);
                }
                return f;
            });
    }

private:
    void PrepareRequestHeaders(
        NProto::THeaders& headers,
        const TCallContext& callContext)
    {
        headers.SetClientId(ClientId);

        if (!headers.GetRequestTimeout()) {
            headers.SetRequestTimeout(RequestTimeout.MilliSeconds());
        }

        if (!headers.GetTimestamp()) {
            headers.SetTimestamp(TInstant::Now().MicroSeconds());
        }

        if (!headers.GetRequestId()) {
            headers.SetRequestId(callContext.RequestId);
        }
    }

    template <typename TRequest>
    void SetBlockSize(TRequest& request)
    {
        if constexpr (HasBlockSize<TRequest>) {
            request.BlockSize = BlockSize;
        }
        if constexpr (HasProtoBlockSize<TRequest>) {
            request.SetBlockSize(BlockSize);
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

class TSessionManager final
    : public ISessionManager
    , public ISessionSwitcher
    , public std::enable_shared_from_this<TSessionManager>
{
private:
    const ITimerPtr Timer;
    const ISchedulerPtr Scheduler;
    const ILoggingServicePtr Logging;
    const IMonitoringServicePtr Monitoring;
    const IRequestStatsPtr RequestStats;
    const IVolumeStatsPtr VolumeStats;
    const IServerStatsPtr ServerStats;
    const IBlockStorePtr Service;
    const NCells::ICellManagerPtr CellManager;
    const IStorageProviderPtr StorageProvider;
    const IThrottlerProviderPtr ThrottlerProvider;
    const IEncryptionClientFactoryPtr EncryptionClientFactory;
    const TExecutorPtr Executor;
    const TSessionManagerOptions Options;

    TLog Log;

    TMutex EndpointLock;
    THashMap<TString, TEndpointPtr> Endpoints;

public:
    TSessionManager(
            ITimerPtr timer,
            ISchedulerPtr scheduler,
            ILoggingServicePtr logging,
            IMonitoringServicePtr monitoring,
            IRequestStatsPtr requestStats,
            IVolumeStatsPtr volumeStats,
            IServerStatsPtr serverStats,
            IBlockStorePtr service,
            NCells::ICellManagerPtr cellManager,
            IStorageProviderPtr storageProvider,
            IThrottlerProviderPtr throttlerProvider,
            IEncryptionClientFactoryPtr encryptionClientFactory,
            TExecutorPtr executor,
            TSessionManagerOptions options)
        : Timer(std::move(timer))
        , Scheduler(std::move(scheduler))
        , Logging(std::move(logging))
        , Monitoring(std::move(monitoring))
        , RequestStats(std::move(requestStats))
        , VolumeStats(std::move(volumeStats))
        , ServerStats(std::move(serverStats))
        , Service(std::move(service))
        , CellManager(std::move(cellManager))
        , StorageProvider(std::move(storageProvider))
        , ThrottlerProvider(std::move(throttlerProvider))
        , EncryptionClientFactory(std::move(encryptionClientFactory))
        , Executor(std::move(executor))
        , Options(std::move(options))
    {
        Log = Logging->CreateLog("BLOCKSTORE_SERVER");
    }

    // implementation ISessionManager
    TFuture<TSessionOrError> CreateSession(
        TCallContextPtr callContext,
        const NProto::TStartEndpointRequest& request) override;

    TFuture<NProto::TError> RemoveSession(
        TCallContextPtr callContext,
        const TString& socketPath,
        const NProto::THeaders& headers) override;

    TFuture<NProto::TError> AlterSession(
        TCallContextPtr callContext,
        const TString& socketPath,
        NProto::EVolumeAccessMode accessMode,
        NProto::EVolumeMountMode mountMode,
        ui64 mountSeqNumber,
        const NProto::THeaders& headers) override;

    TFuture<TSessionOrError> GetSession(
        TCallContextPtr callContext,
        const TString& socketPath,
        const NProto::THeaders& headers) override;

    TResultOrError<NProto::TClientPerformanceProfile> GetProfile(
        const TString& socketPath) override;

    // implementation ISessionSwitcher
    void SwitchSession(
        const TSessionLocation& source,
        const TSessionLocation& target) override;

private:
    TSessionOrError CreateSessionImpl(
        TCallContextPtr callContext,
        NProto::TStartEndpointRequest request);

    // Directed lookups need the actual cell name even for local storage.
    TString ResolveCellId(const TString& cellId) const;

    // Follow Describe and Mount redirects before publishing a session.
    TResultOrError<TMountedEndpoint> MountEndpoint(
        TCallContextPtr callContext,
        NProto::TStartEndpointRequest request,
        TSessionLocation redirect,
        const TEndpointIdentityPtr& identity);

    // Recheck the endpoint after discovery, which can suspend the coroutine.
    NProto::TMountVolumeResponse RecoverMount(
        TCallContextPtr callContext,
        const TMountRecoveryPtr& recovery,
        NProto::TMountVolumeResponse original);

    TResultOrError<TSessionLocation> FindPrincipal(
        const TCallContextPtr& callContext,
        const TEndpoint& endpoint,
        const TMountRecovery& recovery);

    NProto::TError RemoveSessionImpl(
        TCallContextPtr callContext,
        const TString& socketPath,
        const NProto::THeaders& headers);

    NProto::TError AlterSessionImpl(
        TCallContextPtr callContext,
        const TString& socketPath,
        NProto::EVolumeAccessMode accessMode,
        NProto::EVolumeMountMode mountMode,
        ui64 mountSeqNumber,
        const NProto::THeaders& headers);

    TSessionOrError GetSessionImpl(
        TCallContextPtr callContext,
        const TString& socketPath,
        const NProto::THeaders& headers);

    NProto::TDescribeVolumeResponse DescribeVolume(
        TCallContextPtr callContext,
        const TString& diskId,
        const NProto::THeaders& headers,
        const TString& targetCellId);

    TResultOrError<TEndpointPtr> CreateEndpoint(
        const NProto::TStartEndpointRequest& request,
        const NProto::TVolume& volume,
        const TString& cellId,
        const TEndpointIdentityPtr& identity);

    TClientAppConfigPtr CreateClientConfig(
        const NProto::TStartEndpointRequest& request) const;

    TClientAppConfigPtr CreateClientConfig(
        const NProto::TStartEndpointRequest& request,
        TString host,
        ui32 port) const;

    TResultOrError<IBlockStorePtr> CreateStorageDataClient(
        const TString& cellId,
        const TClientAppConfigPtr& clientConfig,
        const NProto::TVolume& volume,
        const TString& clientId,
        NProto::EVolumeAccessMode accessMode) const;

    static TSessionConfig CreateSessionConfig(
        const NProto::TStartEndpointRequest& request,
        ERemoteMountPolicy remoteMountPolicy);

    NProto::TMountVolumeResponse SwitchSessionForEndpoint(
        const TString& socketPath,
        TEndpointPtr endpoint,
        const TSessionLocation& target,
        ESwitchReason reason);

    void StopEndpoint(TCallContextPtr callContext, TEndpointPtr oldEndpoint);
    void StopEndpointImpl(
        TCallContextPtr callContext,
        TEndpointPtr oldEndpoint);
};

////////////////////////////////////////////////////////////////////////////////

TFuture<TSessionManager::TSessionOrError> TSessionManager::CreateSession(
    TCallContextPtr callContext,
    const NProto::TStartEndpointRequest& request)
{
    return Executor->Execute(
        [callContext = std::move(callContext), request, this] () mutable
        {
            return CreateSessionImpl(std::move(callContext), request);
        }
    );
}

TSessionManager::TSessionOrError TSessionManager::CreateSessionImpl(
    TCallContextPtr callContext,
    NProto::TStartEndpointRequest request)
{
    const auto socketPath = request.GetUnixSocketPath();
    TEndpointIdentityPtr identity;
    // Preserve the conservative recovery policy for a caller-supplied cell
    // marker. It does not select a destination for the initial lookup.
    if (!request.GetHeaders().GetCellId() && CellManager->Config &&
        CellManager->Config->GetCellsEnabled())
    {
        identity = std::make_shared<TEndpointIdentity>(TEndpointIdentity{
            .SocketPath = socketPath,
            .LogicalDiskId = request.GetDiskId(),
            .ExactDiskIdMatch = request.GetHeaders().GetExactDiskIdMatch()});
    }

    auto [mounted, error] = MountEndpoint(
        std::move(callContext),
        std::move(request),
        {},   // initial discovery
        identity);
    if (HasError(error)) {
        return TErrorResponse(error);
    }

    auto session = mounted.Endpoint->GetSession();
    with_lock (EndpointLock) {
        const auto [it, inserted] =
            Endpoints.emplace(socketPath, std::move(mounted.Endpoint));
        STORAGE_VERIFY(inserted, TWellKnownEntityTypes::ENDPOINT, socketPath);
        it->second->MarkRegistered();
    }

    return TSessionInfo{
        .Volume = std::move(mounted.Description),
        .Session = std::move(session)};
}

TString TSessionManager::ResolveCellId(const TString& cellId) const
{
    if (!cellId && CellManager->Config &&
        CellManager->Config->GetCellsEnabled())
    {
        return CellManager->Config->GetCellId();
    }
    return cellId;
}

TResultOrError<TMountedEndpoint> TSessionManager::MountEndpoint(
    TCallContextPtr callContext,
    NProto::TStartEndpointRequest request,
    TSessionLocation redirect,
    const TEndpointIdentityPtr& identity)
{
    // Bound redirect chains if two stale volumes point at each other.
    constexpr ui32 MaxMountAttempts = 8;
    for (ui32 attempt = 0; attempt < MaxMountAttempts; ++attempt) {
        // Incoming headers describe the caller. Only a principal returned
        // by NBS selects a destination, independently of exact name matching.
        if (redirect.DiskId) {
            request.SetDiskId(redirect.DiskId);
            request.MutableHeaders()->SetExactDiskIdMatch(true);
            redirect.CellId = ResolveCellId(redirect.CellId);
        }

        auto describe = DescribeVolume(
            callContext,
            request.GetDiskId(),
            request.GetHeaders(),
            redirect.CellId);
        if (HasError(describe)) {
            return describe.GetError();
        }

        const auto& volume = describe.GetVolume();
        const auto& cellId = describe.GetCellId();
        if (request.GetHeaders().GetExactDiskIdMatch() &&
            volume.GetDiskId() != request.GetDiskId())
        {
            return MakeError(
                E_REJECTED,
                TStringBuilder() << "Expected physical disk "
                                 << request.GetDiskId().Quote() << ", got "
                                 << volume.GetDiskId().Quote());
        }

        // An empty principal cell means the cell that answered this request.
        auto redirectTo = [&](const NProto::TVolume& info)
        {
            const auto& nextCell = info.GetPrincipalCellId();
            redirect = {
                .DiskId = info.GetPrincipalDiskId(),
                .CellId = nextCell ? nextCell : cellId};
        };

        if (volume.GetPrincipalDiskId()) {
            redirectTo(volume);
            continue;
        }

        // Initial discovery may return the physical copy of a logical disk.
        request.SetDiskId(volume.GetDiskId());
        auto [endpoint, error] =
            CreateEndpoint(request, volume, cellId, identity);
        if (HasError(error)) {
            return error;
        }

        auto mount = endpoint->Start(
            callContext,
            request.GetHeaders(),
            redirect.CellId);
        if (HasError(mount)) {
            return mount.GetError();
        }
        if (!mount.GetVolume().GetPrincipalDiskId()) {
            return TMountedEndpoint{
                .Endpoint = std::move(endpoint),
                .Description = std::move(*describe.MutableVolume()),
                .Mount = std::move(mount)};
        }

        // A handover between Describe and Mount invalidates this session.
        auto stopError = endpoint->Stop(callContext, request.GetHeaders());
        if (HasError(stopError)) {
            return stopError;
        }
        redirectTo(mount.GetVolume());
    }

    return MakeError(
        E_REJECTED,
        TStringBuilder() << "Too many principal redirects for "
                         << request.GetDiskId().Quote());
}

NProto::TDescribeVolumeResponse TSessionManager::DescribeVolume(
    TCallContextPtr callContext,
    const TString& diskId,
    const NProto::THeaders& headers,
    const TString& targetCellId)
{
    if (targetCellId) {
        NProto::TDescribeVolumeRequest request;
        request.SetDiskId(diskId);
        *request.MutableHeaders() = headers;
        auto future = CellManager->DescribeVolumeInCell(
            std::move(callContext),
            targetCellId,
            std::move(request));
        return Executor->WaitFor(future);
    }

    auto cellDescribeFuture = CellManager->DescribeVolume(
        std::move(callContext),
        diskId,
        headers,
        Options.DefaultClientConfig);

    return Executor->WaitFor(cellDescribeFuture);
}

TFuture<NProto::TError> TSessionManager::RemoveSession(
    TCallContextPtr callContext,
    const TString& socketPath,
    const NProto::THeaders& headers)
{
    return Executor->Execute(
        [this, callContext = std::move(callContext), socketPath, headers] () mutable
        {
            return RemoveSessionImpl(std::move(callContext), socketPath, headers);
        }
    );
}

NProto::TError TSessionManager::RemoveSessionImpl(
    TCallContextPtr callContext,
    const TString& socketPath,
    const NProto::THeaders& headers)
{
    TEndpointPtr endpoint;

    with_lock (EndpointLock) {
        auto it = Endpoints.find(socketPath);
        STORAGE_VERIFY(
            it != Endpoints.end(),
            TWellKnownEntityTypes::ENDPOINT,
            socketPath);
        endpoint = std::move(it->second);
        Endpoints.erase(it);
    }

    auto error = endpoint->Stop(std::move(callContext), headers);

    endpoint.reset();
    ThrottlerProvider->Clean();

    return error;
}

TFuture<NProto::TError> TSessionManager::AlterSession(
    TCallContextPtr callContext,
    const TString& socketPath,
    NProto::EVolumeAccessMode accessMode,
    NProto::EVolumeMountMode mountMode,
    ui64 mountSeqNumber,
    const NProto::THeaders& headers)
{
    return Executor->Execute(
        [this,
         callContext = std::move(callContext),
         socketPath,
         accessMode,
         mountMode,
         mountSeqNumber,
         headers] () mutable
        {
            return AlterSessionImpl(
                std::move(callContext),
                socketPath,
                accessMode,
                mountMode,
                mountSeqNumber,
                headers);
        }
    );
}

NProto::TError TSessionManager::AlterSessionImpl(
    TCallContextPtr callContext,
    const TString& socketPath,
    NProto::EVolumeAccessMode accessMode,
    NProto::EVolumeMountMode mountMode,
    ui64 mountSeqNumber,
    const NProto::THeaders& headers)
{
    TEndpointPtr endpoint;

    with_lock (EndpointLock) {
        auto it = Endpoints.find(socketPath);
        if (it == Endpoints.end()) {
            return TErrorResponse(
                E_INVALID_STATE,
                TStringBuilder()
                    << "endpoint " << socketPath.Quote()
                    << " hasn't been started");
        }
        endpoint = it->second;
    }

    return endpoint->Alter(
        std::move(callContext),
        accessMode,
        endpoint->GetCellId() && Options.TemporaryServer
            ? NProto::VOLUME_MOUNT_REMOTE
            : mountMode,
        mountSeqNumber,
        headers);
}

TFuture<TSessionManager::TSessionOrError> TSessionManager::GetSession(
    TCallContextPtr callContext,
    const TString& socketPath,
    const NProto::THeaders& headers)
{
    return Executor->Execute(
        [this, callContext = std::move(callContext), socketPath, headers] () mutable
        {
            return GetSessionImpl(
                std::move(callContext),
                socketPath,
                headers);
        }
    );
}

TSessionManager::TSessionOrError TSessionManager::GetSessionImpl(
    TCallContextPtr callContext,
    const TString& socketPath,
    const NProto::THeaders& headers)
{
    TEndpointPtr endpoint;

    with_lock (EndpointLock) {
        auto it = Endpoints.find(socketPath);
        if (it == Endpoints.end()) {
            return TErrorResponse(
                E_INVALID_STATE,
                TStringBuilder()
                    << "endpoint " << socketPath.Quote()
                    << " hasn't been started");
        }
        endpoint = it->second;
    }

    // Query the address selected at mount, even with empty caller headers.
    auto lookup = headers;
    const auto& route = endpoint->GetMountHeaders();
    if (route.GetExactDiskIdMatch()) {
        lookup.SetExactDiskIdMatch(true);
    }
    auto describeResponse = DescribeVolume(
        std::move(callContext),
        endpoint->GetDiskId(),
        lookup,
        endpoint->GetRedirectCellId());
    if (HasError(describeResponse)) {
        return TErrorResponse(describeResponse.GetError());
    }

    // A concurrent switch moves the session out of the old endpoint.
    // Always return metadata and a session from the same mount.
    ISessionPtr session;
    with_lock (EndpointLock) {
        auto it = Endpoints.find(socketPath);
        if (it == Endpoints.end() || it->second != endpoint) {
            return TErrorResponse(E_REJECTED, "Endpoint changed during lookup");
        }
        session = endpoint->GetSession();
    }
    return TSessionInfo{
        .Volume = std::move(*describeResponse.MutableVolume()),
        .Session = std::move(session)};
}

TResultOrError<NProto::TClientPerformanceProfile> TSessionManager::GetProfile(
    const TString& socketPath)
{
    TEndpointPtr endpoint;

    with_lock (EndpointLock) {
        auto it = Endpoints.find(socketPath);
        if (it == Endpoints.end()) {
            return TErrorResponse(
                E_INVALID_STATE,
                TStringBuilder()
                    << "endpoint " << socketPath.Quote()
                    << " hasn't been started");
        }
        endpoint = it->second;
    }

    return endpoint->GetPerformanceProfile();
}

// Unlike normal discovery, recovery must rule out a second published copy.
// Confirm aliases using the original endpoint's lookup policy.
TResultOrError<TSessionLocation> TSessionManager::FindPrincipal(
    const TCallContextPtr& callContext,
    const TEndpoint& endpoint,
    const TMountRecovery& recovery)
{
    using NCells::ECellDescribeStatus;

    const auto& identity = *recovery.Identity;
    const auto timeout =
        CreateClientConfig(endpoint.GetStartRequest())->GetRequestTimeout();
    auto [locations, error] = Executor->ResultOrError(
        CellManager->SearchVolume(identity.LogicalDiskId, timeout));
    if (HasError(error)) {
        return error;
    }

    auto headers = endpoint.GetMountHeaders();
    headers.SetExactDiskIdMatch(identity.ExactDiskIdMatch);
    TSessionLocation principal;
    bool pending = false;
    for (const auto& location: locations) {
        switch (location.Status) {
            case ECellDescribeStatus::NotFound:
                continue;
            case ECellDescribeStatus::MigrationDestination:
                pending = true;
                continue;
            case ECellDescribeStatus::Failed:
            case ECellDescribeStatus::Unavailable:
                return MakeError(
                    E_REJECTED,
                    TStringBuilder() << "Incomplete discovery for disk "
                                     << identity.LogicalDiskId.Quote());
            case ECellDescribeStatus::Found:
                break;
        }

        const auto cell =
            location.CellId.GetOrElse(CellManager->Config->GetCellId());
        if (!cell) {
            return MakeError(E_REJECTED, "Missing principal cell");
        }
        auto describe = DescribeVolume(
            callContext,
            identity.LogicalDiskId,
            headers,
            cell);
        if (IsVolumeNotFound(describe.GetError())) {
            // Search may have found only an alias of an exact disk name.
            continue;
        }
        if (HasError(describe)) {
            return describe.GetError();
        }

        const auto& volume = describe.GetVolume();
        if (volume.GetPrincipalDiskId() ||
            volume.GetTags().contains(SourceDiskIdTagName))
        {
            return MakeError(E_REJECTED, "Principal changed during discovery");
        }
        if (volume.GetDiskId() != identity.LogicalDiskId &&
            (identity.ExactDiskIdMatch ||
             volume.GetDiskId() != NStorage::GetSecondaryDiskId(
                 identity.LogicalDiskId)))
        {
            return MakeError(E_REJECTED, "Unexpected principal disk id");
        }
        if (principal.DiskId) {
            return MakeError(
                E_REJECTED,
                TStringBuilder() << "Multiple principals for disk "
                                 << identity.LogicalDiskId.Quote() << " in "
                                 << principal.CellId.Quote() << " and "
                                 << cell.Quote());
        }
        if (volume.GetBlockSize() != recovery.BlockSize) {
            return MakeError(E_INVALID_STATE, "Principal block size changed");
        }
        principal = {volume.GetDiskId(), cell};
    }

    if (!principal.DiskId) {
        return pending
            ? MakeError(E_REJECTED, "Principal is not published yet")
            : MakeError(E_NOT_FOUND);
    }

    // Seeing the same physical address after NotFound may mean disk recreation.
    const auto previousCell = ResolveCellId(endpoint.GetCellId());
    if (principal.CellId == previousCell &&
        principal.DiskId == endpoint.GetDiskId())
    {
        return MakeError(E_NOT_FOUND);
    }
    return principal;
}

NProto::TMountVolumeResponse TSessionManager::RecoverMount(
    TCallContextPtr callContext,
    const TMountRecoveryPtr& recovery,
    NProto::TMountVolumeResponse original)
{
    const auto& socketPath = recovery->Identity->SocketPath;
    // EndpointLock protects both the socket map and its switching guards.
    auto findCurrent = [&]() -> TEndpointPtr
    {
        auto it = Endpoints.find(socketPath);
        if (it == Endpoints.end()) {
            return {};
        }
        const auto& current = it->second->GetRecovery();
        if (!current || current->Identity != recovery->Identity) {
            return {};
        }
        return it->second;
    };

    TEndpointPtr endpoint;
    with_lock (EndpointLock) {
        endpoint = findCurrent();
    }
    if (!endpoint) {
        return original;
    }

    // Never wait on the session that issued this remount.
    if (endpoint->GetRecovery() != recovery) {
        return endpoint->WaitForCurrentMount();
    }

    auto [target, error] = FindPrincipal(callContext, *endpoint, *recovery);
    if (IsVolumeNotFound(error)) {
        return original;
    }
    if (HasError(error)) {
        return TErrorResponse(error);
    }

    TEndpointPtr current;
    TSessionSwitchingGuardPtr guard;
    with_lock (EndpointLock) {
        current = findCurrent();
        if (current == endpoint) {
            guard = endpoint->AcquireSwitchingGuard();
        }
    }
    if (!current) {
        return original;
    }
    if (current != endpoint) {
        return current->WaitForCurrentMount();
    }
    if (!guard) {
        return TErrorResponse(E_REJECTED, "Session switching is in progress");
    }

    auto mounted = SwitchSessionForEndpoint(
        socketPath,
        endpoint,
        target,
        ESwitchReason::Rediscovery);
    if (IsVolumeNotFound(mounted.GetError())) {
        return TErrorResponse(E_REJECTED, "Principal changed during recovery");
    }
    return mounted;
}

void TSessionManager::SwitchSession(
    const TSessionLocation& source,
    const TSessionLocation& target)
{
    with_lock (EndpointLock) {
        for (const auto& [socketPath, endpoint]: Endpoints) {
            // Different cells may serve independent disks with the same id.
            if (endpoint->GetDiskId() != source.DiskId ||
                endpoint->GetCellId() != source.CellId)
            {
                continue;
            }

            auto guard = endpoint->AcquireSwitchingGuard();
            if (!guard) {
                continue;
            }

            Executor->Execute(
                [socketPath = socketPath,
                 endpoint = endpoint,
                 guard = std::move(guard),
                 target,
                 weakSelf = weak_from_this()]() mutable
                {
                    if (auto self = weakSelf.lock()) {
                        self->SwitchSessionForEndpoint(
                            socketPath,
                            std::move(endpoint),
                            target,
                            ESwitchReason::Redirect);
                    }
                    guard.reset();
                });
        }
    }
}

TResultOrError<IBlockStorePtr> TSessionManager::CreateStorageDataClient(
    const TString& cellId,
    const TClientAppConfigPtr& clientConfig,
    const NProto::TVolume& volume,
    const TString& clientId,
    NProto::EVolumeAccessMode accessMode) const
{
    auto service = Service;
    IStoragePtr storage;
    NCells::IServingCellHostObserverPtr cellHostObserver;

    if (!cellId.empty()) {
        cellHostObserver =
            NCells::CreateServingCellHostObserver(VolumeStats, cellId, clientId);

        auto future = CellManager->CreateConnection(
            cellId,
            {},   // any live configured host
            cellHostObserver);

        const auto& result = Executor->WaitFor(future);
        if (HasError(result)) {
            return result.GetError();
        }

        auto connection = result.GetResult();
        service = connection->GetService();
        storage = connection->GetStorage();
    } else {
        auto future =
            StorageProvider->CreateStorage(volume, clientId, accessMode);

        storage = Executor->ResultOrError(future).GetResult();
    }

    return {std::make_shared<TStorageDataClient>(
        std::move(storage),
        std::move(service),
        ServerStats,
        VolumeStats,
        clientId,
        clientConfig->GetRequestTimeout(),
        volume.GetBlockSize(),
        std::move(cellHostObserver))};
}

TResultOrError<TEndpointPtr> TSessionManager::CreateEndpoint(
    const NProto::TStartEndpointRequest& request,
    const NProto::TVolume& volume,
    const TString& cellId,
    const TEndpointIdentityPtr& identity)
{
    const auto& clientId = request.GetClientId();
    auto accessMode = request.GetVolumeAccessMode();

    auto clientConfig = CreateClientConfig(request);

    auto [client, error] = CreateStorageDataClient(
        cellId,
        clientConfig,
        volume,
        clientId,
        accessMode);

    if (HasError(error)) {
        return error;
    }

    TMountRecoveryPtr recovery;
    TMountVolumeRecoveryHandler recover;
    if (identity) {
        recovery = std::make_shared<TMountRecovery>(
            identity,
            volume.GetBlockSize());
        recover = [weakSelf = weak_from_this(), recovery](
                      TCallContextPtr context,
                      NProto::TMountVolumeResponse response)
        {
            auto self = weakSelf.lock();
            if (!self || !recovery->Registered ||
                !IsVolumeNotFound(response.GetError()))
            {
                return MakeFuture(std::move(response));
            }

            return self->Executor->Execute(
                [weakSelf,
                 recovery,
                 context = std::move(context),
                 response = std::move(response)]() mutable
                {
                    if (auto manager = weakSelf.lock()) {
                        auto result = manager->RecoverMount(
                            std::move(context),
                            recovery,
                            std::move(response));
                        if (!HasError(result)) {
                            // The retiring session uses this reply to drain
                            // pending I/O. SwitchableClient supplies the new
                            // session id for I/O. Unmount still targets the
                            // original volume.
                            result.SetSessionId(recovery->SourceSessionId);
                            result.SetInactiveClientsTimeout(0);
                        }
                        return result;
                    }
                    return std::move(response);
                });
        };
    }

    auto switchableClient = CreateSwitchableClient(
        Logging,
        weak_from_this(),
        volume.GetDiskId(),
        std::move(client),
        cellId,
        std::move(recover));
    client = switchableClient;

    if (Options.TemporaryServer) {
        client = CreateErrorTransformService(
            std::move(client),
            {{ EErrorKind::ErrorFatal, E_REJECTED }});
    }

    if (Options.EnableDataIntegrityClient ||
        FindPtr(
            Options.MediaKindsToValidateDataIntegrity,
            volume.GetStorageMediaKind()) != nullptr)
    {
        client = CreateDataIntegrityClient(
            Logging,
            Monitoring,
            std::move(client),
            volume);
    }

    auto retryPolicy =
        CreateRetryPolicy(clientConfig, volume.GetStorageMediaKind());

    if (!Options.DisableDurableClient
            && (volume.GetStorageMediaKind() != NProto::STORAGE_MEDIA_SSD_LOCAL
                || !clientConfig->GetLocalNonreplDisableDurableClient()))
    {
        client = CreateDurableClient(
            clientConfig,
            std::move(client),
            std::move(retryPolicy),
            Logging,
            Timer,
            Scheduler,
            RequestStats,
            VolumeStats);
    } else {
        STORAGE_WARN("disable durable client for " << volume.GetDiskId().Quote());
    }

    auto encryptionFuture = EncryptionClientFactory->CreateEncryptionClient(
        std::move(client),
        request.GetEncryptionSpec(),
        NStorage::GetLogicalDiskId(request.GetDiskId()));

    const auto& clientOrError = Executor->WaitFor(encryptionFuture);
    if (HasError(clientOrError)) {
        return clientOrError.GetError();
    }
    client = clientOrError.GetResult();

    if (!Options.DisableClientThrottler) {
        auto throttler = ThrottlerProvider->GetThrottler(
            clientConfig->GetClientConfig(),
            request.GetClientProfile(),
            request.GetClientPerformanceProfile());

        if (throttler) {
            client =
                CreateThrottlingClient(std::move(client), std::move(throttler));
        }
    }

    if (Options.StrictContractValidation &&
        // switching fast path to slow path during migration might lead to
        // validation false positives
        !volume.GetTags().contains(UseFastPathTagName))
    {
        client = CreateValidationClient(
            Logging,
            Monitoring,
            std::move(client),
            CreateCrcDigestCalculator());
    }

    auto remoteMountPolicy = ERemoteMountPolicy::None;
    if (!cellId.empty()) {
        remoteMountPolicy = Options.TemporaryServer
            ? ERemoteMountPolicy::ForceMountAndBinding
            : ERemoteMountPolicy::ForceBinding;
    }

    auto session = NClient::CreateSession(
        Timer,
        Scheduler,
        Logging,
        RequestStats,
        VolumeStats,
        client,
        std::move(clientConfig),
        CreateSessionConfig(request, remoteMountPolicy));

    auto switchableSession = CreateSwitchableSession(
        Logging,
        Scheduler,
        volume.GetDiskId(),
        session,
        switchableClient);

    return std::make_shared<TEndpoint>(
        *Executor,
        std::move(switchableSession),
        std::move(session),
        std::move(client),
        std::move(switchableClient),
        ThrottlerProvider,
        clientId,
        volume.GetDiskId(),
        request,
        cellId,
        std::move(recovery));
}

TClientAppConfigPtr TSessionManager::CreateClientConfig(
    const NProto::TStartEndpointRequest& request,
    TString host,
    ui32 port) const
{
    NProto::TClientAppConfig clientAppConfig;
    auto& config = *clientAppConfig.MutableClientConfig();

    config = Options.DefaultClientConfig;
    config.SetClientId(request.GetClientId());
    config.SetInstanceId(request.GetInstanceId());
    config.SetHost(host);
    config.SetPort(port);

    return std::make_shared<TClientAppConfig>(std::move(clientAppConfig));
}

TClientAppConfigPtr TSessionManager::CreateClientConfig(
    const NProto::TStartEndpointRequest& request) const
{
    NProto::TClientAppConfig clientAppConfig;
    auto& config = *clientAppConfig.MutableClientConfig();

    config = Options.DefaultClientConfig;
    config.SetClientId(request.GetClientId());
    config.SetInstanceId(request.GetInstanceId());

    return std::make_shared<TClientAppConfig>(std::move(clientAppConfig));
}

// static
TSessionConfig TSessionManager::CreateSessionConfig(
    const NProto::TStartEndpointRequest& request,
    ERemoteMountPolicy remoteMountPolicy)
{
    TSessionConfig config;
    config.DiskId = request.GetDiskId();
    config.InstanceId = request.GetInstanceId();
    config.AccessMode = request.GetVolumeAccessMode();
    config.MountMode =
        remoteMountPolicy == ERemoteMountPolicy::ForceMountAndBinding
            ? NProto::VOLUME_MOUNT_REMOTE
            : request.GetVolumeMountMode();
    config.ForceRemoteBinding =
        remoteMountPolicy != ERemoteMountPolicy::None;
    config.MountFlags = request.GetMountFlags();
    config.IpcType = request.GetIpcType();
    config.ClientVersionInfo = request.GetClientVersionInfo();
    config.MountSeqNumber = request.GetMountSeqNumber();
    // A replacement session stays bound to the named physical volume on
    // remount, even when the caller provides no routing headers.
    config.ExactDiskIdMatch = request.GetHeaders().GetExactDiskIdMatch();
    return config;
}

NProto::TMountVolumeResponse TSessionManager::SwitchSessionForEndpoint(
    const TString& socketPath,
    TEndpointPtr endpoint,
    const TSessionLocation& target,
    ESwitchReason reason)
{
    STORAGE_INFO(
        "Switching endpoint " << socketPath.Quote() << " from "
                              << endpoint->GetCellId() << "/"
                              << endpoint->GetDiskId() << " to "
                              << target.CellId << "/" << target.DiskId);

    auto callContext = MakeIntrusive<TCallContext>(CreateRequestId());
    auto request = endpoint->GetStartRequest();
    const auto& recovery = endpoint->GetRecovery();
    auto [mounted, error] = MountEndpoint(
        callContext,
        std::move(request),
        target,
        recovery ? recovery->Identity : nullptr);
    if (HasError(error)) {
        STORAGE_WARN(
            "Cannot switch endpoint " << socketPath.Quote() << ": "
                                      << FormatError(error));
        return TErrorResponse(error);
    }

    auto& replacement = mounted.Endpoint;
    if (reason == ESwitchReason::Rediscovery) {
        // Discovery can go stale between the exact Describe and Mount.
        const auto& volume = mounted.Mount.GetVolume();
        const auto cell = ResolveCellId(replacement->GetCellId());
        if (cell != target.CellId || volume.GetDiskId() != target.DiskId ||
            volume.GetTags().contains(SourceDiskIdTagName) ||
            volume.GetBlockSize() != recovery->BlockSize)
        {
            replacement->Stop(callContext, replacement->GetMountHeaders());
            return TErrorResponse(
                E_REJECTED,
                "Principal changed while mounting the recovered endpoint");
        }
    }

    // A concurrent Stop or Start can reuse the same socket while Mount waits.
    TFuture<void> switched;
    with_lock (EndpointLock) {
        auto it = Endpoints.find(socketPath);
        if (it != Endpoints.end() && it->second == endpoint) {
            it->second = replacement;
            replacement->MarkRegistered();
            switched = replacement->SwitchSession(*endpoint);
        }
    }
    if (!switched.Initialized()) {
        replacement->Stop(
            callContext,
            replacement->GetMountHeaders());
        return TErrorResponse(E_CANCELLED, "Endpoint changed during switching");
    }

    // A ready future may run the callback inline. Subscribe outside the lock.
    switched.Subscribe(
        [callContext = std::move(callContext),
         oldEndpoint = std::move(endpoint),
         weakSelf = weak_from_this()](const TFuture<void>&) mutable
        {
            if (auto self = weakSelf.lock()) {
                self->StopEndpoint(
                    std::move(callContext),
                    std::move(oldEndpoint));
            }
        });

    ThrottlerProvider->Clean();
    return std::move(mounted.Mount);
}

void TSessionManager::StopEndpoint(
    TCallContextPtr callContext,
    TEndpointPtr oldEndpoint)
{
    Executor->Execute(
        [callContext = std::move(callContext),
         oldEndpoint = std::move(oldEndpoint),
         weakSelf = weak_from_this()]()
        {
            if (auto self = weakSelf.lock()) {
                self->StopEndpointImpl(callContext, oldEndpoint);
            }
        });
}

void TSessionManager::StopEndpointImpl(
    TCallContextPtr callContext,
    TEndpointPtr oldEndpoint)
{
    auto error = oldEndpoint->Stop(
        std::move(callContext),
        oldEndpoint->GetMountHeaders());

    if (HasError(error)) {
        STORAGE_WARN(
            "Stop old endpoint for " << oldEndpoint->GetDiskId().Quote()
                                     << "error :" << FormatError(error));
    } else {
        STORAGE_INFO(
            "Stop old endpoint for " << oldEndpoint->GetDiskId().Quote()
                                     << " success");
    }
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

ISessionManagerPtr CreateSessionManager(
    ITimerPtr timer,
    ISchedulerPtr scheduler,
    ILoggingServicePtr logging,
    IMonitoringServicePtr monitoring,
    IRequestStatsPtr requestStats,
    IVolumeStatsPtr volumeStats,
    IServerStatsPtr serverStats,
    IBlockStorePtr service,
    NCells::ICellManagerPtr cellManager,
    IStorageProviderPtr storageProvider,
    IEncryptionClientFactoryPtr encryptionClientFactory,
    TExecutorPtr executor,
    TSessionManagerOptions options)
{
    auto throttlerProvider = CreateThrottlerProvider(
        options.HostProfile,
        logging,
        timer,
        scheduler,
        monitoring->GetCounters()->GetSubgroup("counters", "blockstore"),
        requestStats,
        volumeStats);

    return std::make_shared<TSessionManager>(
        std::move(timer),
        std::move(scheduler),
        std::move(logging),
        std::move(monitoring),
        std::move(requestStats),
        std::move(volumeStats),
        std::move(serverStats),
        std::move(service),
        std::move(cellManager),
        std::move(storageProvider),
        std::move(throttlerProvider),
        std::move(encryptionClientFactory),
        std::move(executor),
        std::move(options));
}

}   // namespace NCloud::NBlockStore::NServer
