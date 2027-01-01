#include "describe_volume.h"

#include <cloud/blockstore/libs/cells/iface/config.h>
#include <cloud/blockstore/libs/client/config.h>
#include <cloud/blockstore/libs/common/constants.h>
#include <cloud/blockstore/libs/common/volume_error.h>
#include <cloud/blockstore/libs/diagnostics/critical_events.h>
#include <cloud/blockstore/libs/diagnostics/server_stats.h>
#include <cloud/blockstore/libs/diagnostics/volume_stats.h>
#include <cloud/blockstore/libs/service/context.h>
#include <cloud/blockstore/libs/service/request_helpers.h>
#include <cloud/blockstore/libs/service/service.h>
#include <cloud/blockstore/libs/storage/model/volume_label.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/scheduler.h>

#include <util/system/spinlock.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>

#include <util/datetime/base.h>
#include <util/generic/algorithm.h>
#include <util/generic/yexception.h>
#include <util/system/hostname.h>

namespace NCloud::NBlockStore::NCells {

using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

const TString LocalDescribeLabel{"local"};

void PrepareCellHeaders(NProto::THeaders& headers, const TString& cellId)
{
    if (cellId) {
        headers.ClearInternal();
        headers.SetCellId(cellId);
    } else {
        headers.SetCellId(LocalDescribeLabel);
    }
}

////////////////////////////////////////////////////////////////////////////////

struct TCellHostInfo
{
    TString Fqdn;
    IBlockStorePtr Client;
};

// Each host records its final lookup failure so the retry decision
// does not depend on which host responds last.
enum class EDescribeFailure : ui8
{
    NonRetriable,
    RetriableInitial,
    RetriableFollowUp,
};

struct TCellInfo
{
    const TString CellId;
    TVector<TCellHostInfo> Hosts;

    TVector<EDescribeFailure> DescribeResults;

    TCellInfo(
            TString cellId,
            ui32 clientCount)
        : CellId(std::move(cellId))
        , DescribeResults(clientCount)
    {
        Hosts.reserve(clientCount);
    }
};

bool ShouldRetryCellLookup(const TCellInfo& cell)
{
    bool allRetriable = true;
    for (const auto failure: cell.DescribeResults) {
        // A follow-up means this host saw the follower. A stale NotFound
        // from another host must not override a temporary failure here.
        if (failure == EDescribeFailure::RetriableFollowUp) {
            return true;
        }
        if (failure == EDescribeFailure::NonRetriable) {
            allRetriable = false;
        }
    }
    return allRetriable;
}

////////////////////////////////////////////////////////////////////////////////

// During a cross-cell migration the destination copy also answers a describe;
// it carries the source disk id tag and is not the volume a client should use.
bool IsMigrationDestinationResponse(
    const NProto::TDescribeVolumeResponse& response)
{
    return !HasError(response) &&
           response.GetVolume().GetTags().contains(SourceDiskIdTagName);
}

bool IsMoreAuthoritative(
    ECellDescribeStatus candidate,
    ECellDescribeStatus current)
{
    // ECellDescribeStatus is declared from the most to the least authoritative
    return candidate < current;
}

ECellDescribeStatus ClassifyResponse(
    const NProto::TDescribeVolumeResponse& response)
{
    if (IsMigrationDestinationResponse(response)) {
        return ECellDescribeStatus::MigrationDestination;
    }
    if (!HasError(response)) {
        return ECellDescribeStatus::Found;
    }

    if (NStorage::IsVolumeNotFoundError(response.GetError())) {
        return ECellDescribeStatus::NotFound;
    }
    return ECellDescribeStatus::Failed;
}

////////////////////////////////////////////////////////////////////////////////

struct TMultiCellDescribeHandler;

// Follow-up lookups stay on the host that found the follower.
// See doc/blockstore/endpoints/restore-during-copy.md for the lookup diagram.
class TDescribeResponseHandler
    : public std::enable_shared_from_this<TDescribeResponseHandler>
{
    const std::weak_ptr<TMultiCellDescribeHandler> Owner;
    const TCellHostInfo HostInfo;
    const ui32 CellResultIndex;
    TCellInfo& Cell;
    NProto::TDescribeVolumeRequest Request;
    TLog Log;

    // True when describing the source volume referenced by the
    // source-disk-id tag of the initially requested volume.
    bool IsFollowingSourceDiskIdTag = false;

    NProto::TError UnexpectedError;

public:
    TDescribeResponseHandler(
        TLog log,
        std::weak_ptr<TMultiCellDescribeHandler> owner,
        TCellHostInfo hostInfo,
        ui32 cellResultIndex,
        TCellInfo& cell,
        NProto::TDescribeVolumeRequest request);

    void Start();

    const NProto::TError& GetUnexpectedError() const
    {
        return UnexpectedError;
    }

private:
    bool ShouldDescribeCopySource(
        const NProto::TVolume& volume,
        const TString& sourceId) const;

    bool ShouldRejectFollowUpResponse(
        const NProto::TDescribeVolumeResponse& response,
        ECellDescribeStatus status) const;

    void HandleResponse(const auto& future);
};

////////////////////////////////////////////////////////////////////////////////

struct TMultiCellDescribeHandler
    : public std::enable_shared_from_this<TMultiCellDescribeHandler>
{
    const ISchedulerPtr Scheduler;
    TLog Log;
    std::atomic<ui64> RequestCount{0};
    TVector<TCellInfo> Cells;
    NProto::TDescribeVolumeRequest Request;
    const bool HasUnavailableCells;

    TPromise<NProto::TDescribeVolumeResponse> Promise;
    TVector<std::shared_ptr<TDescribeResponseHandler>> Handlers;

public:
    TMultiCellDescribeHandler(
        ISchedulerPtr scheduler,
        TLog log,
        TVector<TCellInfo> cells,
        NProto::TDescribeVolumeRequest request,
        bool hasUnavailableCells);

    TFuture<NProto::TDescribeVolumeResponse> Start(TDuration describeTimeout);
    void HandleFailedLookup();
    void Reply(NProto::TDescribeVolumeResponse response);

private:
    void HandleTimeout();
};

////////////////////////////////////////////////////////////////////////////////

TMultiCellDescribeHandler::TMultiCellDescribeHandler(
        ISchedulerPtr scheduler,
        TLog log,
        TVector<TCellInfo> cells,
        NProto::TDescribeVolumeRequest request,
        bool hasUnavailableCells)
    : Scheduler(std::move(scheduler))
    , Log(std::move(log))
    , Cells(std::move(cells))
    , Request(std::move(request))
    , HasUnavailableCells(hasUnavailableCells)
    , Promise(NewPromise<NProto::TDescribeVolumeResponse>())
{
    for (const auto& cell: Cells) {
        RequestCount += cell.Hosts.size();
    }
}

TFuture<NProto::TDescribeVolumeResponse> TMultiCellDescribeHandler::Start(
    TDuration describeTimeout)
{
    auto weak = weak_from_this();
    for (auto& cell: Cells) {
        ui32 hostIndex = 0;
        for (auto& host: cell.Hosts) {
            if (!cell.CellId.empty()) {
                STORAGE_DEBUG(
                    TStringBuilder()
                    << "Send remote Describe Request to " << host.Fqdn
                    << " for volume " << Request.GetDiskId());
            } else {
                STORAGE_DEBUG(
                    TStringBuilder()
                    << "Send local Describe Request for volume "
                    << Request.GetDiskId());
            }

            auto handler = std::make_shared<TDescribeResponseHandler>(
                Log,
                weak,
                host,
                hostIndex,
                cell,
                Request);

            ++hostIndex;

            // The last host can complete inline and inspect all handlers.
            Handlers.push_back(std::move(handler));
            Handlers.back()->Start();
        }
    }

    Scheduler->Schedule(
        TInstant::Now() + describeTimeout,
        [weak = std::move(weak)]() {
            if (auto self = weak.lock(); self) {
                self->HandleTimeout();
            }
        });

    Promise.GetFuture().Subscribe(
        [handler = shared_from_this()](const auto&) mutable
        { handler.reset(); });

    return Promise.GetFuture();
}

void TMultiCellDescribeHandler::Reply(NProto::TDescribeVolumeResponse response)
{
    Promise.TrySetValue(std::move(response));
}

void TMultiCellDescribeHandler::HandleTimeout()
{
    NProto::TDescribeVolumeResponse response;
    *response.MutableError() =
        std::move(MakeError(E_REJECTED, "Describe timeout"));
    Reply(std::move(response));
}

void TMultiCellDescribeHandler::HandleFailedLookup()
{
    // Each host writes its own result before decrementing the counter.
    // Only the last handler reads the results from all hosts.
    if (RequestCount.fetch_sub(1, std::memory_order_acq_rel) != 1) {
        return;
    }

    NProto::TDescribeVolumeResponse response;
    if (HasUnavailableCells || AnyOf(Cells, ShouldRetryCellLookup)) {
        *response.MutableError() =
            MakeError(E_REJECTED, "Not all cells available");
    } else {
        // A failed lookup (e.g. access denied) does not prove absence.
        for (const auto& handler: Handlers) {
            const auto& error = handler->GetUnexpectedError();
            if (HasError(error)) {
                *response.MutableError() = error;
                Reply(std::move(response));
                return;
            }
        }

        *response.MutableError() = MakeError(
            E_NOT_FOUND,
            TStringBuilder() << "Volume " << Request.GetDiskId().Quote()
                             << " not found in cells");
    }
    Reply(std::move(response));
}

////////////////////////////////////////////////////////////////////////////////

TDescribeResponseHandler::TDescribeResponseHandler(
        TLog log,
        std::weak_ptr<TMultiCellDescribeHandler> owner,
        TCellHostInfo hostInfo,
        ui32 cellResultIndex,
        TCellInfo& cell,
        NProto::TDescribeVolumeRequest request)
    : Owner(std::move(owner))
    , HostInfo(std::move(hostInfo))
    , CellResultIndex(cellResultIndex)
    , Cell(cell)
    , Request(std::move(request))
    , Log(std::move(log))
{}

void TDescribeResponseHandler::Start()
{
    auto callContext = MakeIntrusive<TCallContext>();
    auto req = PrepareCellDescribeRequest(Request, Cell.CellId);

    // A ready future can start the next lookup inline.
    auto weak = weak_from_this();
    auto describe =
        HostInfo.Client->DescribeVolume(callContext, std::move(req));
    describe.Subscribe(
        [weak = std::move(weak)](const auto& future)
        {
            if (auto self = weak.lock(); self != nullptr) {
                self->HandleResponse(future);
            }
        });
}

// During disk-copy -> disk, the follower occupies the requested name, so
// SSProxy never falls back to disk-copy. Look up the paired source explicitly.
bool TDescribeResponseHandler::ShouldDescribeCopySource(
    const NProto::TVolume& volume,
    const TString& sourceId) const
{
    // Do not redirect exact requests or follow a fallback a second time.
    const auto& diskId = Request.GetDiskId();
    if (Request.GetHeaders().GetExactDiskIdMatch() ||
        volume.GetDiskId() != diskId)
    {
        return false;
    }

    return !sourceId.empty() && sourceId == NStorage::GetNextDiskId(diskId);
}

// During handover, even a successful lookup may return a follower.
// Only accept the requested disk without the source-disk-id tag.
bool TDescribeResponseHandler::ShouldRejectFollowUpResponse(
    const NProto::TDescribeVolumeResponse& response,
    ECellDescribeStatus status) const
{
    if (!IsFollowingSourceDiskIdTag || HasError(response)) {
        return false;
    }

    const auto& volume = response.GetVolume();
    return volume.GetDiskId() != Request.GetDiskId() ||
           status == ECellDescribeStatus::MigrationDestination;
}

void TDescribeResponseHandler::HandleResponse(const auto& future)
{
    auto owner = Owner.lock();
    if (!owner || owner->Promise.HasValue()) {
        return;
    }

    auto response = future.GetValue();
    const auto& volume = response.GetVolume();
    const auto status = ClassifyResponse(response);

    if (!IsFollowingSourceDiskIdTag &&
        status == ECellDescribeStatus::MigrationDestination)
    {
        const auto& sourceId = volume.GetTags().at(SourceDiskIdTagName);
        if (ShouldDescribeCopySource(volume, sourceId)) {
            IsFollowingSourceDiskIdTag = true;
            Request.SetDiskId(sourceId);
            Request.MutableHeaders()->SetExactDiskIdMatch(true);
            Start();
            return;
        }

        STORAGE_DEBUG(
            TStringBuilder()
            << "DescribeVolume: got response for disk "
            << Request.GetDiskId().Quote() << " with source disk id "
            << sourceId.Quote() << " from " << HostInfo.Fqdn
            << " but it will be ignored since volume has "
               "source disk id tag");

        const auto* msg =
            "DescribeVolume response ignored since volume has source disk "
            "id tag";
        *response.MutableError() = MakeError(E_NOT_FOUND, msg);
    }

    if (ShouldRejectFollowUpResponse(response, status)) {
        const bool tagged = status == ECellDescribeStatus::MigrationDestination;
        *response.MutableError() = MakeError(
            E_REJECTED,
            TStringBuilder() << (tagged ? "Returned tagged disk "
                                       : "Returned unexpected disk ")
                             << volume.GetDiskId().Quote());
    }

    if (!HasError(response)) {
        STORAGE_DEBUG(
            TStringBuilder() << "DescribeVolume: got success for disk "
                             << Request.GetDiskId().Quote() << " from "
                             << HostInfo.Fqdn);
        response.SetCellId(Cell.CellId);
        owner->Reply(std::move(response));
        return;
    }

    const auto& error = response.GetError();
    const auto priority =
        IsFollowingSourceDiskIdTag ? TLOG_WARNING : TLOG_DEBUG;
    STORAGE_LOG(
        priority,
        TStringBuilder() << (IsFollowingSourceDiskIdTag ? "Copy source lookup"
                                                        : "DescribeVolume")
                         << " for " << Request.GetDiskId().Quote() << " on "
                         << HostInfo.Fqdn << " failed: " << FormatError(error));

    auto& failure = Cell.DescribeResults[CellResultIndex];
    const bool retriable = GetErrorKind(error) == EErrorKind::ErrorRetriable;
    if (IsFollowingSourceDiskIdTag &&
        (retriable || status == ECellDescribeStatus::NotFound))
    {
        // Handover may have removed the source. Retry from the logical ID.
        failure = EDescribeFailure::RetriableFollowUp;
    } else if (retriable) {
        failure = EDescribeFailure::RetriableInitial;
    } else {
        failure = EDescribeFailure::NonRetriable;
        if (status == ECellDescribeStatus::Failed) {
            UnexpectedError = error;
        }
    }

    owner->HandleFailedLookup();
}

////////////////////////////////////////////////////////////////////////////////

// The first successful describe in each cell also queries the tablet host.
// The result still reports the volume as found if that lookup times out.
class TCellsSearchHandler
    : public std::enable_shared_from_this<TCellsSearchHandler>
{
    const NProto::TDescribeVolumeRequest Request;
    const TVector<TCellDescribeTarget> Targets;
    const TInstant Deadline;
    TVector<TCellDescribeResult> Results;
    TVector<ui32> PendingPerResult;
    ui32 Pending = 0;
    bool Completed = false;
    TAdaptiveLock Lock;
    TPromise<TVector<TCellDescribeResult>> Promise =
        NewPromise<TVector<TCellDescribeResult>>();

public:
    TCellsSearchHandler(
        const NProto::TDescribeVolumeRequest& request,
        TMonitoringDescribePlan plan,
        TInstant deadline)
        : Request(request)
        , Targets(std::move(plan.Targets))
        , Deadline(deadline)
        , Results(std::move(plan.Results))
        , PendingPerResult(Results.size(), 0)
        , Pending(Targets.size())
    {
        for (const auto& target: Targets) {
            ++PendingPerResult[target.ResultIndex];
        }
    }

    TFuture<TVector<TCellDescribeResult>> GetFuture()
    {
        return Promise.GetFuture();
    }

    const TVector<TCellDescribeTarget>& GetTargets() const
    {
        return Targets;
    }

    void OnResponse(
        size_t targetIndex,
        const NProto::TDescribeVolumeResponse& response)
    {
        const auto& target = Targets[targetIndex];
        TGuard<TAdaptiveLock> guard(Lock);
        if (Completed) {
            return;
        }

        auto& result = Results[target.ResultIndex];
        const auto previousStatus = result.Status;
        ApplyDescribeResponse(result, target.Fqdn, response);
        if (previousStatus != ECellDescribeStatus::Found &&
            result.Status == ECellDescribeStatus::Found)
        {
            // The stat now owns this target's place in the pending count.
            guard.Release();
            StatTabletHost(target);
        } else {
            FinishTarget(target.ResultIndex, std::move(guard));
        }
    }

    void OnTimeout()
    {
        TGuard<TAdaptiveLock> guard(Lock);
        if (Completed) {
            return;
        }

        // Unqueried cells stay Unavailable.
        for (size_t i = 0; i < Results.size(); ++i) {
            if (!PendingPerResult[i]) {
                continue;
            }
            auto& result = Results[i];
            ApplyDescribeTimeout(result);
            if (result.Status == ECellDescribeStatus::Found &&
                !result.TabletHost && !HasError(result.TabletHostError))
            {
                result.TabletHostError = MakeError(E_TIMEOUT);
            }
        }
        Reply(std::move(guard));
    }

private:
    void FinishTarget(ui32 resultIndex, TGuard<TAdaptiveLock> guard)
    {
        --PendingPerResult[resultIndex];
        if (--Pending == 0) {
            Reply(std::move(guard));
        }
    }

    void Reply(TGuard<TAdaptiveLock> guard)
    {
        Completed = true;
        auto results = std::move(Results);
        // Subscribers may run inline, so set the value outside the lock.
        guard.Release();
        Promise.SetValue(std::move(results));
    }

    void StatTabletHost(const TCellDescribeTarget& target)
    {
        const auto now = TInstant::Now();
        if (now >= Deadline) {
            OnTimeout();
            return;
        }

        auto request = std::make_shared<NProto::TStatVolumeRequest>();
        request->SetDiskId(Request.GetDiskId());
        request->SetNoPartition(true);
        auto& headers = *request->MutableHeaders();
        headers.CopyFrom(Request.GetHeaders());
        PrepareCellHeaders(headers, target.CellId);
        headers.SetRequestTimeout(
            Max<ui64>(1, (Deadline - now).MilliSeconds()));

        auto stat = SafeAsyncExecute(
            [&] {
                return target.Service->StatVolume(
                    MakeIntrusive<TCallContext>(),
                    std::move(request));
            });
        stat.Subscribe(
            [weak = weak_from_this(), resultIndex = target.ResultIndex]   //
            (const auto& f)
            {
                if (auto self = weak.lock()) {
                    self->OnStatResponse(resultIndex, ExtractResponse(f));
                }
            });
    }

    void OnStatResponse(ui32 resultIndex, NProto::TStatVolumeResponse response)
    {
        TGuard<TAdaptiveLock> guard(Lock);
        if (Completed) {
            return;
        }

        auto& result = Results[resultIndex];
        if (HasError(response)) {
            result.TabletHostError = std::move(*response.MutableError());
        } else if (response.GetTabletHost()) {
            result.TabletHost = std::move(*response.MutableTabletHost());
        } else {
            result.TabletHostError = MakeError(E_NOT_FOUND);
        }
        FinishTarget(resultIndex, std::move(guard));
    }
};

TFuture<NProto::TDescribeVolumeResponse> DescribeTarget(
    const TCellDescribeTarget& target,
    const NProto::TDescribeVolumeRequest& request)
{
    auto future =
        SafeExecute<TResultOrError<TFuture<NProto::TDescribeVolumeResponse>>>(
            [&]
            {
                return target.Service->DescribeVolume(
                    MakeIntrusive<TCallContext>(),
                    PrepareCellDescribeRequest(request, target.CellId));
            });
    if (HasError(future)) {
        return MakeFuture<NProto::TDescribeVolumeResponse>(
            TErrorResponse(future.GetError()));
    }
    return future.GetResult();
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TDescribeVolumeFuture DescribeVolume(
    const TCellsConfig& config,
    NProto::TDescribeVolumeRequest request,
    IBlockStorePtr service,
    const TCellHostEndpointsByCellId& endpoints,
    bool hasUnavailableCells,
    TBootstrap bootstrap)
{
    TVector<TCellInfo> cells;

    for (const auto& [cellId, clients]: endpoints) {
        const auto cellIt = config.GetCells().find(cellId);
        if (cellIt == config.GetCells().end()) {
            NProto::TDescribeVolumeResponse response;
            *response.MutableError() = MakeError(
                E_REJECTED,
                TStringBuilder()
                    << "Cell " << cellId << " is not found in config");
            return MakeFuture(response);
        }

        TCellInfo cell(
            cellId,
            clients.size());
        for (const auto& client: clients) {
            cell.Hosts.emplace_back(client.GetLogTag(), client.GetService());
        }
        cells.emplace_back(std::move(cell));
    }

    TCellInfo localCell("", 1);
    localCell.Hosts.emplace_back(LocalDescribeLabel, service);
    cells.emplace_back(std::move(localCell));

    auto describeHandler = std::make_shared<TMultiCellDescribeHandler>(
        bootstrap.Scheduler,
        bootstrap.Logging->CreateLog("BLOCKSTORE_CELLS"),
        std::move(cells),
        std::move(request),
        hasUnavailableCells);
    return describeHandler->Start(config.GetDescribeVolumeTimeout());
}

////////////////////////////////////////////////////////////////////////////////

std::shared_ptr<NProto::TDescribeVolumeRequest> PrepareCellDescribeRequest(
    const NProto::TDescribeVolumeRequest& request,
    const TString& cellId)
{
    auto req = std::make_shared<NProto::TDescribeVolumeRequest>(request);
    PrepareCellHeaders(*req->MutableHeaders(), cellId);
    return req;
}

TMonitoringDescribePlan PrepareMonitoringDescribe(
    const TVector<TString>& cellIds,
    const TCellHostEndpointsByCellId& endpoints,
    const IBlockStorePtr& localService)
{
    TMonitoringDescribePlan plan;

    // every cell starts Unavailable; the first real answer from any of its
    // hosts is always more authoritative and takes over
    for (const auto& cellId: cellIds) {
        ui32 index = plan.Results.size();
        auto& result = plan.Results.emplace_back();
        result.CellId = cellId;
        result.Status = ECellDescribeStatus::Unavailable;

        auto it = endpoints.find(cellId);
        if (it == endpoints.end()) {
            continue;
        }
        for (const auto& client: it->second) {
            plan.Targets.push_back(
                {index, cellId, client.GetFqdn(), client.GetService()});
        }
    }

    if (localService) {
        ui32 index = plan.Results.size();
        auto& result = plan.Results.emplace_back();
        // CellId left empty to mark the local row
        result.Status = ECellDescribeStatus::Unavailable;
        plan.Targets.push_back({index, {}, FQDNHostName(), localService});
    }

    return plan;
}

void ApplyDescribeResponse(
    TCellDescribeResult& result,
    const TString& fqdn,
    const NProto::TDescribeVolumeResponse& response)
{
    const auto status = ClassifyResponse(response);
    if (!IsMoreAuthoritative(status, result.Status)) {
        return;
    }

    result.Status = status;
    if (status == ECellDescribeStatus::Found ||
        status == ECellDescribeStatus::MigrationDestination)
    {
        result.Fqdn = fqdn;
        result.Error.Clear();
    } else {
        result.Fqdn.clear();
        result.Error = response.GetError();
    }
}

void ApplyDescribeTimeout(TCellDescribeResult& result)
{
    if (!IsMoreAuthoritative(ECellDescribeStatus::Failed, result.Status)) {
        return;
    }

    result.Status = ECellDescribeStatus::Failed;
    result.Fqdn.clear();
    result.Error = MakeError(E_TIMEOUT, "describe timed out");
}

TFuture<TVector<TCellDescribeResult>> SearchVolumeAcrossCells(
    NProto::TDescribeVolumeRequest request,
    const TVector<TString>& cellIds,
    const TCellHostEndpointsByCellId& endpoints,
    IBlockStorePtr localService,
    TDuration timeout,
    ISchedulerPtr scheduler)
{
    // bound the fired RPCs to the same deadline as our wait
    request.MutableHeaders()->SetRequestTimeout(timeout.MilliSeconds());

    auto plan = PrepareMonitoringDescribe(cellIds, endpoints, localService);
    if (plan.Targets.empty()) {
        return MakeFuture(std::move(plan.Results));
    }

    const auto deadline = TInstant::Now() + timeout;
    auto handler = std::make_shared<TCellsSearchHandler>(
        request,
        std::move(plan),
        deadline);
    auto future = handler->GetFuture();
    // Keep the handler and endpoints alive until completion. RPC callbacks
    // hold weak references so a hung request cannot retain them.
    future.Subscribe([handler](const auto&) {});

    auto weak = handler->weak_from_this();
    scheduler->Schedule(
        deadline,
        [weak] {
            if (auto self = weak.lock()) {
                self->OnTimeout();
            }
        });

    const auto& targets = handler->GetTargets();
    for (size_t i = 0; i < targets.size(); ++i) {
        auto describe = DescribeTarget(targets[i], request);
        describe.Subscribe(
            [weak, i](const auto& f) {
                if (auto self = weak.lock()) {
                    self->OnResponse(i, ExtractResponse(f));
                }
            });
    }

    return future;
}

}   // namespace NCloud::NBlockStore::NCells
