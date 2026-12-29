#include "target.h"

#include "request_tracker.h"

#include <cloud/blockstore/libs/common/constants.h>
#include <cloud/blockstore/libs/service/context.h>
#include <cloud/blockstore/libs/service/request_helpers.h>
#include <cloud/blockstore/libs/service/service_method.h>
#include <cloud/blockstore/libs/storage/api/service.h>

#include <cloud/storage/core/libs/common/sglist.h>

namespace NCloud::NBlockStore::NIcV2 {

namespace {

using NCloud::NIcV2::IIncomingRequest;
using NCloud::NIcV2::IIncomingRequestPtr;

////////////////////////////////////////////////////////////////////////////////

using NStorage::TEvService;
using TReservationPtr = std::shared_ptr<TRequestTracker::TReservation>;

template <typename TResponse>
void ReplyError(
    IIncomingRequest& request,
    const NProto::TError& error,
    const TRequestCounters& counters)
{
    CountError(counters, error);
    if (HasError(request.Reply(std::make_unique<TResponse>(error)))) {
        ++*counters.ReplyErrors;
    }
}

// Payload size has already been checked. Compact a fragmented
// payload once so each storage block has a contiguous data reference.
TSgList GetBlockSgList(TRope& payload, ui32 blockSize)
{
    const auto data = payload.GetContiguousSpan();
    TSgList result(data.GetSize() / blockSize);
    for (size_t i = 0; i < result.size(); ++i) {
        result[i] = TBlockDataRef(data.GetData() + (i * blockSize), blockSize);
    }
    return result;
}

////////////////////////////////////////////////////////////////////////////////

template <typename TRequest, typename TResponse>
struct TOperation
{
    using TResponseEvent = TResponse;

    // Released last, after request/response buffers and SG access are gone.
    TReservationPtr Reservation;
    IBlockStorePtr Service;
    std::shared_ptr<TRequest> Request = std::make_shared<TRequest>();
    TRope Payload;
    TGuardedSgList Sglist;
    IIncomingRequestPtr Incoming;
    TCallContextPtr Context;
    TRequestCountersPtr Counters;

    ~TOperation()
    {
        // Storage SG lists point into Payload. Close access before releasing
        // its backing buffer, even if storage retained the local request.
        if (!Sglist.Empty()) {
            Sglist.Close();
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

template <typename TOperation>
void SetStorageSgList(TOperation& op)
{
    op.Sglist =
        TGuardedSgList(GetBlockSgList(op.Payload, op.Request->GetBlockSize()));
    op.Request->Sglist = op.Sglist;
}

template <typename TResponse>
void PrepareStorageBuffers(
    TOperation<NProto::TReadBlocksLocalRequest, TResponse>& op)
{
    const auto bytes =
        CalculateBytesCount(*op.Request, op.Request->GetBlockSize());
    op.Payload = TRope(TString(bytes, '\0'));
    SetStorageSgList(op);
}

template <typename TResponse>
void PrepareStorageBuffers(
    TOperation<NProto::TWriteBlocksLocalRequest, TResponse>& op)
{
    SetStorageSgList(op);
}

template <typename TResponse>
void PrepareStorageBuffers(
    TOperation<NProto::TZeroBlocksRequest, TResponse>& op)
{
    Y_UNUSED(op);
}

template <typename TResponse>
NProto::TError PrepareStorageRequest(
    TOperation<NProto::TReadBlocksLocalRequest, TResponse>& op,
    const TEvService::TEvReadBlocksRequest& event)
{
    if (event.GetPayloadCount()) {
        return MakeError(E_ARGUMENT, "unexpected IC V2 read payload");
    }
    if (!op.Request->GetBlockSize()) {
        return MakeError(E_ARGUMENT, "empty IC V2 block size");
    }
    const auto bytes =
        CalculateBytesCount(*op.Request, op.Request->GetBlockSize());
    if (bytes > MaxSubRequestSize) {
        return MakeError(E_REJECTED, "IC V2 read size exceeds limit");
    }
    return op.Reservation->ReserveBytes(bytes);
}

template <typename TResponse>
NProto::TError PrepareStorageRequest(
    TOperation<NProto::TWriteBlocksLocalRequest, TResponse>& op,
    const TEvService::TEvWriteBlocksRequest& event)
{
    const auto blockSize = op.Request->GetBlockSize();
    if (!blockSize || op.Request->GetBlocks().BuffersSize() ||
        event.GetPayloadCount() != 1)
    {
        return MakeError(E_ARGUMENT, "invalid IC V2 write payload");
    }
    op.Payload = event.GetPayload(0);
    const ui64 size = op.Payload.GetSize();
    const ui64 count = size / blockSize;
    if (!size || size % blockSize || count > Max<ui32>()) {
        return MakeError(E_ARGUMENT, "unaligned IC V2 write size");
    }
    op.Request->BlocksCount = count;
    return op.Reservation->ReserveBytes(size);
}

template <typename TResponse>
NProto::TError PrepareStorageRequest(
    TOperation<NProto::TZeroBlocksRequest, TResponse>& op,
    const TEvService::TEvZeroBlocksRequest& event)
{
    Y_UNUSED(op);
    if (event.GetPayloadCount()) {
        return MakeError(E_ARGUMENT, "unexpected IC V2 zero payload");
    }
    return {};
}

template <typename TEventMethod, typename TRequest>
std::shared_ptr<TOperation<TRequest, typename TEventMethod::TResponse>>
TryCreateOperation(
    IIncomingRequestPtr request,
    TReservationPtr reservation,
    TRequestCountersPtr counters)
{
    auto op = std::make_shared<
        TOperation<TRequest, typename TEventMethod::TResponse>>();
    op->Reservation = std::move(reservation);
    NProto::TError error;
    try {
        auto event =
            request->GetEvent().Release<typename TEventMethod::TRequest>();
        op->Request->Swap(&event->Record);
        error = PrepareStorageRequest(*op, *event);
    } catch (...) {
        error = MakeError(E_FAIL, CurrentExceptionMessage());
    }
    if (HasError(error)) {
        ReplyError<typename TEventMethod::TResponse>(
            *request,
            error,
            *counters);
        return {};
    }

    op->Incoming = std::move(request);
    op->Counters = std::move(counters);
    return op;
}

template <typename TEvent, typename TResponse>
void PrepareStorageResponse(TEvent& event, TResponse& response, TRope& payload)
{
    Y_UNUSED(payload);
    event.Record.Swap(&response);
}

void PrepareStorageResponse(
    TEvService::TEvReadBlocksResponse& event,
    NProto::TReadBlocksLocalResponse& response,
    TRope& payload)
{
    response.ClearBlocks();
    if (!HasError(response.GetError())) {
        event.AddPayload(std::move(payload));
    }
    event.Record.Swap(&response);
}

////////////////////////////////////////////////////////////////////////////////

class TDataTarget final
    : public IDataTarget
    , public std::enable_shared_from_this<TDataTarget>
{
    const IBlockStorePtr Service;
    const ITaskQueuePtr Executor;
    const bool SyncExecute;
    const TDataPlaneCounters Counters;
    const std::shared_ptr<TRequestTracker> Tracker;

public:
    TDataTarget(
        IBlockStorePtr service,
        ITaskQueuePtr executor,
        TDataConfig config,
        TDataPlaneCounters counters)
        : Service(std::move(service))
        , Executor(std::move(executor))
        , SyncExecute(config.SyncExecute)
        , Counters(std::move(counters))
        , Tracker(std::make_shared<TRequestTracker>(config, Counters.Tracker))
    {}

    void RequestStop() override
    {
        Tracker->RequestStop();
    }

    void Stop() override
    {
        Tracker->Stop();
    }

    void HandleRequest(IIncomingRequestPtr request) override
    {
        Y_DEBUG_ABORT_UNLESS(request);

        switch (request->GetEvent().Type) {
            case TEvService::EvReadBlocksRequest:
                HandleDataRequest<
                    TEvService::TReadBlocksMethod,
                    TBlockStoreReadBlocksLocalMethod>(
                    std::move(request),
                    Counters.Read);
                break;
            case TEvService::EvWriteBlocksRequest:
                HandleDataRequest<
                    TEvService::TWriteBlocksMethod,
                    TBlockStoreWriteBlocksLocalMethod>(
                    std::move(request),
                    Counters.Write);
                break;
            case TEvService::EvZeroBlocksRequest:
                HandleDataRequest<
                    TEvService::TZeroBlocksMethod,
                    TBlockStoreZeroBlocksMethod>(
                    std::move(request),
                    Counters.Zero);
                break;
            default:
                request->CloseChannel();
        }
    }

private:
    template <typename TEventMethod, typename TMethod>
    void HandleDataRequest(
        IIncomingRequestPtr request,
        const TRequestCountersPtr& requestCounters)
    {
        ++*requestCounters->Requests;

        // Reserve a request slot now. Data bytes are reserved after
        // parsing the request, before it enters the executor queue.
        auto [reservation, error] = Tracker->Acquire(0);
        if (HasError(error)) {
            ReplyError<typename TEventMethod::TResponse>(
                *request,
                error,
                *requestCounters);
            return;
        }

        auto op = TryCreateOperation<TEventMethod, typename TMethod::TRequest>(
            std::move(request),
            std::move(reservation),
            requestCounters);
        if (!op) {
            return;
        }

        auto execute = [weak = weak_from_this(), op = std::move(op)]() mutable
        {
            auto self = weak.lock();
            auto error =
                self ? self->Tracker->CheckRunning()
                     : MakeError(E_REJECTED, "IC V2 data target is gone");
            if (HasError(error)) {
                ReplyError<typename TEventMethod::TResponse>(
                    *op->Incoming,
                    error,
                    *op->Counters);
                return;
            }
            self->ExecuteStorageRequest<TMethod>(std::move(op));
        };
        if (SyncExecute) {
            execute();
            return;
        }
        Executor->ExecuteSimple(std::move(execute));
    }

    template <typename TMethod, typename TOperation>
    void ExecuteStorageRequest(std::shared_ptr<TOperation> op)
    {
        try {
            PrepareStorageBuffers(*op);
            op->Service = Service;
            op->Context = MakeIntrusive<TCallContext>(
                op->Request->GetHeaders().GetRequestId());
            auto future =
                TMethod::Execute(op->Service.get(), op->Context, op->Request);
            future.Subscribe(
                [op, executor = Executor](const auto& future)
                {
                    if (op->Sglist.Empty() || op->Sglist.TryClose()) {
                        SendReply(*op, ExtractResponse(future));
                        return;
                    }

                    // The thread completing the future may still hold a guard.
                    executor->ExecuteSimple(
                        [op, future]
                        {
                            op->Sglist.Close();
                            SendReply(*op, ExtractResponse(future));
                        });
                });
        } catch (...) {
            auto error = MakeError(E_FAIL, CurrentExceptionMessage());
            ReplyError<typename TOperation::TResponseEvent>(
                *op->Incoming,
                error,
                *op->Counters);
        }
    }

    template <typename TOperation, typename TResponse>
    static void SendReply(TOperation& op, TResponse response)
    {
        if (HasError(response.GetError())) {
            CountError(*op.Counters, response.GetError());
        } else {
            CountBytes(*op.Counters, op.Payload.GetSize());
        }
        auto& info = *response.MutableHeaders()->MutableThrottler();
        info.SetDelay(
            op.Context->Time(EProcessingStage::Postponed).MicroSeconds());
        info.SetShapingDelay(
            op.Context->Time(EProcessingStage::Shaping).MicroSeconds());
        auto event = std::make_unique<typename TOperation::TResponseEvent>();
        PrepareStorageResponse(*event, response, op.Payload);
        if (HasError(op.Incoming->Reply(std::move(event)))) {
            ++*op.Counters->ReplyErrors;
        }
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IDataTarget::~IDataTarget() = default;

TResultOrError<IDataTargetPtr> CreateDataTarget(
    IBlockStorePtr service,
    ITaskQueuePtr executor,
    TDataConfig config,
    TDataPlaneCounters counters)
{
    if (!service || !executor || !config.IsValid() || !counters.Read ||
        !counters.Read->ReplyErrors || !counters.Write ||
        !counters.Write->ReplyErrors || !counters.Zero ||
        !counters.Zero->ReplyErrors)
    {
        return MakeError(E_ARGUMENT, "invalid IC V2 data target configuration");
    }
    return IDataTargetPtr(
        std::make_shared<TDataTarget>(
            std::move(service),
            std::move(executor),
            config,
            std::move(counters)));
}

}   // namespace NCloud::NBlockStore::NIcV2
