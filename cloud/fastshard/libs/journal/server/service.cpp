#include "service.h"

#include "device_manager.h"
#include "proto_helpers.h"

#include <cloud/fastshard/libs/journal/iface/journalled_device.h>

#include <cloud/storage/core/libs/coroutine/executor.h>
#include <cloud/storage/core/libs/diagnostics/critical_events.h>

#include <library/cpp/coroutine/engine/events.h>
#include <library/cpp/threading/future/async_semaphore.h>

#include <util/generic/algorithm.h>
#include <util/generic/scope.h>
#include <util/generic/ylimits.h>
#include <util/string/builder.h>

#include <functional>
#include <mutex>
#include <utility>

namespace NCloud::NJournalled {

using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

// A protobuf message is limited to 2 GiB, and the size of a repeated field to
// a positive int. A read response that holds more pages can not be built.
constexpr ui64 MaxReadResponseByteCount = Max<i32>();

////////////////////////////////////////////////////////////////////////////////

// Checks that every ref has the page size of the device, is not empty and lies
// inside a device of |devicePageCount| pages, and that the pages of all the
// refs fit a read response.
NProto::TError ValidateReadPagesRequest(
    const NProto::TReadPagesRequest& request,
    ui64 devicePageCount,
    ui32 deviceBlockSize)
{
    ui64 totalPageCount = 0;
    const auto& refs = request.GetPageGroupRefs();

    for (int i = 0; i != refs.size(); ++i) {
        const auto& ref = refs[i];
        if (ref.GetPageSize() != deviceBlockSize) {
            return MakeError(
                E_ARGUMENT,
                TStringBuilder()
                    << "pages " << ref.GetFirstPageNo() << "x"
                    << ref.GetPageCount() << " are requested with page "
                    << "size " << ref.GetPageSize() << ", device "
                    << request.GetDeviceUUID().Quote() << " has block size "
                    << deviceBlockSize);
        }

        const ui64 begin = ref.GetFirstPageNo();
        const ui64 pageCount = ref.GetPageCount();

        if (!pageCount) {
            return MakeError(
                E_ARGUMENT,
                TStringBuilder()
                    << "page group ref at page " << begin << " is empty");
        }

        if (begin >= devicePageCount || pageCount > devicePageCount - begin) {
            return MakeError(
                E_ARGUMENT,
                TStringBuilder() << "page group ref " << begin << "x"
                                 << pageCount << " is outside the device of "
                                 << devicePageCount << " pages");
        }

        totalPageCount += pageCount;
    }

    if (totalPageCount * deviceBlockSize > MaxReadResponseByteCount) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder()
                << "the request reads " << totalPageCount << " pages of "
                << deviceBlockSize << " bytes from device "
                << request.GetDeviceUUID().Quote() << ", a response holds "
                << MaxReadResponseByteCount << " bytes at most");
    }

    return {};
}

////////////////////////////////////////////////////////////////////////////////

class TJournalledDeviceSpec
{
public:
    const TJournalledDeviceConfig Config;

    // Set while a format of the device is in flight: a parallel format of
    // the same device is rejected.
    bool Formatting = false;

    // Set from StopDevice until FormatDeviceJournal: a FormatDevice in
    // between is rejected, it would start the device again.
    bool StoppedUntilJournalFormat = false;

private:
    // Protects only |Device|: the executor changes it while the threads of
    // the connections read it. |Config| never changes, and the flags are
    // used only in the executor, so they need no lock.
    mutable std::mutex DeviceLock;

    // Null while the device is not started: it failed to start or to be
    // recreated, and stays so until the next format succeeds.
    IJournalledDevicePtr Device;

public:
    explicit TJournalledDeviceSpec(TJournalledDeviceConfig config)
        : Config(std::move(config))
    {}

    IJournalledDevicePtr GetDevice() const
    {
        std::lock_guard lock(DeviceLock);
        return Device;
    }

    IJournalledDevicePtr ExchangeDevice(IJournalledDevicePtr device)
    {
        std::lock_guard lock(DeviceLock);
        Device.swap(device);
        return device;
    }
};

////////////////////////////////////////////////////////////////////////////////

using TDeviceOperation =
    std::function<TFuture<void>(TJournalledDeviceSpec& spec)>;

////////////////////////////////////////////////////////////////////////////////

THashMap<TString, TJournalledDeviceSpec> MakeDeviceSpecs(
    TVector<TJournalledDeviceConfig> configs)
{
    THashMap<TString, TJournalledDeviceSpec> specs;

    for (auto& config: configs) {
        auto uuid = config.DeviceUUID;
        specs.try_emplace(std::move(uuid), std::move(config));
    }

    return specs;
}

TVector<const TJournalledDeviceSpec*> SortDevices(
    const THashMap<TString, TJournalledDeviceSpec>& devices)
{
    TVector<const TJournalledDeviceSpec*> sorted;
    sorted.reserve(devices.size());

    for (const auto& [uuid, spec]: devices) {
        sorted.push_back(&spec);
    }

    Sort(sorted, [](const auto* lhs, const auto* rhs) {
        return lhs->Config.DeviceUUID < rhs->Config.DeviceUUID;
    });

    return sorted;
}

template <typename T>
T MakeErrorResponse(ui32 code, TString message)
{
    return TErrorResponse(code, std::move(message));
}

template <>
void MakeErrorResponse(ui32, TString)
{}

////////////////////////////////////////////////////////////////////////////////

class TJournalledDeviceHandler final
    : public IServerBackend
    , public std::enable_shared_from_this<TJournalledDeviceHandler>
{
private:
    const TExecutorPtr Executor;
    const IDeviceManagerPtr DeviceManager;
    const IJournalledDeviceFactoryPtr JournalledDeviceFactory;
    const ui32 RestoreConcurrency;

    // Filled once in the constructor, only the specs themselves change later.
    THashMap<TString, TJournalledDeviceSpec> DeviceSpecs;
    const TVector<const TJournalledDeviceSpec*> SortedDevices;

    // Set in the executor once Stop is called: no device is recreated after.
    bool Stopped = false;

    // The formats in flight, counted in the executor. Stop waits on
    // |FormatsDone| until the count drops to zero; every completed format
    // wakes the waiter up.
    ui32 FormatsInFlight = 0;
    TContWaitQueue FormatsDone;

public:
    TJournalledDeviceHandler(
        TExecutorPtr executor,
        IDeviceManagerPtr deviceManager,
        IJournalledDeviceFactoryPtr journalledDeviceFactory,
        TVector<TJournalledDeviceConfig> journalledDeviceConfigs,
        ui32 restoreConcurrency)
        : Executor(std::move(executor))
        , DeviceManager(std::move(deviceManager))
        , JournalledDeviceFactory(std::move(journalledDeviceFactory))
        , RestoreConcurrency(restoreConcurrency)
        , DeviceSpecs(MakeDeviceSpecs(std::move(journalledDeviceConfigs)))
        , SortedDevices(SortDevices(DeviceSpecs))
    {}

    // IServerBackend

    void Start() override
    {
        auto future = RunOnDevices(
            RestoreConcurrency,
            [weakSelf = weak_from_this()](TJournalledDeviceSpec& spec)
                -> TFuture<void>
            {
                auto self = weakSelf.lock();
                if (!self) {
                    return MakeFuture();
                }

                return self->StartJournalledDevice(spec).Apply(
                    [uuid = spec.Config.DeviceUUID](const auto& future)
                    {
                        auto error = ExtractResponse(future);
                        if (HasError(error)) {
                            ReportJournalledDeviceCreationError(
                                TStringBuilder()
                                << "unable to create journalled device "
                                << uuid.Quote() << ": " << FormatError(error));
                        }
                    });
            });

        future.Wait();
    }

    void Stop() override
    {
        auto future = Execute<void>([](auto& self) { self.DoStop(); });
        future.Wait();
    }

    [[nodiscard]] TFuture<NProto::TAcquireDevicesResponse> AcquireDevices(
        NProto::TAcquireDevicesRequest request) final
    {
        using TResponse = NProto::TAcquireDevicesResponse;

        //
        // Take the generation only from a writer: a reader must not cut off
        // the writer. A writer without a generation does not use the check
        //

        const bool isWriter =
            request.GetAccessMode() == NProto::ACCESS_READ_WRITE;
        const ui32 generation = isWriter ? request.GetGeneration() : 0;

        TVector<TString> deviceUUIDs(
            request.GetDeviceUUIDs().begin(),
            request.GetDeviceUUIDs().end());

        auto future = DeviceManager->AcquireDevices(std::move(request));
        if (!generation) {
            return future;
        }

        //
        // Update the generation of the devices after the acquire: from this
        // point the devices reject the writes of the previous writer
        //

        return future.Apply(
            [weakSelf = weak_from_this(),
             deviceUUIDs = std::move(deviceUUIDs),
             generation](const auto& future) -> TFuture<TResponse>
            {
                auto response = future.GetValue();
                if (HasError(response.GetError())) {
                    return MakeFuture(std::move(response));
                }

                auto self = weakSelf.lock();
                if (!self) {
                    return MakeFuture<TResponse>(TErrorResponse(
                        E_CANCELLED,
                        "TJournalledDeviceHandler is destroyed"));
                }

                return self->UpdateGeneration(deviceUUIDs, generation)
                    .Apply(
                        [response = std::move(response)](
                            const auto& future) mutable -> TResponse
                        {
                            const auto& error = future.GetValue();
                            if (HasError(error)) {
                                return TErrorResponse(error);
                            }

                            return std::move(response);
                        });
            });
    }

    [[nodiscard]] TFuture<NProto::TReleaseDevicesResponse> ReleaseDevices(
        NProto::TReleaseDevicesRequest request) final
    {
        return DeviceManager->ReleaseDevices(std::move(request));
    }

    [[nodiscard]] TFuture<NProto::TFormatDeviceResponse> FormatDevice(
        NProto::TFormatDeviceRequest request) final
    {
        return Execute<NProto::TFormatDeviceResponse>(
            [req = std::move(request)](auto& self) mutable
            { return self.DoFormatDevice(std::move(req)); });
    }

    [[nodiscard]] TFuture<NProto::TError> StopDevice(TString deviceUUID) final
    {
        return Execute<NProto::TError>(
            [uuid = std::move(deviceUUID)](auto& self)
            { return self.DoStopDevice(uuid); });
    }

    [[nodiscard]] TFuture<NProto::TError> FormatDeviceJournal(
        TString deviceUUID) final
    {
        return Execute<NProto::TError>(
            [uuid = std::move(deviceUUID)](auto& self)
            { return self.DoFormatDeviceJournal(uuid); });
    }

    [[nodiscard]] TFuture<NProto::TListDevicesResponse> ListDevices(
        NProto::TListDevicesRequest request) final
    {
        Y_UNUSED(request);

        NProto::TListDevicesResponse response;

        for (const auto& device: SortedDevices) {
            const auto& config = device->Config;
            const ui64 deviceSize = config.BlocksCount * config.BlockSize;

            auto& info = *response.AddDevices();
            info.SetDeviceUUID(config.DeviceUUID);
            info.SetBlockSize(config.BlockSize);
            info.SetLogMetaSize(config.LogMetaSize);
            info.SetLogDataSize(config.LogDataSize);
            info.SetDataSize(
                deviceSize - config.LogMetaSize - config.LogDataSize);
        }

        return MakeFuture(std::move(response));
    }

    [[nodiscard]] TFuture<NProto::TReadPagesResponse> ReadPages(
        NProto::TReadPagesRequest request) final
    {
        const auto& deviceUUID = request.GetDeviceUUID();
        const auto& clientId = request.GetHeaders().GetClientId();

        auto [spec, error] =
            GetDeviceSpec(deviceUUID, clientId, NProto::ACCESS_READ_ONLY);

        if (HasError(error)) {
            return MakeFuture<NProto::TReadPagesResponse>(
                TErrorResponse(std::move(error)));
        }

        auto device = spec->GetDevice();
        if (!device) {
            return MakeFuture<NProto::TReadPagesResponse>(TErrorResponse(
                E_INVALID_STATE,
                TStringBuilder()
                    << "Device " << deviceUUID.Quote() << " is not started"));
        }

        const auto& config = spec->Config;
        auto validationError = ValidateReadPagesRequest(
            request,
            config.BlocksCount,
            config.BlockSize);

        if (HasError(validationError)) {
            return MakeFuture<NProto::TReadPagesResponse>(
                TErrorResponse(std::move(validationError)));
        }

        //
        // Let the device read the pages straight into the response. The
        // callback below owns the response, so its pages outlive the read
        //

        auto response = std::make_shared<NProto::TReadPagesResponse>();

        auto future = device->ReadPages(
            MakePageRangeViews(request, config.BlockSize, response.get()));

        return future.Apply(
            [response = std::move(response)](
                const auto& future) -> NProto::TReadPagesResponse
            {
                const auto& result = future.GetValue();
                if (HasError(result)) {
                    return TErrorResponse(result.GetError());
                }

                response->SetLastAckedLogSequenceNumber(result.GetResult());
                return std::move(*response);
            });
    }

    [[nodiscard]] TFuture<NProto::TWriteLogRecordResponse> WriteLogRecord(
        NProto::TWriteLogRecordRequest request) final
    {
        auto [device, error] = GetDevice(
            request.GetDeviceUUID(),
            request.GetHeaders().GetClientId(),
            NProto::ACCESS_READ_WRITE);

        if (HasError(error)) {
            return MakeFuture<NProto::TWriteLogRecordResponse>(
                TErrorResponse(error));
        }

        //
        // Keep the request in the callback until the write is done: the
        // ranges point to the pages of the request.
        //

        auto holder = std::make_shared<const NProto::TWriteLogRecordRequest>(
            std::move(request));

        auto future = device->WriteLogRecord(
            holder->GetGeneration(),
            MakePageRangeViews(*holder),
            holder->GetLogSequenceNumber(),
            holder->GetPrevLogSequenceNumber());

        return future.Apply(
            [holder = std::move(holder)](
                const auto& future) -> NProto::TWriteLogRecordResponse
            { return TErrorResponse(future.GetValue()); });
    }

    [[nodiscard]] TFuture<NProto::TReadJournalTailResponse> ReadJournalTail(
        NProto::TReadJournalTailRequest request) final
    {
        auto [device, error] = GetDevice(
            request.GetDeviceUUID(),
            request.GetHeaders().GetClientId(),
            NProto::ACCESS_READ_ONLY);

        if (HasError(error)) {
            return MakeFuture<NProto::TReadJournalTailResponse>(
                TErrorResponse(error));
        }

        auto future = device->ReadJournalTail(
            request.GetAfterLogSequenceNumber(),
            request.GetMaxRecordCount());

        return future.Apply(
            [](const auto& future) -> NProto::TReadJournalTailResponse
            {
                const auto& result = future.GetValue();
                if (HasError(result)) {
                    return TErrorResponse(result.GetError());
                }

                return MakeReadJournalTailResponse(result.GetResult());
            });
    }

    [[nodiscard]] auto AdvanceLsnLowWatermark(
        NProto::TAdvanceLsnLowWatermarkRequest request)
        -> TFuture<NProto::TAdvanceLsnLowWatermarkResponse> final
    {
        auto [device, error] = GetDevice(
            request.GetDeviceUUID(),
            request.GetHeaders().GetClientId(),
            NProto::ACCESS_READ_WRITE);

        if (HasError(error)) {
            return MakeFuture<NProto::TAdvanceLsnLowWatermarkResponse>(
                TErrorResponse(error));
        }

        auto future = device->AdvanceWatermark(
            request.GetGeneration(),
            request.GetLsnLowWatermark());

        return future.Apply(
            [](const auto& future) -> NProto::TAdvanceLsnLowWatermarkResponse
            { return TErrorResponse(future.GetValue()); });
    }

    [[nodiscard]] TFuture<NProto::TWritePagesResponse> WritePages(
        NProto::TWritePagesRequest request) final
    {
        auto [device, error] = GetDevice(
            request.GetDeviceUUID(),
            request.GetHeaders().GetClientId(),
            NProto::ACCESS_READ_WRITE);

        if (HasError(error)) {
            return MakeFuture<NProto::TWritePagesResponse>(
                TErrorResponse(error));
        }

        //
        // Keep the request in the callback until the write is done: the
        // ranges point to the pages of the request
        //

        auto holder = std::make_shared<const NProto::TWritePagesRequest>(
            std::move(request));

        auto future = device->WritePages(
            holder->GetGeneration(),
            MakePageRangeViews(*holder));

        return future.Apply(
            [holder = std::move(holder)](
                const auto& future) -> NProto::TWritePagesResponse
            { return TErrorResponse(future.GetValue()); });
    }

private:
    // Runs an operation on every device with at most |limit| of them in
    // flight: each device that completes lets the next one in.
    TFuture<void> RunOnDevices(ui32 limit, TDeviceOperation operation)
    {
        if (DeviceSpecs.empty()) {
            return MakeFuture();
        }

        auto semaphore = TAsyncSemaphore::Make(Max<size_t>(limit, 1));

        TVector<TFuture<void>> futures;
        futures.reserve(DeviceSpecs.size());

        for (auto& [uuid, spec]: DeviceSpecs) {
            auto future = semaphore->AcquireAsync().Apply(
                [&spec, operation](const auto& acquired)
                {
                    //
                    // Hold the slot until the operation completes; an
                    // operation that throws gives it back right away
                    //

                    auto release = acquired.GetValue()->MakeAutoRelease();
                    auto future = operation(spec);
                    future.Subscribe(release.DeferRelease());

                    return future;
                });

            futures.push_back(std::move(future));
        }

        return WaitAll(futures);
    }

    // Runs in the executor, where the formats run too: a format that is in
    // flight finishes first, so the device it starts is stopped here and no
    // format starts a device afterwards.
    void DoStop()
    {
        Stopped = true;

        while (FormatsInFlight) {
            auto* cont = Executor->GetContExecutor()->Running();
            if (FormatsDone.WaitI(cont) == ECANCELED) {
                break;
            }
        }

        Executor->WaitFor(RunOnDevices(
            static_cast<ui32>(DeviceSpecs.size()),
            [](TJournalledDeviceSpec& spec) -> TFuture<void>
            {
                auto device = spec.GetDevice();
                if (!device) {
                    return MakeFuture();
                }

                return device->Stop();
            }));
    }

    TFuture<NProto::TError> StartJournalledDevice(TJournalledDeviceSpec& spec)
    {
        return Execute<NProto::TError>(
            [&spec](auto& self) { return self.DoStartJournalledDevice(spec); });
    }

    // Runs in the executor: waits for the device to start.
    NProto::TError DoStartJournalledDevice(TJournalledDeviceSpec& spec)
    {
        auto [device, error] =
            JournalledDeviceFactory->Create(spec.Config);
        if (HasError(error)) {
            return error;
        }

        error = Executor->ExtractResponse(device->Start());
        if (HasError(error)) {
            return error;
        }

        auto old = spec.ExchangeDevice(std::move(device));
        Y_ABORT_UNLESS(old == nullptr);
        return {};
    }

    // Runs in the executor: waits for the device to stop. A device that is
    // not started has nothing to stop.
    void DoStopJournalledDevice(TJournalledDeviceSpec& spec)
    {
        auto device = spec.ExchangeDevice(nullptr);
        if (!device) {
            return;
        }

        Executor->WaitFor(device->Stop());
    }

    NProto::TFormatDeviceResponse DoFormatDevice(
        NProto::TFormatDeviceRequest request);

    NProto::TError DoStopDevice(const TString& deviceUUID);

    NProto::TError DoFormatDeviceJournal(const TString& deviceUUID);

    // Runs in the executor: stops the device, wipes its first |blocksCount|
    // blocks, if any, and starts the device again.
    NProto::TError FormatJournalledDevice(
        TJournalledDeviceSpec& spec,
        ui64 blocksCount);

    // Sets the generation of the started devices and waits for all of them.
    // Returns the first error. A device that is not started is skipped.
    TFuture<NProto::TError> UpdateGeneration(
        const TVector<TString>& deviceUUIDs,
        ui32 generation)
    {
        TVector<TFuture<NProto::TError>> futures;

        for (const auto& deviceUUID: deviceUUIDs) {
            auto* spec = DeviceSpecs.FindPtr(deviceUUID);
            if (!spec) {
                continue;
            }

            if (auto device = spec->GetDevice()) {
                futures.push_back(device->UpdateGeneration(generation));
            }
        }

        return WaitAll(futures).Apply(
            [futures](const auto&) -> NProto::TError
            {
                for (const auto& future: futures) {
                    const auto& error = future.GetValue();
                    if (HasError(error)) {
                        return error;
                    }
                }

                return {};
            });
    }

    TResultOrError<IJournalledDevicePtr> GetDevice(
        const TString& deviceUUID,
        const TString& clientId,
        NProto::EAccessMode accessMode)
    {
        auto [spec, error] = GetDeviceSpec(deviceUUID, clientId, accessMode);
        if (HasError(error)) {
            return error;
        }

        auto device = spec->GetDevice();
        if (!device) {
            return MakeError(
                E_INVALID_STATE,
                TStringBuilder()
                    << "Device " << deviceUUID.Quote() << " is not started");
        }

        return device;
    }

    TResultOrError<TJournalledDeviceSpec*> GetDeviceSpec(
        const TString& deviceUUID,
        const TString& clientId,
        NProto::EAccessMode accessMode)
    {
        if (deviceUUID.empty()) {
            return MakeError(E_ARGUMENT, "empty device UUID");
        }

        if (clientId.empty()) {
            return MakeError(E_ARGUMENT, "empty client id");
        }

        auto* spec = DeviceSpecs.FindPtr(deviceUUID);
        if (!spec) {
            return MakeError(
                E_NOT_FOUND,
                TStringBuilder()
                    << "Device " << deviceUUID.Quote() << " not found");
        }

        auto error =
            DeviceManager->AccessDevice(deviceUUID, clientId, accessMode);

        if (HasError(error)) {
            return error;
        }

        return spec;
    }

    // Runs |func| in the executor, so it can wait for futures inline.
    template <typename T, typename F>
    TFuture<T> Execute(F func)
    {
        return Executor->Execute(
            [weakSelf = weak_from_this(), func = std::move(func)]() mutable -> T
            {
                auto self = weakSelf.lock();
                if (!self) {
                    return MakeErrorResponse<T>(
                        E_CANCELLED,
                        "TJournalledDeviceHandler is destroyed");
                }

                return func(*self);
            });
    }
};

////////////////////////////////////////////////////////////////////////////////

NProto::TFormatDeviceResponse TJournalledDeviceHandler::DoFormatDevice(
    NProto::TFormatDeviceRequest request)
{
    //
    // Find the device to format and check the access
    //

    auto [spec, error] = GetDeviceSpec(
        request.GetDeviceUUID(),
        request.GetHeaders().GetClientId(),
        NProto::ACCESS_READ_WRITE);

    if (HasError(error)) {
        return TErrorResponse(error);
    }

    //
    // Figure out the region to wipe
    //

    const auto& config = spec->Config;

    //
    // Wipe only the journal metadata unless the whole device is requested:
    // a journal without metadata is empty, which is all a format needs
    //

    const ui64 blocksCount = request.GetWholeDevice()
                                 ? config.BlocksCount
                                 : config.LogMetaSize / config.BlockSize;
    if (!blocksCount) {
        return TErrorResponse(S_FALSE, "nothing to format");
    }

    if (spec->StoppedUntilJournalFormat) {
        return TErrorResponse(
            E_REJECTED,
            TStringBuilder()
                << "Device " << config.DeviceUUID.Quote()
                << " is stopped until its journal is formatted");
    }

    NProto::TFormatDeviceResponse response;
    *response.MutableError() = FormatJournalledDevice(*spec, blocksCount);
    return response;
}

NProto::TError TJournalledDeviceHandler::DoStopDevice(
    const TString& deviceUUID)
{
    auto* spec = DeviceSpecs.FindPtr(deviceUUID);
    if (!spec) {
        return MakeError(S_FALSE, "unknown device");
    }

    //
    // Mark the device as busy while it stops: a format that comes in the
    // meantime would start the device again
    //

    if (std::exchange(spec->Formatting, true) == true) {
        return MakeError(
            E_REJECTED,
            TStringBuilder() << "Device " << deviceUUID.Quote()
                             << " is being formatted");
    }

    //
    // Count the stop as a format, so that a stop of the service waits for it
    //

    ++FormatsInFlight;

    Y_DEFER
    {
        spec->Formatting = false;
        --FormatsInFlight;
        FormatsDone.BroadCast();
    };

    DoStopJournalledDevice(*spec);

    spec->StoppedUntilJournalFormat = true;

    return {};
}

NProto::TError TJournalledDeviceHandler::DoFormatDeviceJournal(
    const TString& deviceUUID)
{
    auto* spec = DeviceSpecs.FindPtr(deviceUUID);
    if (!spec) {
        return MakeError(S_FALSE, "unknown device");
    }

    spec->StoppedUntilJournalFormat = false;

    const auto& config = spec->Config;

    return FormatJournalledDevice(
        *spec,
        config.LogMetaSize / config.BlockSize);
}

NProto::TError TJournalledDeviceHandler::FormatJournalledDevice(
    TJournalledDeviceSpec& spec,
    ui64 blocksCount)
{
    const auto& config = spec.Config;

    //
    // Reject a format after Stop: it would start a device nobody stops
    //

    if (Stopped) {
        return MakeError(E_CANCELLED, "the service is stopped");
    }

    //
    // Mark the device as busy to reject parallel recreates. The error is not
    // retriable: a retry would wipe the device again right after this format
    // completes
    //

    if (std::exchange(spec.Formatting, true) == true) {
        return MakeError(
            E_INVALID_STATE,
            TStringBuilder() << "Device " << config.DeviceUUID.Quote()
                             << " is being formatted");
    }

    //
    // Count the format so a stop waits for it, and wake the stop up once
    // the format completes
    //

    ++FormatsInFlight;

    Y_DEFER
    {
        spec.Formatting = false;
        --FormatsInFlight;
        FormatsDone.BroadCast();
    };

    //
    // Stop the current journalled device
    //

    DoStopJournalledDevice(spec);

    //
    // Wipe the region
    //

    if (blocksCount) {
        TPageRangeRef region{.FirstPageNo = 0, .PageCount = blocksCount};

        auto device = DeviceManager->CreateDevice(
            config.DeviceUUID,
            region,
            config.BlockSize);

        auto zeroError =
            Executor->ExtractResponse(device->ZeroPages({region}));
        if (HasError(zeroError)) {
            return zeroError;
        }
    }

    //
    // Start a new journalled device over the wiped region
    //

    return DoStartJournalledDevice(spec);
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IServerBackendPtr CreateService(
    TExecutorPtr executor,
    IDeviceManagerPtr deviceManager,
    IJournalledDeviceFactoryPtr journalledDeviceFactory,
    TVector<TJournalledDeviceConfig> journalledDeviceConfigs,
    ui32 restoreConcurrency)
{
    return std::make_shared<TJournalledDeviceHandler>(
        std::move(executor),
        std::move(deviceManager),
        std::move(journalledDeviceFactory),
        std::move(journalledDeviceConfigs),
        restoreConcurrency);
}

}   // namespace NCloud::NJournalled
