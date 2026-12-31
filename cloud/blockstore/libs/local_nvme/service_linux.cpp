#include "service_linux.h"

#include "config.h"
#include "device_provider.h"
#include "sysfs_helpers.h"

#include <cloud/blockstore/libs/nvme/nvme.h>

#include <cloud/storage/core/libs/common/helpers.h>
#include <cloud/storage/core/libs/common/proto_helpers.h>
#include <cloud/storage/core/libs/coroutine/executor.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>
#include <cloud/storage/core/libs/diagnostics/monitoring.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/protobuf/util/pb_io.h>
#include <library/cpp/threading/future/future.h>
#include <library/cpp/time_provider/monotonic.h>

#include <util/folder/path.h>
#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>
#include <util/generic/scope.h>
#include <util/stream/format.h>
#include <util/stream/str.h>
#include <util/string/builder.h>
#include <util/system/fs.h>

namespace NCloud::NBlockStore {

using namespace NThreading;

using TSerialNumber = TString;
using TListDevicesResult = TResultOrError<TVector<NProto::TNVMeDevice>>;
using TAcquireResult = TResultOrError<NProto::TNVMeDevice>;

namespace {

////////////////////////////////////////////////////////////////////////////////

const NProto::TError ServiceNotReadyError =
    MakeError(E_REJECTED, "Local NVMe service is not ready");

const NProto::TError ServiceStoppedError =
    MakeError(E_REJECTED, "Local NVMe service is stopped");

const NProto::TError ServiceDestroyedError =
    MakeError(E_REJECTED, "Local NVMe service is destroyed");

const TDuration UpdateDevicesRetryTimeout = TDuration::Seconds(1);
const TDuration SanitizeStatusProbeTimeout = TDuration::MilliSeconds(100);
const TDuration VfioDeviceRetryDelay = TDuration::MilliSeconds(100);
const ui32 VfioDeviceMaxRetries = 100;

////////////////////////////////////////////////////////////////////////////////

template <typename R>
TString Join(TStringBuf delim, const R& range)
{
    TStringStream ss;
    for (int i = 0; auto&& x: range) {
        if (i++) {
            ss << delim;
        }
        ss << x;
    }

    return ss.Str();
}

TString FormatLockdownIds(const TVector<ui8>& ids)
{
    TStringBuilder out;
    out << "[";

    for (size_t i = 0; i < ids.size(); ++i) {
        if (i) {
            out << ", ";
        }
        out << Hex(ids[i], HF_ADDX);
    }

    out << "]";
    return out;
}

TString FormatLockdownScopeState(const NNvme::TLockdownScopeState& state)
{
    return TStringBuilder()
           << "{supported: " << FormatLockdownIds(state.Supported)
           << ", prohibited: " << FormatLockdownIds(state.Prohibited) << "}";
}

TString FormatLockdownState(const NNvme::TLockdownState& state)
{
    if (!state.Supported) {
        return "{supported: false}";
    }

    return TStringBuilder()
           << "{supported: true"
           << ", adminCmd: " << FormatLockdownScopeState(state.AdminCmd)
           << ", featureId: " << FormatLockdownScopeState(state.FeatureId)
           << "}";
}

// // xx:xx.x -> 0000:xx:xx.x
TString NormalizePCIAddr(const TString& pciAddr)
{
    if (std::ranges::count(pciAddr, ':') == 1) {
        return "0000:" + pciAddr;
    }
    return pciAddr;
}

bool SleepCont(TDuration dt)
{
    TCont* c = RunningCont();
    Y_DEBUG_ABORT_UNLESS(c);

    if (!c) {
        return false;
    }

    const int ec = c->SleepT(dt);
    if (ec == ECANCELED) {
        return false;
    }

    Y_DEBUG_ABORT_UNLESS(ec == ETIMEDOUT, "SleepT: %d", ec);

    return true;
}

auto CheckDevice(const NProto::TNVMeDevice& fetchedDevice) -> NProto::TError
{
    if (fetchedDevice.GetPCIAddress().empty()) {
        return MakeError(E_ARGUMENT, "empty PCI address");
    }

    if (fetchedDevice.GetSerialNumber().empty()) {
        return MakeError(E_ARGUMENT, "empty serial number");
    }

    return {};
}

////////////////////////////////////////////////////////////////////////////////

struct TAcquireOperationResult: TFuture<TAcquireResult>
{
};

struct TReleaseOperationResult: TFuture<NProto::TError>
{
};

using TOperationResult =
    std::variant<TAcquireOperationResult, TReleaseOperationResult>;

struct TOperation
{
    TString Name;
    TString IdempotenceId;
    TInstant StartTime;
    TInstant FinishTime;
    TCont* Cont = nullptr;

    TOperationResult Result;
};

using TOperationPtr = std::shared_ptr<TOperation>;

struct TDriverSwitch
{
    TMonotonic StartTime;
    TMonotonic FinishTime = TMonotonic::Max();

    bool Overlaps(TMonotonic startTime, TMonotonic finishTime) const
    {
        return StartTime <= finishTime && startTime <= FinishTime;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TLocalNVMeService final
    : public std::enable_shared_from_this<TLocalNVMeService>
    , public ILocalNVMeService
{
    enum class EServiceState
    {
        NotReady,
        Initializing,
        Running,
        Stopped
    };

private:
    const TLocalNVMeConfigPtr Config;
    const ILoggingServicePtr Logging;
    const IMonitoringServicePtr Monitoring;
    const ILocalNVMeDeviceProviderPtr DeviceProvider;
    const NNvme::INvmeManagerPtr NVMeManager;
    const TExecutorPtr Executor;
    const ITaskQueuePtr BackgroundExecutor;
    const ISysFsPtr SysFs;

    std::atomic<EServiceState> ServiceState = EServiceState::NotReady;

    TLog Log;
    bool IsVfioDevSupported = false;

    NMonitoring::TDynamicCountersPtr Counters;

    TFuture<void> Started;

    TCont* InitDevicesCont = nullptr;
    TCont* UpdateCountersCont = nullptr;

    THashMap<TSerialNumber, NProto::TNVMeDevice> Devices;
    THashSet<TSerialNumber> AcquiredDevices;
    THashMap<TSerialNumber, TOperationPtr> Operations;
    THashMap<TSerialNumber, TDriverSwitch> DriverSwitches;

public:
    TLocalNVMeService(
        TLocalNVMeConfigPtr config,
        ILoggingServicePtr logging,
        IMonitoringServicePtr monitoring,
        ILocalNVMeDeviceProviderPtr deviceProvider,
        NNvme::INvmeManagerPtr nvmeManager,
        TExecutorPtr executor,
        ITaskQueuePtr backgroundExecutor,
        ISysFsPtr sysFs);

    // IStartable

    void Start() final;
    void Stop() final;

    // ILocalNVMeService

    [[nodiscard]] auto ListNVMeDevices() -> TFuture<TListDevicesResult> final;

    [[nodiscard]] auto AcquireNVMeDevice(
        const TSerialNumber& serialNumber,
        const TString& idempotenceId) -> TFuture<TAcquireResult> final;

    [[nodiscard]] auto ReleaseNVMeDevice(
        const TSerialNumber& serialNumber,
        const TString& idempotenceId) -> TFuture<NProto::TError> final;

    [[nodiscard]] auto ListDirtyNVMeDevices()
        -> TFuture<TListDevicesResult> final;

private:
    auto ListDevices() const -> TVector<NProto::TNVMeDevice>;
    auto ListDirtyDevices() const -> TVector<NProto::TNVMeDevice>;

    auto AcquireDevice(
        const TSerialNumber& serialNumber,
        const TString& idempotenceId) -> TFuture<TAcquireResult>;

    auto ReleaseDevice(
        const TSerialNumber& serialNumber,
        const TString& idempotenceId) -> TFuture<NProto::TError>;

    auto AcquireDeviceImpl(const TSerialNumber& serialNumber) -> TAcquireResult;
    auto ReleaseDeviceImpl(const TSerialNumber& serialNumber) -> NProto::TError;

    static auto EnsureIsReady(
        const std::weak_ptr<TLocalNVMeService>& weakService)
        -> TResultOrError<std::shared_ptr<TLocalNVMeService>>;

    void InitCounters();
    void UpdateCounters();
    void UpdateCountersLoop();
    void InitDevices();
    auto InitDevicesImpl() -> NProto::TError;
    auto FetchDevices() const -> TResultOrError<TVector<NProto::TNVMeDevice>>;

    struct TLoadDeviceResult
    {
        NProto::TNVMeDevice Device;
        bool BoundToNVMeDriver = false;
    };

    auto LoadDevice(
        const TSerialNumber& serialNumber,
        const TString& pciAddr) const -> TResultOrError<TLoadDeviceResult>;

    auto ReloadDevice(const TSerialNumber& serialNumber)
        -> TResultOrError<NProto::TNVMeDevice>;
    auto UpdateDevices() -> NProto::TError;
    void ReconcileDevices(
        TVector<NProto::TNVMeDevice> fetchedDevices,
        TMonotonic fetchStartTime,
        TMonotonic fetchFinishTime);
    bool TryRestoreStateFromCache();
    void UpdateStateCache();
    auto CreateStateSnapshot() const -> NProto::TLocalNVMeServiceState;
    auto SanitizeNVMeDevice(const NProto::TNVMeDevice& device)
        -> NProto::TError;
    auto ResetToSingleNamespace(const NProto::TNVMeDevice& device)
        -> NProto::TError;
    auto GetNVMeCtrlPath(const NProto::TNVMeDevice& device) const -> TFsPath;
    auto BindDeviceToDriver(
        const NProto::TNVMeDevice& device,
        const TString& driverName) -> NProto::TError;
    auto GetVfioDevName(const TString& pciAddress) const
        -> TResultOrError<TString>;
    auto GetDevice(const TSerialNumber& serialNumber)
        -> std::optional<NProto::TNVMeDevice>;

    auto EnsureLockdown(const NProto::TNVMeDevice& device) const
        -> NProto::TError;

    auto GetLockdownState(const NProto::TNVMeDevice& device) const
        -> TResultOrError<NNvme::TLockdownState>;

    auto StopImpl() -> TFuture<void>;

    template <typename TOpResult>
    auto GetOperationResult(
        const TSerialNumber& serialNumber,
        const TString& idempotenceId) const
        -> std::optional<TFuture<typename TOpResult::value_type>>;

    template <typename TOpResult, typename TFnResult, typename TFn>
    auto StartOperation(
        TString opName,
        TFn fn,
        const TSerialNumber& serialNumber,
        const TString& idempotenceId) -> TFuture<TFnResult>;
};

////////////////////////////////////////////////////////////////////////////////

TLocalNVMeService::TLocalNVMeService(
    TLocalNVMeConfigPtr config,
    ILoggingServicePtr logging,
    IMonitoringServicePtr monitoring,
    ILocalNVMeDeviceProviderPtr deviceProvider,
    NNvme::INvmeManagerPtr nvmeManager,
    TExecutorPtr executor,
    ITaskQueuePtr backgroundExecutor,
    ISysFsPtr sysFs)
    : Config(std::move(config))
    , Logging(std::move(logging))
    , Monitoring(std::move(monitoring))
    , DeviceProvider(std::move(deviceProvider))
    , NVMeManager(std::move(nvmeManager))
    , Executor(std::move(executor))
    , BackgroundExecutor(std::move(backgroundExecutor))
    , SysFs(std::move(sysFs))
{}

void TLocalNVMeService::InitDevices()
{
    // Allow Stop() to interrupt initialization and subsequent polling.
    InitDevicesCont = RunningCont();
    Y_DEBUG_ABORT_UNLESS(InitDevicesCont);

    Y_DEFER
    {
        InitDevicesCont = nullptr;
    };

    if (auto error = InitDevicesImpl(); HasError(error)) {
        STORAGE_ERROR(
            "Failed to initialize Local NVMe service: " << FormatError(error));
        return;
    }

    // Initialization is complete; Transition to Running unless Stop() completed
    // concurrently.
    EServiceState expectedState = EServiceState::Initializing;
    if (!ServiceState.compare_exchange_strong(
            expectedState,
            EServiceState::Running))
    {
        Y_DEBUG_ABORT_UNLESS(expectedState == EServiceState::Stopped);
        return;
    }

    // Refresh the device list periodically until Stop() interrupts the sleep.
    for (;;) {
        if (!SleepCont(Config->GetUpdateDevicesInterval())) {
            return;
        }

        const auto error = UpdateDevices();
        if (HasError(error)) {
            STORAGE_ERROR(
                "Failed to update NVMe device list: " << FormatError(error));
        }
    }
}

void TLocalNVMeService::UpdateCounters()
{
    for (auto& [sn, device]: Devices) {
        auto deviceGroup = Counters->GetSubgroup("device", sn);
        auto fwGroup =
            deviceGroup->GetSubgroup("firmware", device.GetFirmwareRev());
        auto revisionCounter = fwGroup->GetCounter("revision", false);
        *revisionCounter = 1;
    }

    ui32 onlineDevices = 0;
    ui32 offlineDevices = 0;
    ui32 maintenanceDevices = 0;

    for (auto& [_, device]: Devices) {
        switch (device.GetDeviceState()) {
            case NProto::NVME_DEVICE_STATE_ONLINE:
                ++onlineDevices;
                break;
            case NProto::NVME_DEVICE_STATE_MAINTENANCE:
                ++maintenanceDevices;
                break;
            case NProto::NVME_DEVICE_STATE_OFFLINE:
                ++offlineDevices;
                break;
            default:
                break;
        }
    }

    Counters->GetCounter("DevicesInOnlineState")->Set(onlineDevices);
    Counters->GetCounter("DevicesInOfflineState")->Set(offlineDevices);
    Counters->GetCounter("DevicesInMaintenanceState")->Set(maintenanceDevices);
}

void TLocalNVMeService::UpdateCountersLoop()
{
    // Save the UpdateCountersLoop continuation so Stop() can interrupt it.
    UpdateCountersCont = RunningCont();
    Y_DEBUG_ABORT_UNLESS(UpdateCountersCont);

    Y_DEFER
    {
        UpdateCountersCont = nullptr;
    };

    while (SleepCont(Config->GetUpdateCountersInterval())) {
        UpdateCounters();
    }
}

auto TLocalNVMeService::InitDevicesImpl() -> NProto::TError
{
    if (TryRestoreStateFromCache()) {
        return {};
    }

    for (;;) {
        const auto error = UpdateDevices();
        if (!HasError(error)) {
            break;
        }

        STORAGE_ERROR(
            "Failed to update NVMe device list: " << FormatError(error));

        if (!SleepCont(UpdateDevicesRetryTimeout)) {
            return MakeError(E_CANCELLED, "Initialization has been cancelled");
        }
    }

    return {};
}

void TLocalNVMeService::Start()
{
    if (EServiceState expected = EServiceState::NotReady;
        !ServiceState.compare_exchange_strong(
            expected,
            EServiceState::Initializing))
    {
        Y_DEBUG_ABORT(
            "Unexpected ServiceState: %d",
            static_cast<int>(expected));
        return;
    }

    Log = Logging->CreateLog("BLOCKSTORE_LOCAL_NVME");

    STORAGE_INFO("Starting Local NVMe service");

    InitCounters();

    auto [supported, error] = SafeExecute<TResultOrError<bool>>(
        [&] { return SysFs->IsVfioDevSupported(); });
    if (HasError(error)) {
        STORAGE_ERROR(
            "Failed to check for vfio-dev support: " << FormatError(error));
    } else {
        IsVfioDevSupported = supported;
    }

    auto initDevices = Executor->Execute(
        [weakSelf = weak_from_this()]
        {
            if (auto self = weakSelf.lock()) {
                self->InitDevices();
            }
        });

    auto updateCounters = Executor->Execute(
        [weakSelf = weak_from_this()]
        {
            if (auto self = weakSelf.lock()) {
                self->UpdateCountersLoop();
            }
        });

    Started = WaitAll(initDevices, updateCounters);
}

void TLocalNVMeService::InitCounters()
{
    auto rootGroup =
        Monitoring->GetCounters()->GetSubgroup("counters", "blockstore");

    Counters = rootGroup->GetSubgroup("component", "local_nvme");
}

auto TLocalNVMeService::StopImpl() -> TFuture<void>
{
    Y_DEBUG_ABORT_UNLESS(ServiceState == EServiceState::Stopped);

    TVector<TFuture<void>> futures;
    futures.reserve(Operations.size() + 1);

    futures.push_back(Started);

    if (InitDevicesCont) {
        InitDevicesCont->Cancel();
    }

    if (UpdateCountersCont) {
        UpdateCountersCont->Cancel();
    }

    for (const auto& [_, op]: Operations) {
        futures.emplace_back(
            std::visit(
                [](const auto& r) { return r.IgnoreResult(); },
                op->Result));

        if (op->Cont) {
            op->Cont->Cancel();
        }
    }

    return WaitAll(futures);
}

void TLocalNVMeService::Stop()
{
    const EServiceState prevState =
        ServiceState.exchange(EServiceState::Stopped);
    if (prevState == EServiceState::Stopped ||
        prevState == EServiceState::NotReady)
    {
        // Service is not running
        return;
    }

    STORAGE_INFO("Stopping Local NVMe service");

    auto future = Executor->Execute([this] { return StopImpl(); });
    future.Wait();
}

auto TLocalNVMeService::ListNVMeDevices() -> TFuture<TListDevicesResult>
{
    STORAGE_INFO("List NVMe devices");

    return Executor->Execute(
        [weakSelf = weak_from_this()]() -> TListDevicesResult
        {
            auto [self, error] = EnsureIsReady(weakSelf);

            if (HasError(error)) {
                return error;
            }

            return self->ListDevices();
        });
}

auto TLocalNVMeService::AcquireNVMeDevice(
    const TSerialNumber& serialNumber,
    const TString& idempotenceId) -> TFuture<TAcquireResult>
{
    STORAGE_INFO(
        "Acquire NVMe device " << serialNumber.Quote()
                               << " idempotenceId: " << idempotenceId);

    auto weakSelf = weak_from_this();

    return Executor->Execute(
        [weakSelf, serialNumber, idempotenceId]() mutable
        {
            auto [self, error] = EnsureIsReady(weakSelf);

            if (HasError(error)) {
                return MakeFuture<TAcquireResult>(error);
            }

            return self->AcquireDevice(serialNumber, idempotenceId);
        });
}

auto TLocalNVMeService::ReleaseNVMeDevice(
    const TSerialNumber& serialNumber,
    const TString& idempotenceId) -> TFuture<NProto::TError>
{
    STORAGE_INFO(
        "Release NVMe device " << serialNumber.Quote()
                               << " idempotenceId: " << idempotenceId);

    auto weakSelf = weak_from_this();

    return Executor->Execute(
        [weakSelf, serialNumber, idempotenceId]() mutable
        {
            auto [self, error] = EnsureIsReady(weakSelf);

            if (HasError(error)) {
                return MakeFuture(error);
            }

            return self->ReleaseDevice(serialNumber, idempotenceId);
        });
}

////////////////////////////////////////////////////////////////////////////////

auto TLocalNVMeService::ListDirtyNVMeDevices() -> TFuture<TListDevicesResult>
{
    STORAGE_DEBUG("List dirty NVMe devices");

    return Executor->Execute(
        [weakSelf = weak_from_this()]() -> TListDevicesResult
        {
            auto [self, error] = EnsureIsReady(weakSelf);

            if (HasError(error)) {
                return error;
            }

            return self->ListDirtyDevices();
        });
}

auto TLocalNVMeService::EnsureIsReady(
    const std::weak_ptr<TLocalNVMeService>& weakService)
    -> TResultOrError<std::shared_ptr<TLocalNVMeService>>
{
    auto service = weakService.lock();

    if (!service) {
        return ServiceDestroyedError;
    }

    const EServiceState state = service->ServiceState;

    if (state == EServiceState::Stopped) {
        return ServiceStoppedError;
    }

    if (state != EServiceState::Running) {
        return ServiceNotReadyError;
    }

    return service;
}

void TLocalNVMeService::ReconcileDevices(
    TVector<NProto::TNVMeDevice> fetchedDevices,
    TMonotonic fetchStartTime,
    TMonotonic fetchFinishTime)
{
    SortBy(fetchedDevices, std::mem_fn(&NProto::TNVMeDevice::GetSerialNumber));

    // Reconciliation does not yield, so the latest switch is sufficient to
    // detect overlap even if multiple switches occurred during this fetch.
    auto shouldSkipDevice = [&](const NProto::TNVMeDevice& device)
    {
        const auto* driverSwitch =
            DriverSwitches.FindPtr(device.GetSerialNumber());
        if (!driverSwitch ||
            !driverSwitch->Overlaps(fetchStartTime, fetchFinishTime))
        {
            return false;
        }

        STORAGE_INFO(
            "Skipping reconciliation for NVMe device "
            << device.GetSerialNumber().Quote() << " at PCI address "
            << device.GetPCIAddress()
            << ": device refresh overlaps a driver switch; preserving state "
            << NProto::ENVMeDeviceState_Name(device.GetDeviceState()));
        return true;
    };

    // Add newly discovered devices and refresh the state of known ones.
    for (const auto& fetchedDevice: fetchedDevices) {
        const auto& serialNumber = fetchedDevice.GetSerialNumber();
        const auto& newAddr = fetchedDevice.GetPCIAddress();

        auto* oldDevice = Devices.FindPtr(serialNumber);
        if (oldDevice && shouldSkipDevice(*oldDevice)) {
            continue;
        }

        auto [loaded, loadError] = LoadDevice(serialNumber, newAddr);
        auto& newDevice = loaded.Device;

        if (HasError(loadError)) {
            STORAGE_WARN(
                "Failed to load NVMe device "
                << serialNumber.Quote() << " at PCI address " << newAddr << ": "
                << FormatError(loadError));
            if (!oldDevice) {
                continue;
            }

            // Preserve known metadata on failure, but use the provider's
            // address.
            newDevice = *oldDevice;
            newDevice.SetDeviceState(NProto::NVME_DEVICE_STATE_OFFLINE);
            newDevice.SetPCIAddress(newAddr);
        } else {
            newDevice.SetDeviceState(fetchedDevice.GetDeviceState());

            if (oldDevice && !loaded.BoundToNVMeDriver) {
                // Preserve cached NVMe metadata that is unavailable in sysfs.
                newDevice.SetModel(oldDevice->GetModel());
                newDevice.SetFirmwareRev(oldDevice->GetFirmwareRev());
            }
        }

        if (!oldDevice) {
            STORAGE_INFO(
                "Discovered NVMe device "
                << serialNumber.Quote() << " at PCI address " << newAddr
                << ", state: "
                << NProto::ENVMeDeviceState_Name(newDevice.GetDeviceState()));

            Devices.emplace(serialNumber, std::move(newDevice));
            continue;
        }

        const auto& oldAddr = oldDevice->GetPCIAddress();
        if (oldAddr != newAddr) {
            STORAGE_INFO(
                "NVMe device " << serialNumber.Quote()
                               << " changed PCI address: " << oldAddr.Quote()
                               << " -> " << newAddr.Quote());
        }

        const auto oldState = oldDevice->GetDeviceState();
        const auto newState = newDevice.GetDeviceState();
        if (oldState != newState) {
            STORAGE_INFO(
                "NVMe device "
                << serialNumber.Quote()
                << " changed state: " << NProto::ENVMeDeviceState_Name(oldState)
                << " -> " << NProto::ENVMeDeviceState_Name(newState));
        }

        *oldDevice = std::move(newDevice);
    }

    // Keep missing devices in the registry, but mark them as offline.
    for (auto& [sn, device]: Devices) {
        const bool found = std::ranges::binary_search(
            fetchedDevices,
            sn,
            std::ranges::less{},
            &NProto::TNVMeDevice::GetSerialNumber);

        if (!found &&
            device.GetDeviceState() != NProto::NVME_DEVICE_STATE_OFFLINE)
        {
            if (shouldSkipDevice(device)) {
                continue;
            }

            STORAGE_WARN(
                "NVMe device " << sn.Quote()
                               << " is no longer reported; marking it offline");

            device.SetDeviceState(NProto::NVME_DEVICE_STATE_OFFLINE);
        }
    }
}

auto TLocalNVMeService::UpdateDevices() -> NProto::TError
{
    const auto fetchStartTime = TMonotonic::Now();
    auto [fetchedDevices, error] = FetchDevices();
    const auto fetchFinishTime = TMonotonic::Now();
    if (HasError(error)) {
        return error;
    }

    ReconcileDevices(
        std::move(fetchedDevices),
        fetchStartTime,
        fetchFinishTime);

    UpdateStateCache();

    return {};
}

auto TLocalNVMeService::ReloadDevice(const TSerialNumber& serialNumber)
    -> TResultOrError<NProto::TNVMeDevice>
{
    auto* device = Devices.FindPtr(serialNumber);
    if (!device) {
        return MakeError(
            E_NOT_FOUND,
            TStringBuilder()
                << "Device " << serialNumber.Quote() << " not found");
    }

    auto [r, error] = LoadDevice(serialNumber, device->GetPCIAddress());
    if (HasError(error)) {
        return error;
    }

    if (!r.BoundToNVMeDriver) {
        return MakeError(
            E_INVALID_STATE,
            TStringBuilder()
                << "Failed to reload NVMe device " << serialNumber.Quote()
                << " at PCI address " << device->GetPCIAddress()
                << ": device is not bound to the nvme driver");
    }

    r.Device.SetDeviceState(device->GetDeviceState());

    *device = r.Device;

    return r.Device;
}

auto TLocalNVMeService::LoadDevice(
    const TSerialNumber& serialNumber,
    const TString& pciAddr) const -> TResultOrError<TLoadDeviceResult>
{
    const auto normalizedPCIAddr = NormalizePCIAddr(pciAddr);

    auto [device, error] = SafeExecute<TResultOrError<NProto::TNVMeDevice>>(
        [&] { return SysFs->GetNVMeDeviceFromPCIAddr(normalizedPCIAddr); });

    if (HasError(error)) {
        return MakeError(
            error.GetCode(),
            TStringBuilder() << "Failed to get NVMe device from sysfs"
                             << " by PCI address " << normalizedPCIAddr << ": "
                             << error.GetMessage());
    }

    const bool boundToNvmeDriver = !device.GetSerialNumber().empty();

    if (device.GetSerialNumber().empty()) {
        device.SetSerialNumber(serialNumber);
    }

    if (device.GetSerialNumber() != serialNumber) {
        return MakeError(
            E_INVALID_STATE,
            TStringBuilder()
                << "NVMe serial number mismatch for PCI address "
                << normalizedPCIAddr << ": expected " << serialNumber
                << ", got " << device.GetSerialNumber());
    }

    return TLoadDeviceResult{device, boundToNvmeDriver};
}

auto TLocalNVMeService::FetchDevices() const
    -> TResultOrError<TVector<NProto::TNVMeDevice>>
{
    STORAGE_INFO("Fetching NVMe devices from the provider");

    auto future = DeviceProvider->ListNVMeDevices();
    auto [devices, error] = Executor->ResultOrError(future);

    if (HasError(error)) {
        STORAGE_ERROR(
            "Failed to fetch NVMe devices from the provider: "
            << FormatError(error));
        return error;
    }

    STORAGE_INFO(
        "Fetched NVMe devices from the provider ("
        << devices.size() << "): " << Join(", ", devices));

    TVector<NProto::TNVMeDevice> result;
    result.reserve(devices.size());

    for (auto& device: devices) {
        auto error = CheckDevice(device);
        if (HasError(error)) {
            STORAGE_WARN(
                "Ignoring NVMe device reported by the provider"
                << ": " << device << ": " << FormatError(error));
            continue;
        }

        device.SetPCIAddress(NormalizePCIAddr(device.GetPCIAddress()));

        result.push_back(std::move(device));
    }

    return result;
}

auto TLocalNVMeService::CreateStateSnapshot() const
    -> NProto::TLocalNVMeServiceState
{
    NProto::TLocalNVMeServiceState proto;
    for (const auto& [_, device]: Devices) {
        *proto.MutableDevices()->Add() = device;
    }

    for (const auto& sn: AcquiredDevices) {
        proto.AddAcquiredDevices()->SetSerialNumber(sn);
    }

    return proto;
}

void TLocalNVMeService::UpdateStateCache()
{
    if (!Config->GetStateCacheFilePath()) {
        return;
    }

    try {
        const TString tmpPath{Config->GetStateCacheFilePath() + ".tmp"};

        SerializeToTextFormat(CreateStateSnapshot(), tmpPath);

        NFs::Rename(tmpPath, Config->GetStateCacheFilePath());

        STORAGE_INFO("Service state cache updated successfully");
    } catch (...) {
        STORAGE_ERROR(
            "Failed to update service state cache: "
            << CurrentExceptionMessage());
    }
}

bool TLocalNVMeService::TryRestoreStateFromCache()
{
    const auto& cachePath = Config->GetStateCacheFilePath();

    if (!cachePath) {
        STORAGE_DEBUG("Service state cache is not configured");
        return false;
    }

    if (!NFs::Exists(cachePath)) {
        STORAGE_DEBUG("Service state cache file does not exist");
        return false;
    }

    NProto::TLocalNVMeServiceState proto;
    try {
        ParseProtoTextFromFile(Config->GetStateCacheFilePath(), proto);
    } catch (...) {
        STORAGE_ERROR(
            "Failed to restore service state from cache: "
            << CurrentExceptionMessage());
        return false;
    }

    if (!proto.DevicesSize()) {
        STORAGE_INFO("Service state cache contains no NVMe devices");
        return false;
    }

    STORAGE_INFO(
        "Restored NVMe devices from service state cache ("
        << proto.DevicesSize() << "): " << Join(", ", proto.GetDevices())
        << "; acquired devices: " << Join(", ", proto.GetAcquiredDevices())
        << ";");

    for (const auto& device: proto.GetDevices()) {
        Devices.emplace(device.GetSerialNumber(), device);
    }

    for (const auto& device: proto.GetAcquiredDevices()) {
        AcquiredDevices.emplace(device.GetSerialNumber());
    }

    return true;
}

auto TLocalNVMeService::BindDeviceToDriver(
    const NProto::TNVMeDevice& device,
    const TString& driverName) -> NProto::TError
{
    STORAGE_INFO(
        "Bind " << device.GetSerialNumber().Quote() << " to " << driverName
                << " driver");

    const auto serialNumber = device.GetSerialNumber();
    DriverSwitches[serialNumber] = {.StartTime = TMonotonic::Now()};
    Y_DEFER
    {
        // Look up the entry again: other devices can switch while we wait.
        DriverSwitches[serialNumber].FinishTime = TMonotonic::Now();
    };

    auto future = BackgroundExecutor->Execute(
        [sysfs = SysFs, pciAddr = device.GetPCIAddress(), driverName]
        { sysfs->BindPCIDeviceToDriver(pciAddr, driverName); });

    return Executor->ResultOrError(future).GetError();
}

template <typename TOpResult>
auto TLocalNVMeService::GetOperationResult(
    const TSerialNumber& serialNumber,
    const TString& idempotenceId) const
    -> std::optional<TFuture<typename TOpResult::value_type>>
{
    auto makeErrorFuture = [](ui32 code,
                              TString msg,
                              NProto::EErrorFlag protoFlag = NProto::EF_NONE)
    {
        ui32 flags = 0;
        SetProtoFlag(flags, protoFlag);

        return MakeFuture<typename TOpResult::value_type>(
            MakeError(code, std::move(msg), flags));
    };

    auto it = Operations.find(serialNumber);
    if (it == Operations.end()) {
        return std::nullopt;
    }

    const auto& op = *it->second;

    const bool sameId = idempotenceId && idempotenceId == op.IdempotenceId;

    if (sameId) {
        const auto* typedOp = std::get_if<TOpResult>(&op.Result);
        if (!typedOp) {
            return makeErrorFuture(
                E_ARGUMENT,
                TStringBuilder()
                    << "idempotence id was used for a different operation type "
                       "("
                    << op.Name << ", started at " << op.StartTime << ")");
        }

        if (!op.FinishTime) {
            return makeErrorFuture(
                E_TRY_AGAIN,
                "Operation is in progress",
                NProto::EF_SILENT);
        }

        return *typedOp;
    }

    if (!op.FinishTime) {
        return makeErrorFuture(
            E_TRY_AGAIN,
            TStringBuilder() << "Another operation is in progress (" << op.Name
                             << ", started at " << op.StartTime << ")");
    }

    return std::nullopt;
}

template <typename TOpResult, typename TFnResult, typename TFn>
auto TLocalNVMeService::StartOperation(
    TString opName,
    TFn fn,
    const TSerialNumber& serialNumber,
    const TString& idempotenceId) -> TFuture<TFnResult>
{
    if (Devices.FindPtr(serialNumber) == nullptr) {
        return MakeFuture<TFnResult>(MakeError(
            E_NOT_FOUND,
            TStringBuilder()
                << "Device " << serialNumber.Quote() << " not found"));
    }

    if (auto opResult =
            GetOperationResult<TOpResult>(serialNumber, idempotenceId))
    {
        STORAGE_INFO(
            "Idempotent " << opName
                          << " NVMe device operation already completed for "
                          << serialNumber.Quote()
                          << ", idempotenceId: " << idempotenceId);

        return *opResult;
    }

    STORAGE_INFO(
        "Starting " << opName << " NVMe device operation for "
                    << serialNumber.Quote()
                    << ", idempotenceId: " << idempotenceId);

    auto op = std::make_shared<TOperation>();
    op->Name = std::move(opName);
    op->IdempotenceId = idempotenceId;
    op->StartTime = Now();

    auto weakSelf = weak_from_this();

    auto future = Executor->Execute(
        [op, weakSelf, fn, serialNumber]() mutable
        {
            op->Cont = RunningCont();

            auto self = weakSelf.lock();
            TFnResult r = self ? std::invoke(fn, self, serialNumber)
                               : ServiceDestroyedError;

            op->FinishTime = Now();
            op->Cont = nullptr;
            return r;
        });

    op->Result = TOpResult{future};
    Operations[serialNumber] = op;

    return future;
}

auto TLocalNVMeService::AcquireDevice(
    const TSerialNumber& serialNumber,
    const TString& idempotenceId) -> TFuture<TAcquireResult>
{
    auto future = StartOperation<TAcquireOperationResult, TAcquireResult>(
        "Acquire",
        &TLocalNVMeService::AcquireDeviceImpl,
        serialNumber,
        idempotenceId);

    if (future.IsReady()) {
        return future;
    }

    // If idempotenceId isn't provided, wait for the operation synchronously.
    if (!idempotenceId) {
        STORAGE_INFO(
            "Waiting for Acquire NVMe device operation to complete "
            "synchronously for "
            << serialNumber.Quote() << ": idempotenceId is not provided");
        return future;
    }

    STORAGE_DEBUG(
        "Acquire NVMe device operation is still in progress for "
        << serialNumber.Quote() << ", idempotenceId: " << idempotenceId);

    ui32 flags = 0;
    SetProtoFlag(flags, NProto::EF_SILENT);

    return MakeFuture<TAcquireResult>(
        MakeError(E_TRY_AGAIN, "Acquire in progress", flags));
}

auto TLocalNVMeService::AcquireDeviceImpl(const TSerialNumber& serialNumber)
    -> TResultOrError<NProto::TNVMeDevice>
{
    auto [device, error] = ReloadDevice(serialNumber);
    if (HasError(error)) {
        return error;
    }

    auto [_, ok] = AcquiredDevices.insert(serialNumber);
    if (!ok) {
        return MakeError(
            E_INVALID_STATE,
            TStringBuilder()
                << "Device " << serialNumber.Quote() << " already acquired");
    }

    UpdateStateCache();

    if (auto error = EnsureLockdown(device); HasError(error)) {
        STORAGE_ERROR(
            "Failed to ensure lockdown on NVMe device "
            << serialNumber.Quote() << ": " << FormatError(error))
        return error;
    }

    if (auto error = BindDeviceToDriver(device, "vfio-pci"); HasError(error)) {
        return error;
    }

    if (!IsVfioDevSupported) {
        return device;
    }

    if (auto [vfioDev, error] = GetVfioDevName(device.GetPCIAddress());
        HasError(error))
    {
        STORAGE_ERROR(
            "Failed to get vfio device for " << device << ": "
                                             << FormatError(error));
    } else {
        device.SetVfioDevName(std::move(vfioDev));
    }

    return device;
}

auto TLocalNVMeService::GetVfioDevName(const TString& pciAddress) const
    -> TResultOrError<TString>
{
    // Binding to vfio-pci completes before the vfio-dev sysfs entry may
    // appear.
    // Retry to avoid racing with asynchronous vfio<N> creation.

    for (ui32 attempt = 0; attempt != VfioDeviceMaxRetries; ++attempt) {
        auto [vfioDevice, error] = SafeExecute<TResultOrError<TString>>(
            [&] { return SysFs->GetVfioDeviceForPCIDevice(pciAddress); });

        if (HasError(error)) {
            return error;
        }

        if (vfioDevice) {
            return vfioDevice;
        }

        STORAGE_DEBUG(
            "vfio device for PCI address "
            << pciAddress << " was not found, retry (attempts: " << attempt + 1
            << "/" << VfioDeviceMaxRetries << ")");

        if (!SleepCont(VfioDeviceRetryDelay)) {
            return ServiceDestroyedError;
        }
    }

    return MakeError(
        E_NOT_FOUND,
        TStringBuilder() << "vfio device for PCI address " << pciAddress
                         << " was not found after " << VfioDeviceMaxRetries
                         << " retries");
}

auto TLocalNVMeService::GetNVMeCtrlPath(const NProto::TNVMeDevice& device) const
    -> TFsPath
{
    const TString& pciAddr = device.GetPCIAddress();
    const TString ctrlName = SysFs->GetNVMeCtrlNameFromPCIAddr(pciAddr);
    if (!ctrlName) {
        ythrow TServiceError(E_NOT_FOUND)
            << "Failed to get controller name for "
            << device.GetSerialNumber().Quote() << " " << pciAddr;
    }

    return TFsPath{"/dev"} / ctrlName;
}

auto TLocalNVMeService::SanitizeNVMeDevice(const NProto::TNVMeDevice& device)
    -> NProto::TError
try {
    STORAGE_INFO("Sanitize " << device.GetSerialNumber().Quote());

    const TFsPath ctrlPath = GetNVMeCtrlPath(device);

    CheckError(NVMeManager->StartSanitize(ctrlPath));

    for (;;) {
        auto [r, error] = NVMeManager->GetSanitizeStatus(ctrlPath);
        CheckError(error);

        STORAGE_DEBUG(
            "Sanitize status for " << device.GetSerialNumber() << ": "
                                   << FormatError(r.Status)
                                   << " progress: " << r.Progress);

        if (!HasError(r.Status)) {
            break;
        }

        if (r.Status.GetCode() != E_TRY_AGAIN) {
            return r.Status;
        }

        if (!SleepCont(SanitizeStatusProbeTimeout)) {
            STORAGE_INFO(
                "Status polling of sanitize operation for "
                << device.GetSerialNumber().Quote() << " was cancelled");

            return ServiceDestroyedError;
        }
    }

    return {};
} catch (const TServiceError& e) {
    return MakeError(e.GetCode(), ToString(e.GetMessage()));
} catch (...) {
    return MakeError(E_FAIL, CurrentExceptionMessage());
}

auto TLocalNVMeService::ResetToSingleNamespace(
    const NProto::TNVMeDevice& device) -> NProto::TError
{
    STORAGE_INFO(
        "Reset NVMe " << device.GetSerialNumber().Quote()
                      << " to single namespace");

    auto [ctrlPath, error] = SafeExecute<TResultOrError<TFsPath>>(
        [&] { return GetNVMeCtrlPath(device); });
    if (HasError(error)) {
        return error;
    }

    auto future = BackgroundExecutor->Execute(
        [nvme = NVMeManager, ctrlPath = std::move(ctrlPath)]
        { return nvme->ResetToSingleNamespace(ctrlPath); });

    return Executor->WaitFor(future);
}

auto TLocalNVMeService::ReleaseDevice(
    const TSerialNumber& serialNumber,
    const TString& idempotenceId) -> TFuture<NProto::TError>
{
    auto future = StartOperation<TReleaseOperationResult, NProto::TError>(
        "Release",
        &TLocalNVMeService::ReleaseDeviceImpl,
        serialNumber,
        idempotenceId);

    if (future.IsReady()) {
        return future;
    }

    // If idempotenceId isn't provided, wait for the operation synchronously.
    if (!idempotenceId) {
        STORAGE_INFO(
            "Waiting for Release NVMe device operation to complete "
            "synchronously for "
            << serialNumber.Quote() << ": idempotenceId is not provided");
        return future;
    }

    STORAGE_DEBUG(
        "Release NVMe device operation is still in progress for "
        << serialNumber.Quote() << ", idempotenceId: " << idempotenceId);

    ui32 flags = 0;
    SetProtoFlag(flags, NProto::EF_SILENT);

    return MakeFuture<NProto::TError>(
        MakeError(E_TRY_AGAIN, "Release in progress", flags));
}

auto TLocalNVMeService::GetDevice(const TSerialNumber& serialNumber)
    -> std::optional<NProto::TNVMeDevice>
{
    const auto* device = Devices.FindPtr(serialNumber);
    if (!device) {
        return std::nullopt;
    }
    return *device;
}

auto TLocalNVMeService::GetLockdownState(
    const NProto::TNVMeDevice& device) const
    -> TResultOrError<NNvme::TLockdownState>
{
    auto r = SafeExecute<TResultOrError<NNvme::TLockdownState>>(
        [&]
        {
            const auto ctrlPath = GetNVMeCtrlPath(device);

            return NVMeManager->GetLockdownState(ctrlPath);
        });

    if (HasError(r)) {
        return MakeError(
            r.GetError().GetCode(),
            TStringBuilder() << "Failed to get NVMe lockdown state for device "
                             << device.GetSerialNumber().Quote() << ": "
                             << FormatError(r.GetError()));
    }

    return r;
}

auto TLocalNVMeService::EnsureLockdown(const NProto::TNVMeDevice& device) const
    -> NProto::TError
{
    const auto lockdownConfig = Config->GetLockdownConfig();

    if (!lockdownConfig) {
        return MakeError(S_FALSE, "Lockdown is not configured");
    }

    const auto& serialNumber = device.GetSerialNumber();

    {
        auto [state, error] = GetLockdownState(device);
        if (HasError(error)) {
            return error;
        }

        if (!state.Supported) {
            STORAGE_INFO(
                "Skip NVMe lockdown on device "
                << serialNumber.Quote() << ": lockdown is not supported");

            return MakeError(S_FALSE, "Lockdown is not supported");
        }

        STORAGE_INFO(
            "Ensuring lockdown on NVMe device "
            << serialNumber.Quote()
            << ", state before: " << FormatLockdownState(state));
    }

    {
        auto error = SafeExecute<NProto::TError>(
            [&]
            {
                const auto ctrlPath = GetNVMeCtrlPath(device);

                return NVMeManager->EnsureLockdown(
                    ctrlPath,
                    {
                        .AllowedAdminOpcodes =
                            lockdownConfig->GetAllowedAdminOpcodes(),
                        .AllowedSetFeatureIds =
                            lockdownConfig->GetAllowedSetFeatureIds(),
                        .BlockLockdownCommand =
                            lockdownConfig->GetBlockLockdownCommand(),
                    });
            });

        if (HasError(error)) {
            return error;
        }
    }

    {
        auto [state, error] = GetLockdownState(device);
        if (HasError(error)) {
            return error;
        }

        STORAGE_INFO(
            "Lockdown ensured on NVMe device "
            << serialNumber.Quote()
            << ", state after: " << FormatLockdownState(state));
    }

    return {};
}

auto TLocalNVMeService::ReleaseDeviceImpl(const TSerialNumber& serialNumber)
    -> NProto::TError
{
    std::optional device = GetDevice(serialNumber);
    if (!device) {
        return MakeError(
            E_NOT_FOUND,
            TStringBuilder()
                << "Device " << serialNumber.Quote() << " not found");
    }

    auto error = SafeExecute<NProto::TError>(
        [&]
        {
            TFileHandle vfioGroup;
            const auto& pciAddr = device->GetPCIAddress();
            if (Config->GetAcquireVfioGroupOnRelease() &&
                SysFs->GetDriverForPCIDevice(pciAddr) == "vfio-pci")
            {
                vfioGroup = SysFs->OpenVfioGroupForPCIDevice(pciAddr);
            }

            // Hold the group fd until unbind completes so another process
            // cannot acquire the VFIO group or bind a cdev to iommufd.
            return BindDeviceToDriver(*device, "nvme");
        });
    if (HasError(error)) {
        return error;
    }

    {
        auto [newDevice, error] = ReloadDevice(serialNumber);
        if (HasError(error)) {
            return error;
        }
        device = newDevice;
    }

    if (auto [state, error] = GetLockdownState(*device); HasError(error)) {
        STORAGE_ERROR(FormatError(error));
    } else {
        STORAGE_INFO(
            "NVMe lockdown state for device "
            << device->GetSerialNumber().Quote() << ": "
            << FormatLockdownState(state));
    }

    if (auto error = SanitizeNVMeDevice(*device); HasError(error)) {
        return error;
    }

    if (auto error = ResetToSingleNamespace(*device); HasError(error)) {
        return error;
    }

    AcquiredDevices.erase(serialNumber);

    UpdateStateCache();

    return {};
}

auto TLocalNVMeService::ListDevices() const -> TVector<NProto::TNVMeDevice>
{
    TVector<NProto::TNVMeDevice> devices(Reserve(Devices.size()));

    for (const auto& [_, device]: Devices) {
        devices.push_back(device);
    }

    SortBy(devices, [](const auto& d) { return d.GetSerialNumber(); });

    return devices;
}

auto TLocalNVMeService::ListDirtyDevices() const -> TVector<NProto::TNVMeDevice>
{
    // A device stays in AcquiredDevices until its sanitize succeeds.
    THashSet<TSerialNumber> dirty = AcquiredDevices;

    for (const auto& [serialNumber, op]: Operations) {
        if (!op->FinishTime) {
            dirty.insert(serialNumber);
        }
    }

    TVector<NProto::TNVMeDevice> devices(Reserve(dirty.size()));

    for (const auto& serialNumber: dirty) {
        if (const auto* device = Devices.FindPtr(serialNumber)) {
            devices.push_back(*device);
        } else {
            // Still acquired, but no longer reported by the provider.
            devices.emplace_back().SetSerialNumber(serialNumber);
        }
    }

    SortBy(devices, [](const auto& d) { return d.GetSerialNumber(); });

    return devices;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

ILocalNVMeServicePtr CreateLocalNVMeService(
    TLocalNVMeConfigPtr config,
    ILoggingServicePtr logging,
    IMonitoringServicePtr monitoring,
    ILocalNVMeDeviceProviderPtr deviceProvider,
    NNvme::INvmeManagerPtr nvmeManager,
    TExecutorPtr executor,
    ITaskQueuePtr backgroundExecutor,
    ISysFsPtr sysFs)
{
    return std::make_shared<TLocalNVMeService>(
        std::move(config),
        std::move(logging),
        std::move(monitoring),
        std::move(deviceProvider),
        std::move(nvmeManager),
        std::move(executor),
        std::move(backgroundExecutor),
        std::move(sysFs));
}

ILocalNVMeServicePtr CreateLocalNVMeService(
    TLocalNVMeConfigPtr config,
    ILoggingServicePtr logging,
    IMonitoringServicePtr monitoring,
    ILocalNVMeDeviceProviderPtr deviceProvider,
    NNvme::INvmeManagerPtr nvmeManager,
    TExecutorPtr executor,
    ITaskQueuePtr backgroundExecutor)
{
    return CreateLocalNVMeService(
        std::move(config),
        std::move(logging),
        std::move(monitoring),
        std::move(deviceProvider),
        std::move(nvmeManager),
        std::move(executor),
        std::move(backgroundExecutor),
        CreateSysFs("/sys", "/dev"));
}

}   // namespace NCloud::NBlockStore
