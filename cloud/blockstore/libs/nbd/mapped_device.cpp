#include "mapped_device.h"

#include <cloud/blockstore/libs/diagnostics/critical_events.h>

#include <cloud/storage/core/libs/coroutine/executor.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>

#include <util/generic/hash.h>
#include <util/generic/yexception.h>
#include <util/string/builder.h>

namespace NCloud::NBlockStore::NBD {

using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

template <typename F>
TFuture<NProto::TError> Execute(const TExecutorPtr& executor, F func)
{
    return SafeAsyncExecute([&] {
        return executor->Execute(std::move(func))
            .Apply([](const auto& result) {
                return SafeExecute<NProto::TError>([&] {
                    return result.GetValue();
                });
            });
    });
}

////////////////////////////////////////////////////////////////////////////////

class TMappingQueue
{
private:
    const TExecutorPtr Executor;

    THashMap<TString, TFuture<NProto::TError>> Operations;

public:
    explicit TMappingQueue(TExecutorPtr executor)
        : Executor(std::move(executor))
    {}

    template <typename F>
    TFuture<NProto::TError> Execute(const TString& mappedPath, F func)
    {
        auto& operation = Operations[mappedPath];
        if (!operation.Initialized() || operation.IsReady()) {
            operation = SafeAsyncExecute(func);
        } else {
            operation = operation.Apply(
                [executor = Executor,
                 func = std::move(func)](const auto&) mutable
                {
                    return NBD::Execute(executor, std::move(func));
                });
        }
        return operation;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TMappedDevice final
    : public IDevice
    , public std::enable_shared_from_this<TMappedDevice>
{
private:
    const TExecutorPtr Executor;
    TLog Log;
    const NDeviceMapper::IDeviceMapperPtr Mapper;
    const std::shared_ptr<TMappingQueue> MappingQueue;
    const IDevicePtr NbdDevice;
    const TString NbdDevicePrefix;
    const TString MappedDevicePrefix;
    const bool TemporaryServer;
    const ui64 DeviceSize;

    TFuture<NProto::TError> StartResult;
    TFuture<NProto::TError> StartupRollback;
    bool Stopped = false;

public:
    TMappedDevice(
        TLog log,
        TExecutorPtr executor,
        NDeviceMapper::IDeviceMapperPtr mapper,
        std::shared_ptr<TMappingQueue> mappingQueue,
        IDevicePtr nbdDevice,
        TString nbdDevicePrefix,
        TString mappedDevicePrefix,
        bool temporaryServer,
        ui64 deviceSize)
        : Executor(std::move(executor))
        , Log(std::move(log))
        , Mapper(std::move(mapper))
        , MappingQueue(std::move(mappingQueue))
        , NbdDevice(std::move(nbdDevice))
        , NbdDevicePrefix(std::move(nbdDevicePrefix))
        , MappedDevicePrefix(std::move(mappedDevicePrefix))
        , TemporaryServer(temporaryServer)
        , DeviceSize(deviceSize)
    {}

    TFuture<NProto::TError> Start() override
    {
        if (!StartResult.Initialized()) {
            StartResult = Execute(
                Executor,
                [self = shared_from_this()] {
                    return self->DoStart();
                });
        }
        return StartResult;
    }

    TFuture<NProto::TError> Stop(bool deleteDevice) override
    {
        return Execute(
            Executor,
            [self = shared_from_this(), deleteDevice] {
                return self->DoStop(deleteDevice);
            });
    }

    bool SupportsOnlineResize() const override
    {
        return true;
    }

    TFuture<NProto::TError> Resize(ui64 bytes) override
    {
        return Execute(
            Executor,
            [self = shared_from_this(), bytes] {
                return self->MappingQueue->Execute(
                    self->GetPath(),
                    [self, bytes] {
                        return Execute(self->Executor, [self, bytes] {
                            return self->DoResize(bytes);
                        });
                    });
            });
    }

    TString GetPath() const override
    {
        const auto path = NbdDevice->GetPath();
        if (!path) {
            return {};
        }
        Y_ENSURE(
            path.StartsWith(NbdDevicePrefix),
            "Unexpected NBD device path: " << path);
        return MappedDevicePrefix + path.substr(NbdDevicePrefix.size());
    }

private:
    // Can be used with temporary futures.
    NProto::TError WaitFor(TFuture<NProto::TError> future)
    {
        return SafeExecute<NProto::TError>([this, &future] {
            return Executor->WaitFor(future);
        });
    }

    // Start can fail after changing the mapping. Remove it before
    // disconnecting a new NBD device. Preserve both, if device was reused.
    NProto::TError CleanupFailedStart(
        const TString& mappedPath,
        bool deleteDevice,
        NProto::TError error)
    {
        STORAGE_ERROR(
            "Failed to start mapped device " << mappedPath << ": "
                                             << FormatError(error));
        STORAGE_INFO("Clean up mapped device " << mappedPath);
        NProto::TError cleanup;
        if (deleteDevice) {
            StartupRollback = Stop(true);
            cleanup = WaitFor(StartupRollback);
        } else {
            cleanup = DoStop(false);
        }
        if (HasError(cleanup)) {
            STORAGE_ERROR(
                "Failed to clean up mapped device " << mappedPath << ": "
                                                    << FormatError(cleanup));
            error.SetMessage(
                TStringBuilder() << error.GetMessage() << "; cleanup failed: "
                                 << FormatError(cleanup));
        }
        return error;
    }

    NProto::TError DoStart()
    {
        if (Stopped) {
            return MakeError(E_REJECTED, "Mapped device is stopped");
        }
        // Refuse to start new mapped devices. Falling back to NBD here would
        // persist the raw path and leave the device unmapped.
        if (TemporaryServer && !NbdDevice->GetPath()) {
            return MakeError(
                E_REJECTED,
                "Temporary server can't create mapped devices");
        }
        STORAGE_INFO("Start backing device " << NbdDevice->GetPath());
        const auto nbdStart = WaitFor(NbdDevice->Start());
        if (Stopped) {
            return MakeError(E_REJECTED, "Mapped device is stopped");
        }
        if (HasError(nbdStart)) {
            return nbdStart;
        }
        const auto path = NbdDevice->GetPath();
        const auto mappedPath = GetPath();
        if (TemporaryServer) {
            STORAGE_INFO("Leave mapped device " << mappedPath << " unchanged");
            return nbdStart;
        }
        STORAGE_INFO("Start mapped device " << mappedPath);
        const bool needsResize = (nbdStart.GetCode() == S_ALREADY) && DeviceSize;
        auto error = WaitFor(MappingQueue->Execute(
            mappedPath,
            [=, self = shared_from_this()] {
                if (self->Stopped) {
                    return MakeFuture(
                        MakeError(E_REJECTED, "Mapped device is stopped"));
                }
                auto created = self->Mapper->Create(path, mappedPath);
                if (!needsResize) {
                    return created;
                }
                return created.Apply([=](const auto& future) {
                    const NProto::TError& error = future.GetValue();
                    if (HasError(error)) {
                        return MakeFuture(error);
                    }
                    return Execute(
                        self->Executor,
                        [self] {
                            return self->DoResize(self->DeviceSize);
                        });
                });
            }));
        if (Stopped) {
            return MakeError(E_REJECTED, "Mapped device is stopped");
        }
        if (HasError(error)) {
            const auto removeDevice = nbdStart.GetCode() != S_ALREADY;
            return CleanupFailedStart(
                mappedPath,
                removeDevice,
                std::move(error));
        }
        return nbdStart;
    }

    NProto::TError DoStop(bool deleteDevice)
    {
        if (TemporaryServer && deleteDevice) {
            return MakeError(
                E_REJECTED,
                "Temporary server can't delete mapped devices");
        }
        if (!deleteDevice) {
            Stopped = true;
            // Startup rollback may still be removing the mapping or
            // disconnecting its backing device. Let it finish
            if (StartupRollback.Initialized() && !StartupRollback.IsReady()) {
                WaitFor(StartupRollback);
            }
            // Stop the backing device outside the mapper queue. A pending
            // suspend may need a live NBD connection to drain outstanding I/O.
            return WaitFor(NbdDevice->Stop(false));
        }

        const auto path = NbdDevice->GetPath();
        const auto mappedPath = GetPath();
        STORAGE_INFO("Remove mapped device " << mappedPath);
        const auto error = WaitFor(MappingQueue->Execute(
            mappedPath,
            [self = shared_from_this(), mappedPath] {
                return self->Mapper->Remove(mappedPath);
            }));
        if (HasError(error)) {
            return error;
        }

        STORAGE_INFO("Disconnect backing device " << path);
        return WaitFor(MappingQueue->Execute(
            mappedPath,
            [self = shared_from_this()] {
                return self->NbdDevice->Stop(true);
            }));
    }

    NProto::TError DoResize(ui64 bytes)
    {
        if (TemporaryServer) {
            return MakeError(
                E_REJECTED,
                "Temporary server can't resize mapped devices");
        }
        if (Stopped) {
            return MakeError(E_REJECTED, "Mapped device is stopped");
        }
        const auto path = NbdDevice->GetPath();
        const auto mappedPath = GetPath();
        STORAGE_INFO("Suspend mapped device " << mappedPath);
        auto error = WaitFor(Mapper->Suspend(path, mappedPath));
        if (HasError(error)) {
            return error;
        }

        error = SafeExecute<NProto::TError>([&] {
            if (Stopped) {
                return MakeError(E_REJECTED, "Mapped device is stopped");
            }
            STORAGE_INFO(
                "Resize backing device " << path << " to " << bytes << " bytes");
            const auto error = WaitFor(NbdDevice->Resize(bytes));
            if (Stopped) {
                return MakeError(E_REJECTED, "Mapped device is stopped");
            }
            if (HasError(error)) {
                return error;
            }
            STORAGE_INFO(
                "Resize mapped device " << mappedPath << " to " << bytes
                                        << " bytes");
            return WaitFor(Mapper->Resize(path, mappedPath, bytes));
        });

        // Always attempt to resume, even if resize fails or concurrent
        // Stop(false) causes it to be rejected.
        STORAGE_INFO("Resume mapped device " << mappedPath);
        const auto resumeError = SafeExecute<NProto::TError>([&] {
            return WaitFor(Mapper->Resume(path, mappedPath));
        });
        if (HasError(resumeError)) {
            ReportMappedDeviceResumeError(
                TStringBuilder() << "Failed to resume mapped device "
                                 << mappedPath << ": "
                                 << FormatError(resumeError));
            if (!HasError(error)) {
                return resumeError;
            }
            error.SetMessage(
                TStringBuilder() << error.GetMessage() << "; resume failed: "
                                 << FormatError(resumeError));
        }
        return error;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TMappedDeviceFactory final
    : public IDeviceFactory
{
private:
    const TExecutorPtr Executor;
    TLog Log;
    const NDeviceMapper::IDeviceMapperPtr Mapper;
    const std::shared_ptr<TMappingQueue> MappingQueue;
    const IDeviceFactoryPtr NbdFactory;
    const TString NbdDevicePrefix;
    const TString MappedDevicePrefix;
    const bool MapNewDevices;
    const bool TemporaryServer;

public:
    TMappedDeviceFactory(
        TLog log,
        TExecutorPtr executor,
        NDeviceMapper::IDeviceMapperPtr mapper,
        IDeviceFactoryPtr nbdFactory,
        TString nbdDevicePrefix,
        TString mappedDevicePrefix,
        bool mapNewDevices,
        bool temporaryServer)
        : Executor(std::move(executor))
        , Log(std::move(log))
        , Mapper(std::move(mapper))
        , MappingQueue(std::make_shared<TMappingQueue>(Executor))
        , NbdFactory(std::move(nbdFactory))
        , NbdDevicePrefix(std::move(nbdDevicePrefix))
        , MappedDevicePrefix(std::move(mappedDevicePrefix))
        , MapNewDevices(mapNewDevices)
        , TemporaryServer(temporaryServer)
    {
        Y_ENSURE(NbdDevicePrefix, "Empty NBD device prefix");
        Y_ENSURE(MappedDevicePrefix, "Empty mapped device prefix");
        Y_ENSURE(
            !NbdDevicePrefix.StartsWith(MappedDevicePrefix),
            "NBD device prefix must not start with mapped device prefix");
    }

    IDevicePtr Create(
        const TNetworkAddress& address,
        TString devicePath,
        ui64 blockCount,
        ui32 blockSize) override
    {
        if (!devicePath.StartsWith(MappedDevicePrefix)) {
            return NbdFactory->Create(
                address,
                std::move(devicePath),
                blockCount,
                blockSize);
        }
        const auto suffix = devicePath.substr(MappedDevicePrefix.size());
        // An existing device must only be resized while the mapping is
        // suspended, so the backing device gets no size.
        auto device = NbdFactory->Create(
            address,
            NbdDevicePrefix + suffix,
            0,  // blockCount
            0); // blockSize
        return std::make_shared<TMappedDevice>(
            Log,
            Executor,
            Mapper,
            MappingQueue,
            std::move(device),
            NbdDevicePrefix,
            MappedDevicePrefix,
            TemporaryServer,
            blockCount * blockSize);
    }

    IDevicePtr CreateFree(
        const TNetworkAddress& address,
        TString devicePrefix,
        ui64 blockCount,
        ui32 blockSize) override
    {
        auto device = NbdFactory->CreateFree(
            address,
            devicePrefix,
            blockCount,
            blockSize);
        if (!MapNewDevices) {
            return device;
        }
        return std::make_shared<TMappedDevice>(
            Log,
            Executor,
            Mapper,
            MappingQueue,
            std::move(device),
            std::move(devicePrefix),
            MappedDevicePrefix,
            TemporaryServer,
            blockCount * blockSize);
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IDeviceFactoryPtr CreateMappedDeviceFactory(
    TLog log,
    TExecutorPtr executor,
    NDeviceMapper::IDeviceMapperPtr mapper,
    IDeviceFactoryPtr nbdFactory,
    TString nbdDevicePrefix,
    TString mappedDevicePrefix,
    bool mapNewDevices,
    bool temporaryServer)
{
    return std::make_shared<TMappedDeviceFactory>(
        std::move(log),
        std::move(executor),
        std::move(mapper),
        std::move(nbdFactory),
        std::move(nbdDevicePrefix),
        std::move(mappedDevicePrefix),
        mapNewDevices,
        temporaryServer);
}

}   // namespace NCloud::NBlockStore::NBD
