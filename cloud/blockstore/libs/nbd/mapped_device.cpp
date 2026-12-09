#include "mapped_device.h"

#include <cloud/storage/core/libs/diagnostics/logging.h>

#include <util/generic/yexception.h>
#include <util/string/builder.h>

namespace NCloud::NBlockStore::NBD {

using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

class TMappedDevice final
    : public IDevice
    , public std::enable_shared_from_this<TMappedDevice>
{
private:
    TLog Log;
    const NDeviceMapper::IDeviceMapperPtr Mapper;
    const IDevicePtr NbdDevice;

    TFuture<NProto::TError> StartResult;

public:
    TMappedDevice(
        TLog log,
        NDeviceMapper::IDeviceMapperPtr mapper,
        IDevicePtr nbdDevice)
        : Log(std::move(log))
        , Mapper(std::move(mapper))
        , NbdDevice(std::move(nbdDevice))
    {}

    TFuture<NProto::TError> Start() override
    {
        if (!StartResult.Initialized()) {
            StartResult = MakeFuture()
                .Apply([self = shared_from_this()](const auto&) {
                    auto& Log = self->Log;
                    STORAGE_INFO(
                        "Start backing device " << self->NbdDevice->GetPath());
                    return self->NbdDevice->Start();
                })
                .Apply([self = shared_from_this()](const auto& result) {
                    auto& Log = self->Log;
                    const auto nbdStart = ExtractResponse(result);
                    if (HasError(nbdStart)) {
                        return MakeFuture(nbdStart);
                    }
                    STORAGE_INFO("Start mapped device " << self->GetPath());
                    return self->CreateMapping(nbdStart);
                })
                .Apply([](const auto& result) {
                    return ExtractResponse(result);
                });
        }
        return StartResult;
    }

    TFuture<NProto::TError> Stop(bool deleteDevice) override
    {
        return MakeFuture()
            .Apply([self = shared_from_this(), deleteDevice](const auto&) {
                auto& Log = self->Log;
                STORAGE_INFO(
                    "Stop mapped device "
                    << self->GetPath() << ": delete_device=" << deleteDevice);
                if (deleteDevice) {
                    return self->Mapper->Remove(self->GetPath());
                }
                return MakeFuture(NProto::TError());
            })
            .Apply([self = shared_from_this(), deleteDevice](const auto& result) {
                auto& Log = self->Log;
                const auto error = ExtractResponse(result);
                if (HasError(error)) {
                    return MakeFuture(error);
                }
                STORAGE_INFO(
                    "Stop backing device "
                    << self->NbdDevice->GetPath()
                    << ": delete_device=" << deleteDevice);
                return self->NbdDevice->Stop(deleteDevice);
            })
            .Apply([](const auto& result) {
                return ExtractResponse(result);
            });
    }

    TFuture<NProto::TError> Resize(ui64 bytes) override
    {
        return MakeFuture()
            .Apply([self = shared_from_this(), bytes](const auto&) {
                auto& Log = self->Log;
                STORAGE_INFO(
                    "Resize backing device " << self->NbdDevice->GetPath()
                                             << " to " << bytes << " bytes");
                return self->NbdDevice->Resize(bytes);
            })
            .Apply([self = shared_from_this(), bytes](const auto& result) {
                auto& Log = self->Log;
                const auto error = ExtractResponse(result);
                if (HasError(error)) {
                    return MakeFuture(error);
                }
                STORAGE_INFO(
                    "Resize mapped device " << self->GetPath() << " to "
                                            << bytes << " bytes");
                return self->Mapper->Resize(
                    self->NbdDevice->GetPath(),
                    self->GetPath(),
                    bytes);
            })
            .Apply([](const auto& result) {
                return ExtractResponse(result);
            });
    }

    TString GetPath() const override
    {
        return GetMappedDevicePath(NbdDevice->GetPath());
    }

private:
    TFuture<NProto::TError> CreateMapping(NProto::TError nbdStart)
    {
        return Mapper->Create(NbdDevice->GetPath(), GetPath())
            .Apply([self = shared_from_this(), nbdStart](const auto& result) {
                auto& Log = self->Log;
                auto error = ExtractResponse(result);
                if (!HasError(error)) {
                    return MakeFuture(nbdStart);
                }
                // Create can fail after changing the mapping. Remove it before
                // disconnecting a new NBD device. Preserve both, if device was
                // reused.
                const bool deleteDevice = nbdStart.GetCode() != S_ALREADY;
                STORAGE_ERROR(
                    "Failed to create mapping " << self->GetPath() << ": "
                                                << FormatError(error));
                if (deleteDevice) {
                    STORAGE_INFO("Clean up mapped device " << self->GetPath());
                }
                return self->Stop(deleteDevice).Apply(
                    [self, error = std::move(error)](const auto& result) mutable {
                        auto& Log = self->Log;
                        const auto cleanup = ExtractResponse(result);
                        if (HasError(cleanup)) {
                            STORAGE_ERROR(
                                "Failed to clean up mapped device "
                                << self->GetPath() << ": "
                                << FormatError(cleanup));
                            error.SetMessage(
                                TStringBuilder()
                                << error.GetMessage()
                                << "; cleanup failed: " << FormatError(cleanup));
                        }
                        return error;
                    });
            });
    }
};

////////////////////////////////////////////////////////////////////////////////

class TMappedDeviceFactory final
    : public IDeviceFactory
{
private:
    TLog Log;
    const NDeviceMapper::IDeviceMapperPtr Mapper;
    const IDeviceFactoryPtr NbdFactory;
    const TString NbdPrefix;
    const TString MappedDevicePrefix;
    const bool MapNewDevices;

public:
    TMappedDeviceFactory(
        TLog log,
        NDeviceMapper::IDeviceMapperPtr mapper,
        IDeviceFactoryPtr nbdFactory,
        TString nbdPrefix,
        bool mapNewDevices)
        : Log(std::move(log))
        , Mapper(std::move(mapper))
        , NbdFactory(std::move(nbdFactory))
        , NbdPrefix(std::move(nbdPrefix))
        , MappedDevicePrefix(GetMappedDevicePath(NbdPrefix))
        , MapNewDevices(mapNewDevices)
    {
        Y_ENSURE(NbdPrefix, "Empty NBD device prefix");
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
        auto device = NbdFactory->Create(
            address,
            NbdPrefix + suffix,
            blockCount,
            blockSize);
        return std::make_shared<TMappedDevice>(
            Log,
            Mapper,
            std::move(device));
    }

    IDevicePtr CreateFree(
        const TNetworkAddress& address,
        TString devicePrefix,
        ui64 blockCount,
        ui32 blockSize) override
    {
        auto device = NbdFactory->CreateFree(
            address,
            std::move(devicePrefix),
            blockCount,
            blockSize);
        if (!MapNewDevices) {
            return device;
        }
        return std::make_shared<TMappedDevice>(
            Log,
            Mapper,
            std::move(device));
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IDeviceFactoryPtr CreateMappedDeviceFactory(
    TLog log,
    NDeviceMapper::IDeviceMapperPtr mapper,
    IDeviceFactoryPtr nbdFactory,
    TString nbdDevicePrefix,
    bool mapNewDevices)
{
    return std::make_shared<TMappedDeviceFactory>(
        std::move(log),
        std::move(mapper),
        std::move(nbdFactory),
        std::move(nbdDevicePrefix),
        mapNewDevices);
}

}   // namespace NCloud::NBlockStore::NBD
