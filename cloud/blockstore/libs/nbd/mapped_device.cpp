#include "mapped_device.h"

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
    const DM::IDeviceMapperPtr Mapper;
    const IDevicePtr NbdDevice;

    TFuture<NProto::TError> StartResult;

public:
    TMappedDevice(
        DM::IDeviceMapperPtr mapper,
        IDevicePtr nbdDevice)
        : Mapper(std::move(mapper))
        , NbdDevice(std::move(nbdDevice))
    {}

    TFuture<NProto::TError> Start() override
    {
        if (!StartResult.Initialized()) {
            StartResult = MakeFuture()
                .Apply([self = shared_from_this()](const auto&) {
                    return self->NbdDevice->Start();
                })
                .Apply([self = shared_from_this()](const auto& result) {
                    const auto nbdStart = ExtractResponse(result);
                    if (HasError(nbdStart)) {
                        return MakeFuture(nbdStart);
                    }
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
                if (!deleteDevice) {
                    return self->NbdDevice->Stop(false);
                }
                return
                    self->Mapper->Remove(
                        self->NbdDevice->GetPath(),
                        self->GetPath())
                    .Apply([self](const auto& result) {
                        const auto error = ExtractResponse(result);
                        if (HasError(error)) {
                            return MakeFuture(error);
                        }
                        return self->NbdDevice->Stop(true);
                    });
            })
            .Apply([](const auto& result) {
                return ExtractResponse(result);
            });
    }

    TFuture<NProto::TError> Resize(ui64 bytes) override
    {
        return MakeFuture()
            .Apply([self = shared_from_this(), bytes](const auto&) {
                return self->NbdDevice->Resize(bytes);
            })
            .Apply([self = shared_from_this(), bytes](const auto& result) {
                const auto error = ExtractResponse(result);
                if (HasError(error)) {
                    return MakeFuture(error);
                }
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
                auto error = ExtractResponse(result);
                if (!HasError(error)) {
                    return MakeFuture(nbdStart);
                }
                // Create can fail after changing the mapping. Remove it before
                // disconnecting a new NBD device. Preserve both, if device was
                // reused
                const bool deleteDevice = nbdStart.GetCode() != S_ALREADY;
                return self->Stop(deleteDevice).Apply(
                    [error = std::move(error)](const auto& result) mutable {
                        const auto cleanup = ExtractResponse(result);
                        if (HasError(cleanup)) {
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
    const DM::IDeviceMapperPtr Mapper;
    const IDeviceFactoryPtr NbdFactory;
    const TString NbdPrefix;
    const TString MappedDevicePrefix;
    const bool MapNewDevices;

public:
    TMappedDeviceFactory(
        DM::IDeviceMapperPtr mapper,
        IDeviceFactoryPtr nbdFactory,
        TString nbdPrefix,
        bool mapNewDevices)
        : Mapper(std::move(mapper))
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
            Mapper,
            std::move(device));
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IDeviceFactoryPtr CreateMappedDeviceFactory(
    DM::IDeviceMapperPtr mapper,
    IDeviceFactoryPtr nbdFactory,
    TString nbdDevicePrefix,
    bool mapNewDevices)
{
    return std::make_shared<TMappedDeviceFactory>(
        std::move(mapper),
        std::move(nbdFactory),
        std::move(nbdDevicePrefix),
        mapNewDevices);
}

}   // namespace NCloud::NBlockStore::NBD
