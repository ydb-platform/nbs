#include "client_handler.h"
#include "netlink_device.h"
#include "utils.h"

#include <cloud/storage/core/libs/diagnostics/logging.h>
#include <cloud/storage/core/libs/netlink/socket.h>

#include <linux/nbd-netlink.h>

#include <atomic>
#include <exception>

#include <util/generic/scope.h>
#include <util/stream/mem.h>

namespace NCloud::NBlockStore::NBD {

namespace {

using namespace NThreading;
using namespace NNetlink;

////////////////////////////////////////////////////////////////////////////////

constexpr TStringBuf NBD_DEVICE_PREFIX = "/dev/nbd";

////////////////////////////////////////////////////////////////////////////////

#pragma pack(push, NLMSG_ALIGNTO)

using TNbdStatusRequest = TNetlinkRequest<
    TNetlinkAttribute<NBD_ATTR_INDEX, ui32>>;

struct TNbdStatusResponse {
    TNetlinkHeader Headers;
    ::nlattr NbdDeviceListAttr;
    ::nlattr NbdDeviceItemAttr;
    ::nlattr NbdDeviceIndex;
    ui32 Index;
    ::nlattr NbdDeviceConnectedAttr;
    ui8 Connected;

    void Validate()
    {
        NNetlink::ValidateAttribute(NbdDeviceListAttr, NBD_ATTR_DEVICE_LIST);
        NNetlink::ValidateAttribute(NbdDeviceItemAttr, NBD_DEVICE_ITEM);
        NNetlink::ValidateAttribute(NbdDeviceIndex, NBD_DEVICE_INDEX);
    }
};

template <typename... TPrefix>
using TNbdConnectRequest = TNetlinkRequest<
    TPrefix...,
    TNetlinkAttribute<NBD_ATTR_SIZE_BYTES, ui64>,
    TNetlinkAttribute<NBD_ATTR_BLOCK_SIZE_BYTES, ui64>,
    TNetlinkAttribute<NBD_ATTR_SERVER_FLAGS, ui64>,
    TNetlinkAttribute<NBD_ATTR_TIMEOUT, ui64>,
    TNetlinkAttribute<NBD_ATTR_DEAD_CONN_TIMEOUT, ui64>,
    TNetlinkAttribute<NBD_ATTR_SOCKETS,
        TNetlinkAttribute<NBD_SOCK_ITEM,
            TNetlinkAttribute<NBD_SOCK_FD, ui32>>>>;

using TNbdIndexAttribute = TNetlinkAttribute<NBD_ATTR_INDEX, ui32>;

using TNbdReconfigureRequest = TNetlinkRequest<
    TNetlinkAttribute<NBD_ATTR_INDEX, ui32>,
    TNetlinkAttribute<NBD_ATTR_TIMEOUT, ui64>,
    TNetlinkAttribute<NBD_ATTR_DEAD_CONN_TIMEOUT, ui64>,
    TNetlinkAttribute<NBD_ATTR_SOCKETS,
        TNetlinkAttribute<NBD_SOCK_ITEM,
            TNetlinkAttribute<NBD_SOCK_FD, ui32>>>>;

using TNbdResizeRequest = TNetlinkRequest<
    TNetlinkAttribute<NBD_ATTR_INDEX, ui32>,
    TNetlinkAttribute<NBD_ATTR_SIZE_BYTES, ui64>,
    TNetlinkAttribute<NBD_ATTR_BLOCK_SIZE_BYTES, ui64>>;

struct TNbdConnectResponse {
    TNetlinkHeader Header;
    ::nlattr IndexAttr;
    ui32 Index;

    void Validate()
    {
        NNetlink::ValidateAttribute(IndexAttr, NBD_ATTR_INDEX);
    }
};

using TNbdDisconnectRequest = TNetlinkRequest<
    TNetlinkAttribute<NBD_ATTR_INDEX, ui32>>;

#pragma pack(pop)

////////////////////////////////////////////////////////////////////////////////

class TNetlinkDevice final
    : public IDevice
    , public std::enable_shared_from_this<TNetlinkDevice>
{
private:
    const ITaskQueuePtr Executor;
    const ILoggingServicePtr Logging;
    const TNetworkAddress ConnectAddress;
    const TString DevicePath;
    const TString DevicePrefix;
    const TDuration RequestTimeout;
    const TDuration ConnectionTimeout;
    const ui64 DeviceSize;

    ui16 FamilyId = 0;
    TLog Log;
    IClientHandlerPtr Handler;
    TSocket Socket;
    std::optional<ui32> DeviceIndex;

    TFuture<NProto::TError> StartResult;
    TFuture<NProto::TError> DisconnectResult;
    std::atomic<bool> Stopping = false;

public:
    TNetlinkDevice(
        ILoggingServicePtr logging,
        TNetworkAddress connectAddress,
        TString devicePath,
        TString devicePrefix,
        TDuration requestTimeout,
        TDuration connectionTimeout,
        ITaskQueuePtr executor,
        ui64 deviceSize);

    ~TNetlinkDevice();

    TFuture<NProto::TError> Start() override;
    TFuture<NProto::TError> Stop(bool deleteDevice) override;
    TFuture<NProto::TError> Resize(ui64 deviceSizeInBytes) override;

    TString GetPath() const override;

private:
    TFuture<NProto::TError> StopDevice(bool deleteDevice);
    TFuture<NProto::TError> ConnectOrReconfigure();
    TFuture<NProto::TError> Reconfigure();
    template <typename... TPrefix>
    TFuture<NProto::TError> Connect(TPrefix... prefix);
    bool ShouldDisconnect() const;
    TFuture<NProto::TError> Disconnect();

    TString GetDevice() const;

    void ParseIndex();
    void ConnectSocket();
    void DisconnectSocket();

    NProto::TError MakeNetlinkError(
        TStringBuf operation,
        const std::exception& e) const;
};

////////////////////////////////////////////////////////////////////////////////

TNetlinkDevice::TNetlinkDevice(
        ILoggingServicePtr logging,
        TNetworkAddress connectAddress,
        TString devicePath,
        TString devicePrefix,
        TDuration requestTimeout,
        TDuration connectionTimeout,
        ITaskQueuePtr executor,
        ui64 deviceSize)
    : Executor(std::move(executor))
    , Logging(std::move(logging))
    , ConnectAddress(std::move(connectAddress))
    , DevicePath(std::move(devicePath))
    , DevicePrefix(std::move(devicePrefix))
    , RequestTimeout(requestTimeout)
    , ConnectionTimeout(connectionTimeout)
    , DeviceSize(deviceSize)
{
    Log = Logging->CreateLog("BLOCKSTORE_NBD");
}

TNetlinkDevice::~TNetlinkDevice()
{
    StopDevice(false).GetValueSync();
}

TFuture<NProto::TError> TNetlinkDevice::Start()
{
    if (StartResult.Initialized()) {
        return StartResult;
    }

    StartResult = MakeFuture()
        .Apply([self = shared_from_this()](const auto&) {
            return NNetlink::GetFamilyId(self->Executor, NBD_GENL_FAMILY_NAME);
        })
        .Apply([self = shared_from_this()](const auto& result) {
            self->FamilyId = result.GetValue();
            self->ConnectSocket();
            if (self->DevicePath) {
                self->ParseIndex();
                return self->ConnectOrReconfigure();
            }
            return self->Connect();
        })
        .Apply([self = shared_from_this()](const auto& result) {
            try {
                if (!HasError(result.GetValue())) {
                    auto& Log = self->Log;
                    STORAGE_INFO("connect " << self->GetDevice());
                }
                return result.GetValue();
            } catch (const std::exception& e) {
                return self->MakeNetlinkError("connect", e);
            }
        });

    return StartResult;
}

TFuture<NProto::TError> TNetlinkDevice::Stop(bool deleteDevice)
{
    Stopping = true;
    if (StartResult.Initialized() && !StartResult.IsReady()) {
        // startup may still open the socket or pass it to the kernel. let it
        // finish before closing the socket and potentially disconnecting
        return StartResult.Apply(
            [self = shared_from_this(), deleteDevice](const auto&) {
                return self->StopDevice(deleteDevice);
            });
    }
    return StopDevice(deleteDevice);
}

TFuture<NProto::TError> TNetlinkDevice::StopDevice(bool deleteDevice)
{
    if (static_cast<SOCKET>(Socket) != INVALID_SOCKET) {
        DisconnectSocket();
    }
    if (deleteDevice && ShouldDisconnect()) {
        DisconnectResult = Disconnect();
    }
    if (DisconnectResult.Initialized()) {
        return DisconnectResult;
    }
    return MakeFuture(MakeError(S_OK));
}

// query device status and connect or reconfigure it
TFuture<NProto::TError> TNetlinkDevice::ConnectOrReconfigure()
{
    STORAGE_INFO("query " << GetDevice());
    return NNetlink::Send<TNbdStatusResponse>(
            Executor,
            TNbdStatusRequest(
                FamilyId,
                NBD_CMD_STATUS,
                *DeviceIndex))
        .Apply([self = shared_from_this()](const auto& result) {
            if (result.GetValue().Msg.Connected) {
                return self->Reconfigure();
            }
            return self->Connect(TNbdIndexAttribute(*self->DeviceIndex));
        });
}

TFuture<NProto::TError> TNetlinkDevice::Reconfigure()
{
    // kernel handles size changes before socket replacement, so queue freeze
    // can block on io waiting for reconnect. reconnect first, then resize to
    // apply size change that could have been missed due to restart
    return NNetlink::Send(
            Executor,
            TNbdReconfigureRequest(
                FamilyId,
                NBD_CMD_RECONFIGURE,
                *DeviceIndex,
                RequestTimeout.Seconds(),
                ConnectionTimeout.Seconds(),
                    TNetlinkAttribute<
                        NBD_SOCK_ITEM,
                        TNetlinkAttribute<NBD_SOCK_FD, ui32>>(
                        static_cast<ui32>(Socket))))
        .Apply([self = shared_from_this()](const auto& result) {
            result.TryRethrow();
            if (self->Stopping) {
                return MakeFuture(
                    MakeError(E_REJECTED, "NBD device is stopping"));
            }
            if (!self->DeviceSize) {
                return MakeFuture(MakeError(S_ALREADY));
            }
            return self->Resize(self->DeviceSize)
                .Apply([](const auto& result) {
                    const auto& error = result.GetValue();
                    return HasError(error) ? error : MakeError(S_ALREADY);
                });
        });
}

template <typename... TPrefix>
TFuture<NProto::TError> TNetlinkDevice::Connect(TPrefix... prefix)
{
    const auto& info = Handler->GetExportInfo();
    return NNetlink::Send<TNbdConnectResponse>(
            Executor,
            TNbdConnectRequest<TPrefix...>(
                FamilyId,
                NBD_CMD_CONNECT,
                prefix...,
                static_cast<ui64>(info.Size),
                static_cast<ui64>(info.MinBlockSize),
                static_cast<ui64>(info.Flags),
                RequestTimeout.Seconds(),
                ConnectionTimeout.Seconds(),
                TNetlinkAttribute<
                    NBD_SOCK_ITEM,
                    TNetlinkAttribute<NBD_SOCK_FD, ui32>>(
                    static_cast<ui32>(Socket))))
        .Apply([self = shared_from_this()](const auto& result) {
            self->DeviceIndex = result.GetValue().Msg.Index;
            return MakeError(S_OK);
        });
}

bool TNetlinkDevice::ShouldDisconnect() const
{
    if (!DeviceIndex) {
        return false;
    }
    if (!DisconnectResult.Initialized() || DisconnectResult.HasException()) {
        return true;
    }
    return DisconnectResult.HasValue() && HasError(DisconnectResult.GetValue());
}

TFuture<NProto::TError> TNetlinkDevice::Disconnect()
{
    return MakeFuture()
        .Apply([self = shared_from_this()](const auto&) {
            return NNetlink::Send(
                self->Executor,
                TNbdDisconnectRequest(
                    self->FamilyId,
                    NBD_CMD_DISCONNECT,
                    *self->DeviceIndex));
        })
        .Apply([self = shared_from_this()](const auto& result) {
            try {
                result.TryRethrow();
                auto& Log = self->Log;
                STORAGE_INFO("disconnect " << self->GetDevice());
                return MakeError(S_OK);
            } catch (const std::exception& e) {
                return self->MakeNetlinkError("disconnect", e);
            }
        });
}

TFuture<NProto::TError> TNetlinkDevice::Resize(ui64 deviceSizeInBytes)
{
    if (Stopping) {
        return MakeFuture(MakeError(E_REJECTED, "NBD device is stopping"));
    }

    return MakeFuture()
        .Apply([self = shared_from_this(), deviceSizeInBytes](const auto&) {
            const auto& info = self->Handler->GetExportInfo();
            return NNetlink::Send(
                self->Executor,
                TNbdResizeRequest(
                    self->FamilyId,
                    NBD_CMD_RECONFIGURE,
                    *self->DeviceIndex,
                    deviceSizeInBytes,
                    static_cast<ui64>(info.MinBlockSize)));
        })
        .Apply([self = shared_from_this()](const auto& result) {
            try {
                result.TryRethrow();
                auto& Log = self->Log;
                STORAGE_INFO("resize " << self->GetDevice());
                return MakeError(S_OK);
            } catch (const std::exception& e) {
                return self->MakeNetlinkError("resize", e);
            }
        });
}

TString TNetlinkDevice::GetPath() const
{
    if (DevicePath) {
        return DevicePath;
    }
    if (DeviceIndex) {
        return TStringBuilder() << DevicePrefix << *DeviceIndex;
    }
    return "";
}

TString TNetlinkDevice::GetDevice() const
{
    if (DeviceIndex) {
        return TStringBuilder() << "nbd" << *DeviceIndex;
    }
    return "";
}

void TNetlinkDevice::ParseIndex()
{
    // accept dev/nbd* devices with prefix other than /
    TStringBuf l, r;
    TStringBuf(DevicePath).RSplit(NBD_DEVICE_PREFIX, l, r);

    ui32 index;
    if (!TryFromString(r, index)) {
        STORAGE_THROW_SERVICE_ERROR(E_ARGUMENT)
            << "unable to parse device index";
    }
    DeviceIndex = index;
}

void TNetlinkDevice::ConnectSocket()
{
    STORAGE_DEBUG("connect socket");

    TSocket socket(ConnectAddress);
    if (IsTcpAddress(ConnectAddress)) {
        socket.SetNoDelay(true);
    }

    TSocketInput in(socket);
    TSocketOutput out(socket);

    Handler = CreateClientHandler(Logging);
    Y_ENSURE(Handler->NegotiateClient(in, out));

    Socket = socket;
}

void TNetlinkDevice::DisconnectSocket()
{
    STORAGE_DEBUG("disconnect socket");

    Socket.Close();
}

NProto::TError TNetlinkDevice::MakeNetlinkError(
    TStringBuf operation,
    const std::exception& e) const
{
    const auto* serviceError = dynamic_cast<const TServiceError*>(&e);
    return MakeError(
        serviceError ? serviceError->GetCode() : E_FAIL,
        TStringBuilder()
            << "unable to " << operation << " " << GetDevice()
            << ": " << e.what());
}

////////////////////////////////////////////////////////////////////////////////

class TNetlinkDeviceFactory final
    : public IDeviceFactory
{
private:
    const ILoggingServicePtr Logging;
    const TDuration RequestTimeout;
    const TDuration ConnectionTimeout;
    const ITaskQueuePtr Executor;

public:
    TNetlinkDeviceFactory(
            ILoggingServicePtr logging,
            TDuration requestTimeout,
            TDuration connectionTimeout,
            ITaskQueuePtr executor)
        : Logging(std::move(logging))
        , RequestTimeout(requestTimeout)
        , ConnectionTimeout(connectionTimeout)
        , Executor(std::move(executor))
    {}

    IDevicePtr Create(
        const TNetworkAddress& connectAddress,
        TString devicePath,
        ui64 blockCount,
        ui32 blockSize) override
    {
        return std::make_shared<TNetlinkDevice>(
            Logging,
            connectAddress,
            std::move(devicePath),
            "",
            RequestTimeout,
            ConnectionTimeout,
            Executor,
            blockCount * blockSize);
    }

    IDevicePtr CreateFree(
        const TNetworkAddress& connectAddress,
        TString devicePrefix,
        ui64 blockCount,
        ui32 blockSize) override
    {
        return std::make_shared<TNetlinkDevice>(
            Logging,
            connectAddress,
            "",
            std::move(devicePrefix),
            RequestTimeout,
            ConnectionTimeout,
            Executor,
            blockCount * blockSize);
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IDeviceFactoryPtr CreateNetlinkDeviceFactory(
    ILoggingServicePtr logging,
    TDuration requestTimeout,
    TDuration connectionTimeout,
    ITaskQueuePtr executor)
{
    return std::make_shared<TNetlinkDeviceFactory>(
        std::move(logging),
        requestTimeout,
        connectionTimeout,
        std::move(executor));
}

}   // namespace NCloud::NBlockStore::NBD
