#include "journalled_device_manager.h"

#include "journalled_device_adapter.h"

#include <cloud/blockstore/libs/storage/api/disk_agent.h>
#include <cloud/blockstore/libs/storage/disk_agent/model/device_client.h>
#include <cloud/fastshard/libs/journal/server/device_manager.h>

#include <contrib/ydb/library/actors/core/actorsystem.h>

#include <util/string/builder.h>

#include <optional>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;
using namespace NJournalled;
using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

// Fastshard orders writers by generation only, so the mount sequence number of
// the disk agent is never used.
constexpr ui64 DefaultMountSeqNumber = 0;

////////////////////////////////////////////////////////////////////////////////

void CopyHeaders(
    NProto::THeaders& dst,
    const NProto::TDeviceRequestHeaders& src)
{
    dst.SetClientId(src.GetClientId());
    dst.SetRequestTimeout(src.GetRequestTimeout());
}

std::optional<NProto::EVolumeAccessMode> GetVolumeAccessMode(
    NProto::EAccessMode accessMode)
{
    switch (accessMode) {
        case NProto::ACCESS_READ_WRITE:
            return NProto::VOLUME_ACCESS_READ_WRITE;
        case NProto::ACCESS_READ_ONLY:
            return NProto::VOLUME_ACCESS_READ_ONLY;

        default:
            return std::nullopt;
    }
}

////////////////////////////////////////////////////////////////////////////////

class TDeviceManager final: public IDeviceManager
{
private:
    const ITimerPtr Timer;
    const TDeviceClientPtr DeviceClient;
    TActorSystem* ActorSystem = nullptr;
    const TActorId DiskAgentActorId;

public:
    TDeviceManager(
        ITimerPtr timer,
        TDeviceClientPtr deviceClient,
        TActorSystem* actorSystem,
        const TActorId& diskAgentActorId);

    [[nodiscard]] auto AcquireDevice(
        NCloud::NProto::TAcquireDeviceRequest request)
        -> TFuture<NCloud::NProto::TAcquireDeviceResponse> final;

    [[nodiscard]] auto ReleaseDevice(
        NCloud::NProto::TReleaseDeviceRequest request)
        -> TFuture<NCloud::NProto::TReleaseDeviceResponse> final;

    [[nodiscard]] NProto::TError AccessDevice(
        const TString& deviceUUID,
        const TString& clientId,
        NProto::EAccessMode accessMode) final;

    [[nodiscard]] IDevicePtr CreateDevice(
        const TString& deviceUUID,
        TPageRangeRef region,
        ui32 blockSize) final;
};

////////////////////////////////////////////////////////////////////////////////

TDeviceManager::TDeviceManager(
    ITimerPtr timer,
    TDeviceClientPtr deviceClient,
    TActorSystem* actorSystem,
    const TActorId& diskAgentActorId)
    : Timer(std::move(timer))
    , DeviceClient(std::move(deviceClient))
    , ActorSystem(actorSystem)
    , DiskAgentActorId(diskAgentActorId)
{}

auto TDeviceManager::AcquireDevice(
    NCloud::NProto::TAcquireDeviceRequest request)
    -> TFuture<NCloud::NProto::TAcquireDeviceResponse>
{
    const auto accessMode = GetVolumeAccessMode(request.GetAccessMode());
    if (!accessMode) {
        return MakeFuture<NCloud::NProto::TAcquireDeviceResponse>(
            TErrorResponse(
                E_ARGUMENT,
                TStringBuilder()
                    << "unknown access mode: "
                    << static_cast<int>(request.GetAccessMode())));
    }

    auto ev = std::make_unique<TEvDiskAgent::TEvAcquireDevicesRequest>();

    CopyHeaders(*ev->Record.MutableHeaders(), request.GetHeaders());
    ev->Record.AddDeviceUUIDs(request.GetDeviceUUID());
    ev->Record.SetAccessMode(*accessMode);
    ev->Record.SetMountSeqNumber(DefaultMountSeqNumber);
    ev->Record.SetDiskId(request.GetFastshardId());
    ev->Record.SetVolumeGeneration(request.GetGeneration());

    auto future = ActorSystem->Ask<TEvDiskAgent::TEvAcquireDevicesResponse>(
        DiskAgentActorId,
        THolder(ev.release()));

    return future.Apply(
        [](const auto& future)
        {
            NCloud::NProto::TAcquireDeviceResponse response;
            const auto& ev = future.GetValue();
            response.MutableError()->CopyFrom(ev->Record.GetError());

            return response;
        });
}

auto TDeviceManager::ReleaseDevice(
    NCloud::NProto::TReleaseDeviceRequest request)
    -> TFuture<NCloud::NProto::TReleaseDeviceResponse>
{
    auto ev = std::make_unique<TEvDiskAgent::TEvReleaseDevicesRequest>();

    CopyHeaders(*ev->Record.MutableHeaders(), request.GetHeaders());
    ev->Record.AddDeviceUUIDs(request.GetDeviceUUID());
    ev->Record.SetDiskId(request.GetFastshardId());
    ev->Record.SetVolumeGeneration(request.GetGeneration());

    auto future = ActorSystem->Ask<TEvDiskAgent::TEvReleaseDevicesResponse>(
        DiskAgentActorId,
        THolder(ev.release()));

    return future.Apply(
        [](const auto& future)
        {
            NCloud::NProto::TReleaseDeviceResponse response;
            const auto& ev = future.GetValue();
            response.MutableError()->CopyFrom(ev->Record.GetError());

            return response;
        });
}

NProto::TError TDeviceManager::AccessDevice(
    const TString& deviceUUID,
    const TString& clientId,
    NProto::EAccessMode accessMode)
{
    const auto volumeAccessMode = GetVolumeAccessMode(accessMode);
    if (!volumeAccessMode) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder()
                << "unknown access mode: " << static_cast<int>(accessMode));
    }

    auto [_, error] =
        DeviceClient->AccessDevice(deviceUUID, clientId, *volumeAccessMode);
    return error;
}

IDevicePtr TDeviceManager::CreateDevice(
    const TString& deviceUUID,
    TPageRangeRef region,
    ui32 blockSize)
{
    return CreateDeviceAdapter(
        Timer,
        DeviceClient,
        deviceUUID,
        region,
        blockSize);
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IDeviceManagerPtr CreateDeviceManager(
    ITimerPtr timer,
    TDeviceClientPtr deviceClient,
    TActorSystem* actorSystem,
    const TActorId& diskAgentActorId)
{
    return std::make_shared<TDeviceManager>(
        std::move(timer),
        std::move(deviceClient),
        actorSystem,
        diskAgentActorId);
}

}   // namespace NCloud::NBlockStore::NStorage
