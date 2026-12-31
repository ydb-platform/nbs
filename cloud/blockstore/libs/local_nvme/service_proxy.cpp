#include "service_proxy.h"

#include <cloud/blockstore/libs/local_nvme/service.h>
#include <cloud/blockstore/libs/service/service_method.h>
#include <cloud/blockstore/public/api/protos/cms.pb.h>
#include <cloud/blockstore/public/api/protos/local_nvme.pb.h>

#include <util/generic/algorithm.h>
#include <util/string/ascii.h>
#include <util/string/builder.h>
#include <util/string/join.h>

namespace NCloud::NBlockStore {

namespace {

using namespace NThreading;

////////////////////////////////////////////////////////////////////////////////

auto GetDeviceDesc(const NProto::TNVMeDevice& device)
{
    NProto::TNVMeDeviceDesc desc;

    desc.SetSerialNumber(device.GetSerialNumber());
    desc.SetPCIAddress(device.GetPCIAddress());
    desc.SetDeviceState(device.GetDeviceState());
    if (device.HasIOMMUGroup()) {
        desc.SetIOMMUGroup(device.GetIOMMUGroup());
    }
    if (device.HasVfioDevName()) {
        desc.SetVfioDevName(device.GetVfioDevName());
    }
    if (device.HasNumaNode()) {
        desc.SetNumaNode(device.GetNumaNode());
    }

    return desc;
}

////////////////////////////////////////////////////////////////////////////////

constexpr TDuration CmsRetryTimeout = TDuration::Minutes(1);

using TDirtyDevices = TResultOrError<TVector<NProto::TNVMeDevice>>;

// `path` is a serial number or a PCI address, with or without the domain.
bool IsSameDevice(const NProto::TNVMeDevice& device, const TString& path)
{
    if (device.GetSerialNumber() == path) {
        return true;
    }

    const TString& pciAddr = device.GetPCIAddress();
    if (!pciAddr || !path) {
        return false;
    }

    if (AsciiEqualsIgnoreCase(pciAddr, path)) {
        return true;
    }

    return Count(path, ':') == 1 &&
           AsciiEqualsIgnoreCase(pciAddr, "0000:" + path);
}

bool IsRemoveAction(const NProto::TAction& action)
{
    return action.GetType() == NProto::TAction::REMOVE_HOST ||
           action.GetType() == NProto::TAction::REMOVE_DEVICE;
}

void ApplyLocalNVMeCheck(
    const NProto::TAction& action,
    const TDirtyDevices& dirtyDevices,
    NProto::TActionResult& actionResult)
{
    TString reason;

    if (HasError(dirtyDevices)) {
        reason = TStringBuilder()
                 << "can't check local NVMe devices: "
                 << FormatError(dirtyDevices.GetError());
    } else {
        TVector<TString> blocking;
        for (const auto& device: dirtyDevices.GetResult()) {
            if (action.GetType() == NProto::TAction::REMOVE_HOST ||
                IsSameDevice(device, action.GetDevice()))
            {
                blocking.push_back(device.GetSerialNumber());
            }
        }

        if (blocking.empty()) {
            return;
        }

        reason = TStringBuilder() << "local NVMe devices require cleanup: "
                                  << JoinSeq(", ", blocking);
    }

    const auto& prevError = actionResult.GetResult();
    const ui32 prevCode = prevError.GetCode();

    // Keep hard rejections from the Disk Registry. E_NOT_FOUND is its answer
    // for hosts and devices it doesn't manage, such as local NVMe.
    if (HasError(prevError) && prevCode != E_TRY_AGAIN &&
        prevCode != E_NOT_FOUND)
    {
        return;
    }

    if (prevCode == E_TRY_AGAIN) {
        reason = TStringBuilder() << prevError.GetMessage() << "; " << reason;
    }

    *actionResult.MutableResult() = MakeError(E_TRY_AGAIN, std::move(reason));
    actionResult.SetTimeout(
        Max<ui32>(actionResult.GetTimeout(), CmsRetryTimeout.Seconds()));
}

bool IsLocalRemoveAction(const NProto::TAction& action, const TString& hostName)
{
    return hostName && IsRemoveAction(action) &&
           AsciiEqualsIgnoreCase(action.GetHost(), hostName);
}

// (index in the request, action)
using TLocalActions = TVector<std::pair<int, NProto::TAction>>;

TLocalActions GetLocalRemoveActions(
    const NProto::TCmsActionRequest& request,
    const TString& hostName)
{
    TLocalActions actions;
    for (int i = 0; i != request.GetActions().size(); ++i) {
        const auto& action = request.GetActions(i);
        if (IsLocalRemoveAction(action, hostName)) {
            actions.emplace_back(i, action);
        }
    }
    return actions;
}

void ApplyLocalNVMeChecks(
    const TLocalActions& localActions,
    const TDirtyDevices& dirtyDevices,
    NProto::TCmsActionResponse& response)
{
    if (HasError(response.GetError())) {
        // The infrastructure retries the whole request.
        return;
    }

    for (const auto& [i, action]: localActions) {
        while (response.GetActionResults().size() <= i) {
            response.AddActionResults();
        }

        ApplyLocalNVMeCheck(
            action,
            dirtyDevices,
            *response.MutableActionResults(i));
    }
}

////////////////////////////////////////////////////////////////////////////////

class TLocalNVMeServiceProxy
    : public TBlockStoreImpl<TLocalNVMeServiceProxy, IBlockStore>
{
private:
    const IBlockStorePtr BlockStoreService;
    const ILocalNVMeServicePtr LocalNVMeService;
    const TString HostName;

public:
    TLocalNVMeServiceProxy(
        IBlockStorePtr blockStoreService,
        ILocalNVMeServicePtr localNVMeService,
        TString hostName)
        : BlockStoreService(std::move(blockStoreService))
        , LocalNVMeService(std::move(localNVMeService))
        , HostName(std::move(hostName))
    {}

    void Start() override
    {
        BlockStoreService->Start();
    }

    void Stop() override
    {
        BlockStoreService->Stop();
    }

    TStorageBuffer AllocateBuffer(size_t bytesCount) override
    {
        return BlockStoreService->AllocateBuffer(bytesCount);
    }

    template <typename TMethod>
    TFuture<typename TMethod::TResponse> Execute(
        TCallContextPtr ctx,
        std::shared_ptr<typename TMethod::TRequest> request)
    {
        return TMethod::Execute(
            BlockStoreService.get(),
            std::move(ctx),
            std::move(request));
    }

    TFuture<NProto::TListNVMeDevicesResponse> ListNVMeDevices(
        TCallContextPtr ctx,
        std::shared_ptr<NProto::TListNVMeDevicesRequest> request) override
    {
        Y_UNUSED(ctx);
        Y_UNUSED(request);

        return LocalNVMeService->ListNVMeDevices().Apply(
            [](const auto& future)
            {
                auto [devices, error] = future.GetValue();

                NProto::TListNVMeDevicesResponse response;
                response.MutableError()->CopyFrom(error);
                for (const auto& device: devices) {
                    *response.AddDevices() = GetDeviceDesc(device);
                }

                return response;
            });
    }

    TFuture<NProto::TAcquireNVMeDeviceResponse> AcquireNVMeDevice(
        TCallContextPtr ctx,
        std::shared_ptr<NProto::TAcquireNVMeDeviceRequest> request) override
    {
        Y_UNUSED(ctx);

        return LocalNVMeService
            ->AcquireNVMeDevice(
                request->GetSerialNumber(),
                request->GetHeaders().GetIdempotenceId())
            .Apply(
                [](const auto& future)
                {
                    const auto& [device, error] = future.GetValue();

                    NProto::TAcquireNVMeDeviceResponse response;
                    response.MutableError()->CopyFrom(error);
                    if (!HasError(error)) {
                        *response.MutableDevice() = GetDeviceDesc(device);
                    }
                    return response;
                });
    }

    TFuture<NProto::TCmsActionResponse> CmsAction(
        TCallContextPtr ctx,
        std::shared_ptr<NProto::TCmsActionRequest> request) override
    {
        // Copy before forwarding: the service below moves the request away.
        auto localActions = GetLocalRemoveActions(*request, HostName);

        auto response =
            BlockStoreService->CmsAction(std::move(ctx), std::move(request));

        if (localActions.empty()) {
            return response;
        }

        auto dirtyDevices = LocalNVMeService->ListDirtyNVMeDevices();

        return dirtyDevices.Apply(
            [localActions = std::move(localActions),
             response = std::move(response)](const auto& dirtyFuture)
            {
                return response.Apply(
                    [localActions,
                     dirtyDevices = dirtyFuture.GetValue()](
                        const auto& responseFuture)
                    {
                        auto result = responseFuture.GetValue();
                        ApplyLocalNVMeChecks(
                            localActions,
                            dirtyDevices,
                            result);
                        return result;
                    });
            });
    }

    TFuture<NProto::TReleaseNVMeDeviceResponse> ReleaseNVMeDevice(
        TCallContextPtr ctx,
        std::shared_ptr<NProto::TReleaseNVMeDeviceRequest> request) override
    {
        Y_UNUSED(ctx);

        return LocalNVMeService
            ->ReleaseNVMeDevice(
                request->GetSerialNumber(),
                request->GetHeaders().GetIdempotenceId())
            .Apply(
                [](const auto& future)
                {
                    NProto::TReleaseNVMeDeviceResponse response;
                    response.MutableError()->CopyFrom(future.GetValue());
                    return response;
                });
    }

};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IBlockStorePtr CreateLocalNVMeServiceProxy(
    IBlockStorePtr blockStoreService,
    ILocalNVMeServicePtr localNVMeService,
    TString hostName)
{
    return std::make_shared<TLocalNVMeServiceProxy>(
        std::move(blockStoreService),
        std::move(localNVMeService),
        std::move(hostName));
}

}   // namespace NCloud::NBlockStore
