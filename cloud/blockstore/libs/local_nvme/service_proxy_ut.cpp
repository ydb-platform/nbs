#include "service_proxy.h"

#include "service.h"

#include <cloud/blockstore/libs/service/service_method.h>

#include <cloud/storage/core/libs/common/proto_helpers.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NBlockStore {

using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TTestBlockStore: public TBlockStoreImpl<TTestBlockStore, IBlockStore>
{
    TStorageBuffer AllocateBuffer(size_t bytesCount) override
    {
        Y_UNUSED(bytesCount);
        return nullptr;
    }

    void Start() override
    {}

    void Stop() override
    {}

    template <typename TMethod>
    TFuture<typename TMethod::TResponse> Execute(
        TCallContextPtr callContext,
        std::shared_ptr<typename TMethod::TRequest> request)
    {
        Y_UNUSED(callContext);
        Y_UNUSED(request);

        if constexpr (std::is_same_v<
                          typename TMethod::TRequest,
                          NProto::TCmsActionRequest>)
        {
            ++CmsActionCalls;
            auto response = CmsActionHandler(*request);
            // The real service moves the request contents away.
            request->Clear();
            return MakeFuture(std::move(response));
        }

        return MakeFuture<typename TMethod::TResponse>(
            TErrorResponse(E_NOT_IMPLEMENTED));
    }

    std::atomic<ui32> CmsActionCalls = 0;

    // Behaves like the Disk Registry for a host it doesn't know.
    std::function<NProto::TCmsActionResponse(const NProto::TCmsActionRequest&)>
        CmsActionHandler = [](const NProto::TCmsActionRequest& request)
    {
        NProto::TCmsActionResponse response;
        for (size_t i = 0; i != request.ActionsSize(); ++i) {
            *response.AddActionResults()->MutableResult() =
                MakeError(E_NOT_FOUND, "agent not found");
        }
        return response;
    };
};

struct TTestLocalNVMeService: public ILocalNVMeService
{
    TVector<NProto::TNVMeDevice> Devices;
    TResultOrError<TVector<NProto::TNVMeDevice>> DirtyDevices =
        TVector<NProto::TNVMeDevice>{};
    std::atomic<ui32> Calls = 0;

    void Start() override
    {}

    void Stop() override
    {}

    [[nodiscard]] auto ListNVMeDevices()
        -> TFuture<TResultOrError<TVector<NProto::TNVMeDevice>>> override
    {
        ++Calls;
        return MakeFuture<TResultOrError<TVector<NProto::TNVMeDevice>>>(
            Devices);
    }

    [[nodiscard]] auto AcquireNVMeDevice(
        const TString& serialNumber,
        const TString& idempotenceId)
        -> TFuture<TResultOrError<NProto::TNVMeDevice>> override
    {
        ++Calls;
        Y_UNUSED(idempotenceId);

        for (const auto& device: Devices) {
            if (device.GetSerialNumber() == serialNumber) {
                return MakeFuture<TResultOrError<NProto::TNVMeDevice>>(device);
            }
        }

        return MakeFuture<TResultOrError<NProto::TNVMeDevice>>(
            MakeError(E_NOT_FOUND));
    }

    [[nodiscard]] auto ReleaseNVMeDevice(
        const TString& serialNumber,
        const TString& idempotenceId) -> TFuture<NProto::TError> override
    {
        ++Calls;
        Y_UNUSED(serialNumber, idempotenceId);

        return MakeFuture(MakeError(S_OK));
    }

    [[nodiscard]] auto ListDirtyNVMeDevices()
        -> TFuture<TResultOrError<TVector<NProto::TNVMeDevice>>> override
    {
        ++Calls;
        return MakeFuture(DirtyDevices);
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TFixture: public NUnitTest::TBaseFixture
{
    const TString HostName = "host-1.example.net";

    std::shared_ptr<TTestBlockStore> TestBlockStore;
    std::shared_ptr<TTestLocalNVMeService> TestLocalNVMeService;
    IBlockStorePtr BlockStore;

    void SetUp(NUnitTest::TTestContext& testContext) override
    {
        Y_UNUSED(testContext);

        TestBlockStore = std::make_shared<TTestBlockStore>();
        TestLocalNVMeService = std::make_shared<TTestLocalNVMeService>();

        NProto::TNVMeDeviceList list;
        ParseProtoTextFromString(
            R"(
            Devices {
                SerialNumber: "NVME_0"
                PCIAddress: "0000:f1:00.0"
                IOMMUGroup: 10
                VfioDevName: "vfio0"
                VendorId: 0x100
                DeviceId: 0x200
                Model: "Test NVMe 1"
            }
            Devices {
                SerialNumber: "NVME_1"
                PCIAddress: "0000:31:00.0"
                VendorId: 0x300
                DeviceId: 0x400
                Model: "Test NVMe 2"
                DeviceState: NVME_DEVICE_STATE_MAINTENANCE
            }
            Devices {
                SerialNumber: "NVME_2"
                PCIAddress: "0000:32:00.0"
                DeviceState: NVME_DEVICE_STATE_OFFLINE
            }
        )",
            list);

        UNIT_ASSERT_VALUES_EQUAL(3, list.DevicesSize());
        TestLocalNVMeService->Devices.assign(
            std::make_move_iterator(list.MutableDevices()->begin()),
            std::make_move_iterator(list.MutableDevices()->end()));

        BlockStore = CreateLocalNVMeServiceProxy(
            std::static_pointer_cast<IBlockStore>(TestBlockStore),
            std::static_pointer_cast<ILocalNVMeService>(TestLocalNVMeService),
            HostName);
    }

    static auto MakeAction(
        NProto::TAction::EType type,
        TString host,
        TString device = {})
    {
        NProto::TAction action;
        action.SetType(type);
        action.SetHost(std::move(host));
        action.SetDevice(std::move(device));
        return action;
    }

    auto CmsAction(TVector<NProto::TAction> actions) const
    {
        auto request = std::make_shared<NProto::TCmsActionRequest>();
        for (auto& action: actions) {
            *request->AddActions() = std::move(action);
        }

        return BlockStore
            ->CmsAction(MakeIntrusive<TCallContext>(), std::move(request))
            .GetValueSync();
    }

    void SetDirtyDevices(const TVector<std::pair<TString, TString>>& devices)
    {
        TVector<NProto::TNVMeDevice> dirty;
        for (const auto& [serialNumber, pciAddr]: devices) {
            auto& device = dirty.emplace_back();
            device.SetSerialNumber(serialNumber);
            device.SetPCIAddress(pciAddr);
        }
        TestLocalNVMeService->DirtyDevices = std::move(dirty);
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TLocalNVMeServiceProxyTest)
{
    Y_UNIT_TEST_F(ShouldListDevices, TFixture)
    {
        auto future = BlockStore->ListNVMeDevices(
            MakeIntrusive<TCallContext>(),
            std::make_shared<NProto::TListNVMeDevicesRequest>());
        auto response = future.GetValueSync();
        SortBy(
            *response.MutableDevices(),
            [](const auto& device) { return device.GetSerialNumber(); });

        UNIT_ASSERT_VALUES_EQUAL(
            TestLocalNVMeService->Devices.size(),
            response.DevicesSize());

        for (size_t i = 0; i != TestLocalNVMeService->Devices.size(); ++i) {
            const auto& expected = TestLocalNVMeService->Devices[i];
            const auto& device = response.GetDevices(i);

            UNIT_ASSERT_VALUES_EQUAL(
                expected.GetSerialNumber(),
                device.GetSerialNumber());

            UNIT_ASSERT_VALUES_EQUAL(
                expected.GetPCIAddress(),
                device.GetPCIAddress());

            UNIT_ASSERT_VALUES_EQUAL(
                static_cast<int>(expected.GetDeviceState()),
                static_cast<int>(device.GetDeviceState()));

            UNIT_ASSERT_VALUES_EQUAL(
                expected.HasIOMMUGroup(),
                device.HasIOMMUGroup());

            if (expected.HasIOMMUGroup()) {
                UNIT_ASSERT_VALUES_EQUAL(
                    expected.GetIOMMUGroup(),
                    device.GetIOMMUGroup());
            }

            UNIT_ASSERT_VALUES_EQUAL(
                expected.HasVfioDevName(),
                device.HasVfioDevName());

            if (expected.HasVfioDevName()) {
                UNIT_ASSERT_VALUES_EQUAL(
                    expected.GetVfioDevName(),
                    device.GetVfioDevName());
            }
        }
    }

    Y_UNIT_TEST_F(ShouldAcquireDevice, TFixture)
    {
        for (const auto& expected: TestLocalNVMeService->Devices) {
            auto request = std::make_shared<NProto::TAcquireNVMeDeviceRequest>();
            request->SetSerialNumber(expected.GetSerialNumber());
            auto future = BlockStore->AcquireNVMeDevice(
                MakeIntrusive<TCallContext>(),
                request);
            const auto& response = future.GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response.GetError().GetCode());
            UNIT_ASSERT_VALUES_EQUAL(
                expected.GetSerialNumber(),
                response.GetDevice().GetSerialNumber());
            UNIT_ASSERT_VALUES_EQUAL(
                static_cast<int>(expected.GetDeviceState()),
                static_cast<int>(response.GetDevice().GetDeviceState()));
        }
    }

    Y_UNIT_TEST_F(ShouldReleaseDevice, TFixture)
    {
        auto request = std::make_shared<NProto::TReleaseNVMeDeviceRequest>();
        request->SetSerialNumber("sn");
        auto future = BlockStore->ReleaseNVMeDevice(
            MakeIntrusive<TCallContext>(),
            request);
        const auto& response = future.GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response.GetError().GetCode());
    }

    Y_UNIT_TEST_F(ShouldNotCheckLocalNVMeForOtherHostsAndActions, TFixture)
    {
        SetDirtyDevices({{"NVME_0", "0000:f1:00.0"}});

        const auto response = CmsAction({
            MakeAction(NProto::TAction::REMOVE_HOST, "host-2.example.net"),
            MakeAction(
                NProto::TAction::REMOVE_DEVICE,
                "host-2.example.net",
                "NVME_0"),
            MakeAction(NProto::TAction::ADD_HOST, HostName),
            MakeAction(NProto::TAction::ADD_DEVICE, HostName, "NVME_0"),
            MakeAction(NProto::TAction::GET_DEPENDENT_DISKS, HostName),
            MakeAction(NProto::TAction::PURGE_HOST, HostName),
        });

        UNIT_ASSERT_VALUES_EQUAL(S_OK, response.GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(6, response.ActionResultsSize());
        for (const auto& result: response.GetActionResults()) {
            UNIT_ASSERT_VALUES_EQUAL(
                E_NOT_FOUND,
                result.GetResult().GetCode());
            UNIT_ASSERT_VALUES_EQUAL(0, result.GetTimeout());
        }

        UNIT_ASSERT_VALUES_EQUAL(1, TestBlockStore->CmsActionCalls.load());
        UNIT_ASSERT_VALUES_EQUAL(0, TestLocalNVMeService->Calls.load());
    }

    Y_UNIT_TEST_F(ShouldRejectRemoveHostWhileDevicesAreDirty, TFixture)
    {
        SetDirtyDevices(
            {{"NVME_0", "0000:f1:00.0"}, {"NVME_2", "0000:32:00.0"}});

        {
            const auto response = CmsAction({
                MakeAction(NProto::TAction::REMOVE_HOST, HostName),
                // The host name is case-insensitive.
                MakeAction(NProto::TAction::REMOVE_HOST, to_upper(HostName)),
            });

            UNIT_ASSERT_VALUES_EQUAL(2, response.ActionResultsSize());
            for (const auto& result: response.GetActionResults()) {
                const auto& error = result.GetResult();
                UNIT_ASSERT_VALUES_EQUAL_C(
                    E_TRY_AGAIN,
                    error.GetCode(),
                    FormatError(error));
                UNIT_ASSERT_STRING_CONTAINS(error.GetMessage(), "NVME_0");
                UNIT_ASSERT_STRING_CONTAINS(error.GetMessage(), "NVME_2");
                UNIT_ASSERT_VALUES_EQUAL(60, result.GetTimeout());
            }
        }

        // All devices are clean: the Disk Registry's answer passes through.
        SetDirtyDevices({});

        {
            const auto response =
                CmsAction({MakeAction(NProto::TAction::REMOVE_HOST, HostName)});

            UNIT_ASSERT_VALUES_EQUAL(1, response.ActionResultsSize());
            UNIT_ASSERT_VALUES_EQUAL(
                E_NOT_FOUND,
                response.GetActionResults(0).GetResult().GetCode());
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                response.GetActionResults(0).GetTimeout());
        }
    }

    Y_UNIT_TEST_F(ShouldRejectRemoveDeviceOnlyForDirtyDevice, TFixture)
    {
        SetDirtyDevices({{"NVME_0", "0000:f1:00.0"}});

        const TVector<std::pair<TString, ui32>> cases = {
            {"NVME_0", E_TRY_AGAIN},
            {"0000:f1:00.0", E_TRY_AGAIN},
            {"0000:F1:00.0", E_TRY_AGAIN},
            {"f1:00.0", E_TRY_AGAIN},
            {"NVME_1", E_NOT_FOUND},
            {"0000:31:00.0", E_NOT_FOUND},
            {"00.0", E_NOT_FOUND},
            {"", E_NOT_FOUND},
        };

        for (const auto& [device, expectedCode]: cases) {
            const auto response = CmsAction({MakeAction(
                NProto::TAction::REMOVE_DEVICE,
                HostName,
                device)});

            UNIT_ASSERT_VALUES_EQUAL(1, response.ActionResultsSize());
            const auto& error = response.GetActionResults(0).GetResult();
            UNIT_ASSERT_VALUES_EQUAL_C(
                expectedCode,
                error.GetCode(),
                device.Quote() << ": " << FormatError(error));
        }
    }

    Y_UNIT_TEST_F(ShouldMergeWithDiskRegistryResults, TFixture)
    {
        SetDirtyDevices({{"NVME_0", "0000:f1:00.0"}});

        TestBlockStore->CmsActionHandler =
            [](const NProto::TCmsActionRequest& request)
        {
            UNIT_ASSERT_VALUES_EQUAL(4, request.ActionsSize());

            NProto::TCmsActionResponse response;

            // The Disk Registry allows the action.
            response.AddActionResults();

            // The Disk Registry has its own dependent disks.
            {
                auto& result = *response.AddActionResults();
                *result.MutableResult() =
                    MakeError(E_TRY_AGAIN, "have dependent disk: vol0");
                result.SetTimeout(3600);
            }

            // The Disk Registry rejects the action for good.
            *response.AddActionResults()->MutableResult() =
                MakeError(E_INVALID_STATE, "invalid state transition");

            // No result for the last action.

            return response;
        };

        const auto response = CmsAction({
            MakeAction(NProto::TAction::REMOVE_HOST, HostName),
            MakeAction(NProto::TAction::REMOVE_HOST, HostName),
            MakeAction(NProto::TAction::REMOVE_HOST, HostName),
            MakeAction(NProto::TAction::REMOVE_DEVICE, HostName, "NVME_0"),
        });

        UNIT_ASSERT_VALUES_EQUAL(4, response.ActionResultsSize());

        {
            const auto& result = response.GetActionResults(0);
            UNIT_ASSERT_VALUES_EQUAL(
                E_TRY_AGAIN,
                result.GetResult().GetCode());
            UNIT_ASSERT_VALUES_EQUAL(60, result.GetTimeout());
        }

        {
            const auto& result = response.GetActionResults(1);
            const auto& error = result.GetResult();
            UNIT_ASSERT_VALUES_EQUAL(E_TRY_AGAIN, error.GetCode());
            UNIT_ASSERT_STRING_CONTAINS(error.GetMessage(), "vol0");
            UNIT_ASSERT_STRING_CONTAINS(error.GetMessage(), "NVME_0");
            UNIT_ASSERT_VALUES_EQUAL(3600, result.GetTimeout());
        }

        UNIT_ASSERT_VALUES_EQUAL(
            E_INVALID_STATE,
            response.GetActionResults(2).GetResult().GetCode());

        UNIT_ASSERT_VALUES_EQUAL(
            E_TRY_AGAIN,
            response.GetActionResults(3).GetResult().GetCode());
    }

    Y_UNIT_TEST_F(ShouldKeepRequestLevelError, TFixture)
    {
        SetDirtyDevices({{"NVME_0", "0000:f1:00.0"}});

        TestBlockStore->CmsActionHandler = [](const auto&)
        {
            NProto::TCmsActionResponse response;
            *response.MutableError() = MakeError(E_REJECTED, "DR is down");
            return response;
        };

        const auto response =
            CmsAction({MakeAction(NProto::TAction::REMOVE_HOST, HostName)});

        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response.GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(0, response.ActionResultsSize());
    }

    Y_UNIT_TEST_F(ShouldRejectRemoveWhenLocalNVMeServiceIsNotReady, TFixture)
    {
        TestLocalNVMeService->DirtyDevices =
            MakeError(E_REJECTED, "Service is not ready");

        const auto response = CmsAction({
            MakeAction(NProto::TAction::REMOVE_HOST, HostName),
            MakeAction(NProto::TAction::REMOVE_DEVICE, HostName, "NVME_1"),
        });

        UNIT_ASSERT_VALUES_EQUAL(2, response.ActionResultsSize());
        for (const auto& result: response.GetActionResults()) {
            const auto& error = result.GetResult();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_TRY_AGAIN,
                error.GetCode(),
                FormatError(error));
            UNIT_ASSERT_STRING_CONTAINS(error.GetMessage(), "not ready");
            UNIT_ASSERT_VALUES_EQUAL(60, result.GetTimeout());
        }
    }
}

}   // namespace NCloud::NBlockStore
