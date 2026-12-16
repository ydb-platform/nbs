#include "switchable_client.h"

#include <cloud/blockstore/libs/service/service_method.h>
#include <cloud/blockstore/libs/service/service_test.h>
#include <cloud/blockstore/libs/storage/model/volume_label.h>

#include <cloud/storage/core/libs/common/helpers.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NBlockStore::NClient {

using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

const TString PrimaryDiskId = "primary_disk";
const TString SecondaryDiskId = "secondary_disk";

const TString PrimarySessionId = "session1";
const TString SecondarySessionId = "session2";

enum class EHandledOn
{
    Primary,
    Secondary,
};

template <typename T>
concept HasSessionId = requires(T& obj) {
    { obj.GetSessionId() } -> std::convertible_to<TString>;
};

struct TTestSessionSwitcher
    : public ISessionSwitcher
    , public std::enable_shared_from_this<TTestSessionSwitcher>
{
    TString DiskId;
    TString NewDiskId;

    TString CellId;
    TString NewCellId;

    void SwitchSession(
        const TSessionLocation& source,
        const TSessionLocation& target) override
    {
        DiskId = source.DiskId;
        NewDiskId = target.DiskId;
        CellId = source.CellId;
        NewCellId = target.CellId;
    }
};

template <typename TRequest, typename TResponse>
class TTestMethod
{
private:
    using TFunc = std::function<NThreading::TFuture<TResponse>(
        std::shared_ptr<TRequest> request)>;

    std::shared_ptr<TTestService> PrimaryClient;
    std::shared_ptr<TTestService> SecondaryClient;

    size_t PrimaryRequestCount = 0;
    size_t SecondaryRequestCount = 0;

public:
    TTestMethod(
        std::shared_ptr<TTestService> primaryClient,
        std::shared_ptr<TTestService> secondaryClient)
        : PrimaryClient(std::move(primaryClient))
        , SecondaryClient(std::move(secondaryClient))

    {
        TFunc primaryHandler = [&](std::shared_ptr<TRequest> request)

        {
            UNIT_ASSERT_VALUES_EQUAL(PrimaryDiskId, request->GetDiskId());

            if constexpr (HasSessionId<TRequest>) {
                UNIT_ASSERT_VALUES_EQUAL(
                    PrimarySessionId,
                    request->GetSessionId());
            }

            ++PrimaryRequestCount;
            TResponse response;
            *response.MutableError() = MakeError(E_ARGUMENT, "some error");
            return MakeFuture(std::move(response));
        };
        PrimaryClient->SetHandler(std::move(primaryHandler));

        TFunc secondaryHandler = [&](std::shared_ptr<TRequest> request)
        {
            UNIT_ASSERT_VALUES_EQUAL(SecondaryDiskId, request->GetDiskId());

            if constexpr (HasSessionId<TRequest>) {
                UNIT_ASSERT_VALUES_EQUAL(
                    SecondarySessionId,
                    request->GetSessionId());
            }

            ++SecondaryRequestCount;
            TResponse response;
            *response.MutableError() =
                MakeError(E_ABORTED, "some another error");
            return MakeFuture(std::move(response));
        };
        SecondaryClient->SetHandler(std::move(secondaryHandler));
    }

    [[nodiscard]] size_t GetPrimaryRequestCount() const
    {
        return PrimaryRequestCount;
    }

    [[nodiscard]] size_t GetSecondaryRequestCount() const
    {
        return SecondaryRequestCount;
    }
};

struct TTestDataPlainMethods
{
    TTestMethod<NProto::TReadBlocksRequest, NProto::TReadBlocksResponse> Read;
    TTestMethod<
        NProto::TReadBlocksLocalRequest,
        NProto::TReadBlocksLocalResponse>
        ReadLocal;
    TTestMethod<NProto::TWriteBlocksRequest, NProto::TWriteBlocksResponse>
        Write;
    TTestMethod<
        NProto::TWriteBlocksLocalRequest,
        NProto::TWriteBlocksLocalResponse>
        WriteLocal;
    TTestMethod<NProto::TZeroBlocksRequest, NProto::TZeroBlocksResponse> Zero;

    TTestDataPlainMethods(
        std::shared_ptr<TTestService> primaryClient,
        std::shared_ptr<TTestService> secondaryClient)
        : Read{primaryClient, secondaryClient}
        , ReadLocal(primaryClient, secondaryClient)
        , Write(primaryClient, secondaryClient)
        , WriteLocal(primaryClient, secondaryClient)
        , Zero(primaryClient, secondaryClient)
    {}
};


template <typename TRequest, typename TResponse>
void Check(
    std::shared_ptr<TTestService> primaryClient,
    std::shared_ptr<TTestService> secondaryClient,
    IBlockStorePtr switchableClient,
    EHandledOn handledOn)
{
    TTestMethod<TRequest, TResponse> testMethod(
        std::move(primaryClient),
        std::move(secondaryClient));

    auto request = std::make_shared<TRequest>();
    request->SetDiskId(PrimaryDiskId);
    if constexpr (HasSessionId<TRequest>) {
        request->SetSessionId(PrimarySessionId);
    }

    auto future = TBlockStoreAdapter::Execute(
        switchableClient.get(),
        MakeIntrusive<TCallContext>(),
        std::move(request));

    const auto& response = future.GetValue(TDuration::Seconds(5));
    UNIT_ASSERT_VALUES_EQUAL(
        handledOn == EHandledOn::Primary ? 1 : 0,
        testMethod.GetPrimaryRequestCount());
    UNIT_ASSERT_VALUES_EQUAL(
        handledOn == EHandledOn::Secondary ? 1 : 0,
        testMethod.GetSecondaryRequestCount());
    UNIT_ASSERT_VALUES_EQUAL_C(
        handledOn == EHandledOn::Primary ? E_ARGUMENT : E_ABORTED,
        response.GetError().GetCode(),
        FormatError(response.GetError()));
}

template <typename TRequest, typename TResponse>
TFuture<TResponse> CheckRequestPaused(
    std::shared_ptr<TTestService> primaryClient,
    std::shared_ptr<TTestService> secondaryClient,
    IBlockStorePtr switchableClient)
{
    TTestMethod<TRequest, TResponse> testMethod(
        std::move(primaryClient),
        std::move(secondaryClient));

    auto request = std::make_shared<TRequest>();
    request->SetDiskId(PrimaryDiskId);
    if constexpr (HasSessionId<TRequest>) {
        request->SetSessionId(PrimarySessionId);
    }

    auto future = TBlockStoreAdapter::Execute(
        switchableClient.get(),
        MakeIntrusive<TCallContext>(),
        std::move(request));

    future.Wait(TDuration::Seconds(0.5));
    UNIT_ASSERT(!future.HasValue());
    UNIT_ASSERT_VALUES_EQUAL(0, testMethod.GetPrimaryRequestCount());
    UNIT_ASSERT_VALUES_EQUAL(0, testMethod.GetSecondaryRequestCount());
    return future;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TSwitchableClientTest)
{
    Y_UNIT_TEST(ShouldForwardRequestsToPrimaryClient)
    {
        auto client1 = std::make_shared<TTestService>();
        auto client2 = std::make_shared<TTestService>();
        auto sessionSwitcher = std::make_shared<TTestSessionSwitcher>();

        auto switchableClient = CreateSwitchableClient(
            CreateLoggingService("console"),
            sessionSwitcher,
            PrimaryDiskId,
            client1,
            {},   // cellId
            {});   // mountRecoveryHandler

        Check<NProto::TReadBlocksRequest, NProto::TReadBlocksResponse>(
            client1,
            client2,
            switchableClient,
            EHandledOn::Primary);
        Check<
            NProto::TReadBlocksLocalRequest,
            NProto::TReadBlocksLocalResponse>(
            client1,
            client2,
            switchableClient,
            EHandledOn::Primary);

        Check<NProto::TWriteBlocksRequest, NProto::TWriteBlocksResponse>(
            client1,
            client2,
            switchableClient,
            EHandledOn::Primary);
        Check<
            NProto::TWriteBlocksLocalRequest,
            NProto::TWriteBlocksLocalResponse>(
            client1,
            client2,
            switchableClient,
            EHandledOn::Primary);
        Check<NProto::TZeroBlocksRequest, NProto::TZeroBlocksResponse>(
            client1,
            client2,
            switchableClient,
            EHandledOn::Primary);

        Check<NProto::TMountVolumeRequest, NProto::TMountVolumeResponse>(
            client1,
            client2,
            switchableClient,
            EHandledOn::Primary);
    }

    void DoShouldPauseAndUnpauseRequests(bool doSwitch)
    {
        auto client1 = std::make_shared<TTestService>();
        auto client2 = std::make_shared<TTestService>();
        auto sessionSwitcher = std::make_shared<TTestSessionSwitcher>();

        auto switchableClient = CreateSwitchableClient(
            CreateLoggingService("console"),
            sessionSwitcher,
            PrimaryDiskId,
            client1,
            {},   // cellId
            {});   // mountRecoveryHandler

        // Disable request forwarding
        switchableClient->BeforeSwitching();

        // Data-plane request should pause
        auto readFuture = CheckRequestPaused<
            NProto::TReadBlocksRequest,
            NProto::TReadBlocksResponse>(client1, client2, switchableClient);
        auto readLocalFuture = CheckRequestPaused<
            NProto::TReadBlocksLocalRequest,
            NProto::TReadBlocksLocalResponse>(
            client1,
            client2,
            switchableClient);
        auto writeFuture = CheckRequestPaused<
            NProto::TWriteBlocksRequest,
            NProto::TWriteBlocksResponse>(client1, client2, switchableClient);
        auto writeLocalFuture = CheckRequestPaused<
            NProto::TWriteBlocksLocalRequest,
            NProto::TWriteBlocksLocalResponse>(
            client1,
            client2,
            switchableClient);
        auto zeroFuture = CheckRequestPaused<
            NProto::TZeroBlocksRequest,
            NProto::TZeroBlocksResponse>(client1, client2, switchableClient);

        // Mount request shouldn't pause
        Check<NProto::TMountVolumeRequest, NProto::TMountVolumeResponse>(
            client1,
            client2,
            switchableClient,
            EHandledOn::Primary);

        if (doSwitch) {
            switchableClient->Switch(
                client2,
                SecondaryDiskId,
                SecondarySessionId);
        }

        TTestDataPlainMethods testMethods{client1, client2};
        // unpause requests
        switchableClient->AfterSwitching();

        auto checkRequest =
            [doSwitch](const auto& future, const auto& testMethod)
        {
            const auto& response = future.GetValue(TDuration::Seconds(5));
            UNIT_ASSERT_VALUES_EQUAL_C(
                doSwitch ? E_ABORTED : E_ARGUMENT,
                response.GetError().GetCode(),
                FormatError(response.GetError()));
            UNIT_ASSERT_VALUES_EQUAL(
                doSwitch ? 0 : 1,
                testMethod.GetPrimaryRequestCount());
            UNIT_ASSERT_VALUES_EQUAL(
                doSwitch ? 1 : 0,
                testMethod.GetSecondaryRequestCount());
        };
        checkRequest(readFuture, testMethods.Read);
        checkRequest(readLocalFuture, testMethods.ReadLocal);
        checkRequest(writeFuture, testMethods.Write);
        checkRequest(writeLocalFuture, testMethods.WriteLocal);
        checkRequest(zeroFuture, testMethods.Zero);
    }

    Y_UNIT_TEST(ShouldPauseAndUnpauseRequestsWithoutSwitching)
    {
        DoShouldPauseAndUnpauseRequests(false);
    }

    Y_UNIT_TEST(ShouldPauseAndUnpauseRequestsWithSwitching)
    {
        DoShouldPauseAndUnpauseRequests(true);
    }

    Y_UNIT_TEST(ShouldForwardRequestsToSecondaryClient)
    {
        auto client1 = std::make_shared<TTestService>();
        auto client2 = std::make_shared<TTestService>();
        auto sessionSwitcher = std::make_shared<TTestSessionSwitcher>();

        auto switchableClient = CreateSwitchableClient(
            CreateLoggingService("console"),
            sessionSwitcher,
            PrimaryDiskId,
            client1,
            {},   // cellId
            {});   // mountRecoveryHandler

        switchableClient->BeforeSwitching();

        // Switch client to secondary client.
        switchableClient->Switch(client2, SecondaryDiskId, SecondarySessionId);

        // Read/Write/Zero requests routed to secondary client
        Check<NProto::TReadBlocksRequest, NProto::TReadBlocksResponse>(
            client1,
            client2,
            switchableClient,
            EHandledOn::Secondary);
        Check<
            NProto::TReadBlocksLocalRequest,
            NProto::TReadBlocksLocalResponse>(
            client1,
            client2,
            switchableClient,
            EHandledOn::Secondary);

        Check<NProto::TWriteBlocksRequest, NProto::TWriteBlocksResponse>(
            client1,
            client2,
            switchableClient,
            EHandledOn::Secondary);
        Check<
            NProto::TWriteBlocksLocalRequest,
            NProto::TWriteBlocksLocalResponse>(
            client1,
            client2,
            switchableClient,
            EHandledOn::Secondary);
        Check<NProto::TZeroBlocksRequest, NProto::TZeroBlocksResponse>(
            client1,
            client2,
            switchableClient,
            EHandledOn::Secondary);

        // Control-plane requests routed to primary client
        Check<NProto::TMountVolumeRequest, NProto::TMountVolumeResponse>(
            client1,
            client2,
            switchableClient,
            EHandledOn::Primary);
    }

    Y_UNIT_TEST(ShouldForwardRequestsToSecondaryClientAfterSwitch)
    {
        auto client1 = std::make_shared<TTestService>();
        auto client2 = std::make_shared<TTestService>();
        auto sessionSwitcher = std::make_shared<TTestSessionSwitcher>();

        auto switchableClient = CreateSwitchableClient(
            CreateLoggingService("console"),
            sessionSwitcher,
            PrimaryDiskId,
            client1,
            {},   // cellId
            {});   // mountRecoveryHandler

        {
            // Switch client to secondary client.
            auto guard = CreateSessionSwitchingGuard(switchableClient);

            // Check request paused after BeforeSwitching() called by guard.
            auto zeroFuture = CheckRequestPaused<
                NProto::TZeroBlocksRequest,
                NProto::TZeroBlocksResponse>(
                client1,
                client2,
                switchableClient);

            // Perform switch
            switchableClient->Switch(
                client2,
                SecondaryDiskId,
                SecondarySessionId);

            // Request should be routed ot secondary immediately since the
            // switch happened.
            Check<NProto::TReadBlocksRequest, NProto::TReadBlocksResponse>(
                client1,
                client2,
                switchableClient,
                EHandledOn::Secondary);

            TTestMethod<NProto::TZeroBlocksRequest, NProto::TZeroBlocksResponse>
                testZeroMethod(client1, client2);

            // guard should call AfterSwitching().
            guard.reset();

            // Check request unpaused
            const auto& response = zeroFuture.GetValue(TDuration::Seconds(5));
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_ABORTED,
                response.GetError().GetCode(),
                FormatError(response.GetError()));
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                testZeroMethod.GetPrimaryRequestCount());
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                testZeroMethod.GetSecondaryRequestCount());
        }

        // Check that the request is routed to secondary client after Switch()
        // and AfterSwitching()
        Check<
            NProto::TReadBlocksLocalRequest,
            NProto::TReadBlocksLocalResponse>(
            client1,
            client2,
            switchableClient,
            EHandledOn::Secondary);

        // Control-plane requests routed to primary client
        Check<NProto::TMountVolumeRequest, NProto::TMountVolumeResponse>(
            client1,
            client2,
            switchableClient,
            EHandledOn::Primary);
    }

    Y_UNIT_TEST(ShouldSwitchSessionIfMountResponseContainsPrincipalDiskId)
    {
        auto client1 = std::make_shared<TTestService>();
        auto sessionSwitcher = std::make_shared<TTestSessionSwitcher>();

        auto switchableClient = CreateSwitchableClient(
            CreateLoggingService("console"),
            sessionSwitcher,
            PrimaryDiskId,
            client1,
            {},   // cellId
            {});   // mountRecoveryHandler

        size_t sessionNum = 0;
        bool setPrincipalDisk = false;
        client1->MountVolumeHandler =
            [&](std::shared_ptr<NProto::TMountVolumeRequest> request)
        {
            UNIT_ASSERT_EQUAL(request->GetDiskId(), PrimaryDiskId);

            NProto::TMountVolumeResponse response;
            response.SetSessionId(ToString(++sessionNum));

            auto& volume = *response.MutableVolume();
            volume.SetDiskId(request->GetDiskId());
            volume.SetBlockSize(DefaultBlockSize);
            volume.SetBlocksCount(100);
            if (setPrincipalDisk) {
                volume.SetPrincipalDiskId(
                    NStorage::GetNextDiskId(request->GetDiskId()));
            }

            return MakeFuture(response);
        };

        {   // If the mount response does not contain the PrincipalDiskId, then
            // the call SwitchSession of ISessionSwitcher should not occur.
            TCallContextPtr callContext = MakeIntrusive<TCallContext>();
            auto request = std::make_shared<NProto::TMountVolumeRequest>();
            request->SetDiskId(PrimaryDiskId);
            auto future =
                switchableClient->MountVolume(callContext, std::move(request));
            const auto& response = future.GetValue();
            UNIT_ASSERT(!HasError(response));
            UNIT_ASSERT_VALUES_EQUAL("", sessionSwitcher->DiskId);
            UNIT_ASSERT_VALUES_EQUAL("", sessionSwitcher->NewDiskId);
        }

        {   // If the mount response contains the PrincipalDiskId, then call
            // SwitchSession of ISessionSwitcher should occur.
            setPrincipalDisk = true;
            TCallContextPtr callContext = MakeIntrusive<TCallContext>();
            auto request = std::make_shared<NProto::TMountVolumeRequest>();
            request->SetDiskId(PrimaryDiskId);
            auto future =
                switchableClient->MountVolume(callContext, std::move(request));
            const auto& response = future.GetValue();
            UNIT_ASSERT(!HasError(response));
            UNIT_ASSERT_VALUES_EQUAL(PrimaryDiskId, sessionSwitcher->DiskId);
            UNIT_ASSERT_VALUES_EQUAL(
                NStorage::GetNextDiskId(PrimaryDiskId),
                sessionSwitcher->NewDiskId);
        }
    }

    Y_UNIT_TEST(ShouldSwitchCellWhenPrincipalDiskIdIsUnchanged)
    {
        // A transfer can change just the cell, leaving the disk id intact.
        auto service = std::make_shared<TTestService>();
        service->MountVolumeHandler = [](auto)
        {
            NProto::TMountVolumeResponse response;
            response.MutableVolume()->SetDiskId("disk");
            response.MutableVolume()->SetPrincipalDiskId("disk");
            response.MutableVolume()->SetPrincipalCellId("cell-b");
            return MakeFuture(std::move(response));
        };

        auto switcher = std::make_shared<TTestSessionSwitcher>();
        auto client = CreateSwitchableClient(
            CreateLoggingService("console"),
            switcher,
            "disk",
            service,
            "cell-a",
            {});   // mountRecoveryHandler
        auto request = std::make_shared<NProto::TMountVolumeRequest>();
        request->SetDiskId("disk");
        client->MountVolume(MakeIntrusive<TCallContext>(), request).GetValue();

        UNIT_ASSERT_VALUES_EQUAL("disk", switcher->DiskId);
        UNIT_ASSERT_VALUES_EQUAL("disk", switcher->NewDiskId);
        UNIT_ASSERT_VALUES_EQUAL("cell-a", switcher->CellId);
        UNIT_ASSERT_VALUES_EQUAL("cell-b", switcher->NewCellId);
    }

    Y_UNIT_TEST(ShouldWaitForMountRecoveryBeforeReturningTheResponse)
    {
        auto service = std::make_shared<TTestService>();
        service->MountVolumeHandler = [](auto)
        {
            return MakeFuture<NProto::TMountVolumeResponse>(
                TErrorResponse(E_NOT_FOUND));
        };
        auto recovery = NewPromise<NProto::TMountVolumeResponse>();
        auto context = MakeIntrusive<TCallContext>();
        ui32 calls = 0;
        auto client = CreateSwitchableClient(
            CreateLoggingService("console"),
            {},
            "disk",
            service,
            "cell-b",
            [&](TCallContextPtr callContext,
                NProto::TMountVolumeResponse response)
            {
                UNIT_ASSERT(context == callContext);
                UNIT_ASSERT_VALUES_EQUAL(
                    E_NOT_FOUND,
                    response.GetError().GetCode());
                ++calls;
                return recovery.GetFuture();
            });

        // The original mount must wait for recovery.
        auto request = std::make_shared<NProto::TMountVolumeRequest>();
        auto result = client->MountVolume(context, request);
        UNIT_ASSERT_VALUES_EQUAL(1, calls);
        UNIT_ASSERT(!result.HasValue());

        NProto::TMountVolumeResponse mounted;
        mounted.SetSessionId("recovered-session");
        recovery.SetValue(mounted);
        UNIT_ASSERT_VALUES_EQUAL(
            "recovered-session",
            result.GetValue(TDuration::Seconds(5)).GetSessionId());
    }
}

}   // namespace NCloud::NBlockStore::NClient
