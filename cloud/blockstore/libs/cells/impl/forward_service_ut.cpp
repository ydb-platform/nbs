#include <cloud/blockstore/libs/cells/iface/forward_service.h>

#include <cloud/blockstore/libs/common/constants.h>
#include <cloud/blockstore/libs/service/overlapping_requests_guard_service.h>
#include <cloud/blockstore/libs/service/service_method.h>
#include <cloud/blockstore/libs/service/service_test.h>
#include <cloud/blockstore/libs/service/split_request_service.h>

#include <cloud/storage/core/libs/diagnostics/logging.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NBlockStore::NCells {

using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TTarget: public TTestService
{
    ui32 Mounts = 0;
    ui32 LinkControls = 0;

    TTarget()
    {
        MountVolumeHandler =
            [this] (std::shared_ptr<NProto::TMountVolumeRequest> request)
        {
            Y_UNUSED(request);
            ++Mounts;
            return MakeFuture(NProto::TMountVolumeResponse());
        };
        UnmountVolumeHandler =
            [] (std::shared_ptr<NProto::TUnmountVolumeRequest> request)
        {
            Y_UNUSED(request);
            return MakeFuture(NProto::TUnmountVolumeResponse());
        };
        DescribeVolumeHandler =
            [] (std::shared_ptr<NProto::TDescribeVolumeRequest> request)
        {
            Y_UNUSED(request);
            return MakeFuture(NProto::TDescribeVolumeResponse());
        };
        ExecuteActionHandler = [this](auto)
        {
            ++LinkControls;
            return MakeFuture(NProto::TExecuteActionResponse());
        };
        UpdateLinkOnFollowerHandler = [this](auto)
        {
            ++LinkControls;
            return MakeFuture(NProto::TUpdateLinkOnFollowerResponse());
        };
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TEnv
{
    std::shared_ptr<TTarget> Authorized = std::make_shared<TTarget>();
    std::shared_ptr<TTarget> Trusted = std::make_shared<TTarget>();
    IBlockStorePtr Service;

    TEnv()
    {
        Service = CreateCellForwardService(
            Authorized,
            Trusted,
            CreateLoggingService("console"),
            ECellIngress::SharedControl);
    }

    void Mount(
        NCloud::NProto::ERequestSource source,
        const TString& cellId)
    {
        auto request = std::make_shared<NProto::TMountVolumeRequest>();
        auto& internal = *request->MutableHeaders()->MutableInternal();
        internal.SetRequestSource(source);
        internal.SetPeer("peer-1");
        if (cellId) {
            request->MutableHeaders()->SetCellId(cellId);
        }
        Service->MountVolume(
            MakeIntrusive<TCallContext>(),
            std::move(request));
    }
};

////////////////////////////////////////////////////////////////////////////////

template <typename TRequest>
auto MakeCopyRequest()
{
    auto request = std::make_shared<TRequest>();
    request->SetDiskId("target");
    auto& headers = *request->MutableHeaders();
    headers.SetClientId(TString(CopyVolumeClientId));
    headers.SetCellId("cell-1");
    headers.SetExactDiskIdMatch(true);
    headers.SetCopyLinkUUID("link");
    return request;
}

// A failed check must not mark the request as an internal copy.
void CheckCopy(
    const IBlockStorePtr& service,
    auto request,
    ui32 expected)
{
    auto ctx = MakeIntrusive<TCallContext>();
    auto future = TBlockStoreAdapter::Execute(
        service.get(),
        ctx,
        std::move(request));
    const auto& response = future.GetValue(TDuration::Seconds(5));
    UNIT_ASSERT_VALUES_EQUAL_C(
        expected,
        response.GetError().GetCode(),
        FormatError(response.GetError()));
    UNIT_ASSERT_EQUAL(expected == S_OK, ctx->IsCellCopy);
}

IBlockStorePtr CreateDataReceiver(const IBlockStorePtr& storage)
{
    // Match the stack used by cell data endpoints without mounting a volume.
    auto service = CreateOverlappingRequestsGuardsService(
        CreateSplitRequestService(storage));
    return CreateCellForwardService(
        service,
        service,
        CreateLoggingService("console"),
        ECellIngress::CellData);
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TCellForwardServiceTest)
{
    Y_UNIT_TEST(ShouldForwardTrustedInterCellMountToTrusted)
    {
        TEnv env;
        env.Mount(NCloud::NProto::SOURCE_SECURE_CONTROL_CHANNEL, "cell-1");
        UNIT_ASSERT_VALUES_EQUAL(1, env.Trusted->Mounts);
        UNIT_ASSERT_VALUES_EQUAL(0, env.Authorized->Mounts);
    }

    Y_UNIT_TEST(ShouldAuthorizeWhenCellIdMissing)
    {
        TEnv env;
        env.Mount(NCloud::NProto::SOURCE_SECURE_CONTROL_CHANNEL, "");
        UNIT_ASSERT_VALUES_EQUAL(0, env.Trusted->Mounts);
        UNIT_ASSERT_VALUES_EQUAL(1, env.Authorized->Mounts);
    }

    Y_UNIT_TEST(ShouldAuthorizeWhenSourceIsNotTrusted)
    {
        TEnv env;
        env.Mount(NCloud::NProto::SOURCE_INSECURE_CONTROL_CHANNEL, "cell-1");
        UNIT_ASSERT_VALUES_EQUAL(0, env.Trusted->Mounts);
        UNIT_ASSERT_VALUES_EQUAL(1, env.Authorized->Mounts);
    }

    Y_UNIT_TEST(ShouldReceiveCellCopyWritesWithoutMount)
    {
        auto storage = std::make_shared<TTestService>();
        auto service = CreateDataReceiver(storage);
        ui32 writes = 0;
        ui32 zeros = 0;
        storage->WriteBlocksLocalHandler = [&](auto request)
        {
            UNIT_ASSERT_VALUES_EQUAL("target", request->GetDiskId());
            UNIT_ASSERT_VALUES_EQUAL(
                "link",
                request->GetHeaders().GetCopyLinkUUID());
            ++writes;
            return MakeFuture(NProto::TWriteBlocksLocalResponse());
        };
        storage->ZeroBlocksHandler = [&](auto)
        {
            ++zeros;
            return MakeFuture(NProto::TZeroBlocksResponse());
        };

        // IC v2 delivers local writes and zeros without a user mount.
        const TString block(4096, 'a');
        auto write = MakeCopyRequest<NProto::TWriteBlocksLocalRequest>();
        write->SetBlockSize(4096);
        write->BlocksCount = 1;
        write->Sglist = TGuardedSgList(
            {TBlockDataRef(block.data(), block.size())});
        CheckCopy(service, std::move(write), S_OK);

        auto zero = MakeCopyRequest<NProto::TZeroBlocksRequest>();
        zero->SetBlocksCount(1);
        CheckCopy(service, std::move(zero), S_OK);

        // A regular write on the same connection still requires a mount.
        auto ordinary = MakeCopyRequest<NProto::TWriteBlocksRequest>();
        ordinary->MutableHeaders()->ClearCopyLinkUUID();
        ordinary->MutableBlocks()->AddBuffers(block);
        CheckCopy(service, std::move(ordinary), E_BS_INVALID_SESSION);
        UNIT_ASSERT_VALUES_EQUAL(1, writes);
        UNIT_ASSERT_VALUES_EQUAL(1, zeros);
    }

    Y_UNIT_TEST(ShouldRejectInvalidCopyMarkersAtCellIngress)
    {
        auto service = CreateDataReceiver(std::make_shared<TTestService>());
        using TWrite = NProto::TWriteBlocksRequest;

        // A mounted client can itself be routed over a cell data connection.
        auto mounted = MakeCopyRequest<TWrite>();
        mounted->SetSessionId("session");
        CheckCopy(service, std::move(mounted), E_UNAUTHORIZED);

        // Copy metadata does not grant read access.
        CheckCopy(service, MakeCopyRequest<NProto::TReadBlocksRequest>(),
                  E_ARGUMENT);
    }

    Y_UNIT_TEST(ShouldKeepSharedChannelSourceChecksForCopyWrites)
    {
        TEnv env;
        ui32 writes = 0;
        env.Trusted->WriteBlocksHandler = [&](auto)
        {
            ++writes;
            return MakeFuture(NProto::TWriteBlocksResponse());
        };
        auto write = [&](NCloud::NProto::ERequestSource source, ui32 expected)
        {
            auto request = MakeCopyRequest<NProto::TWriteBlocksRequest>();
            request->MutableBlocks()->AddBuffers(TString(4096, 'a'));
            auto& internal = *request->MutableHeaders()->MutableInternal();
            internal.SetRequestSource(source);
            CheckCopy(env.Service, std::move(request), expected);
        };

        // The shared path keeps its existing server-stamped source policy.
        write(NCloud::NProto::SOURCE_INSECURE_CONTROL_CHANNEL, E_UNAUTHORIZED);
        write(NCloud::NProto::SOURCE_FD_DATA_CHANNEL, E_UNAUTHORIZED);
        write(NCloud::NProto::SOURCE_SECURE_CONTROL_CHANNEL, S_OK);
        UNIT_ASSERT_VALUES_EQUAL(1, writes);
    }

    Y_UNIT_TEST(ShouldLimitTrustedLinkControlToAddressedCellProxyCalls)
    {
        TEnv env;
        NProto::THeaders headers;
        headers.SetCellId("cell-1");
        headers.SetExactDiskIdMatch(true);
        headers.MutableInternal()->SetRequestSource(
            NCloud::NProto::SOURCE_SECURE_CONTROL_CHANNEL);

        // Both handlers succeed. Check the route rather than the result alone.
        auto checkRoute = [&](auto request, bool trusted)
        {
            const auto before = env.Trusted->LinkControls;
            const auto regular = env.Authorized->LinkControls;
            *request->MutableHeaders() = headers;
            auto future = TBlockStoreAdapter::Execute(
                env.Service.get(), MakeIntrusive<TCallContext>(),
                std::move(request));
            UNIT_ASSERT(!HasError(future.GetValue(TDuration::Seconds(5))));
            UNIT_ASSERT_VALUES_EQUAL(before + trusted,
                                     env.Trusted->LinkControls);
            UNIT_ASSERT_VALUES_EQUAL(regular + !trusted,
                                     env.Authorized->LinkControls);
        };

        auto action =
            [&](const TString& name, const TString& input, bool trusted)
        {
            auto request = std::make_shared<NProto::TExecuteActionRequest>();
            request->SetAction(name);
            request->SetInput(input);
            checkRoute(std::move(request), trusted);
        };

        // Only the peer form of getlinkstatus uses the trusted path.
        const TString peer = R"({"RequestedEndpoint":"Leader"})";
        action("getlinkstatus", peer, true);
        action("getlinkstatus", "{}", false);
        action("getlinkstatus", "{", false);
        action("destroylinksource", "{}", true);
        action("other-action", peer, false);

        using TUpdate = NProto::TUpdateLinkOnFollowerRequest;
        checkRoute(std::make_shared<TUpdate>(), true);

        // CellProxy sets both the destination cell and exact disk matching.
        headers.ClearCellId();
        action("getlinkstatus", peer, false);
        headers.SetCellId("cell-1");
        headers.ClearExactDiskIdMatch();
        action("destroylinksource", "{}", false);

        // Even a well-addressed request needs a trusted source.
        headers.SetExactDiskIdMatch(true);
        headers.MutableInternal()->SetRequestSource(
            NCloud::NProto::SOURCE_INSECURE_CONTROL_CHANNEL);
        action("getlinkstatus", peer, false);
        checkRoute(std::make_shared<TUpdate>(), false);
    }
}

}   // namespace NCloud::NBlockStore::NCells
