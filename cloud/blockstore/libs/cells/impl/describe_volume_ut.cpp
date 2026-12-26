#include "describe_volume.h"

#include "remote_storage.h"

#include <cloud/blockstore/config/cells.pb.h>
#include <cloud/blockstore/config/client.pb.h>
#include <cloud/blockstore/libs/cells/iface/config.h>
#include <cloud/blockstore/libs/client/config.h>
#include <cloud/blockstore/libs/common/constants.h>
#include <cloud/blockstore/libs/service/context.h>

#include <cloud/storage/core/libs/common/scheduler.h>
#include <cloud/storage/core/libs/common/scheduler_test.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>

#include <library/cpp/testing/unittest/registar.h>

#include <contrib/ydb/core/protos/flat_tx_scheme.pb.h>

#include <util/generic/guid.h>
#include <util/generic/string.h>
#include <util/generic/yexception.h>

namespace NCloud::NBlockStore::NCells {

using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TTestServiceClient: public IBlockStore
{
    void Start() override
    {}

    void Stop() override
    {}

    TStorageBuffer AllocateBuffer(size_t bytesCount) override
    {
        Y_UNUSED(bytesCount);
        return {};
    }

#define BLOCKSTORE_IMPLEMENT_METHOD(name, ...)                      \
    std::function<void(const NProto::T##name##Request&)> On##name;  \
    TFuture<NProto::T##name##Response> name(                        \
        TCallContextPtr callContext,                                \
        std::shared_ptr<NProto::T##name##Request> request) override \
    {                                                               \
        Y_UNUSED(callContext);                                      \
        Y_UNUSED(request);                                          \
        ++name##Called;                                             \
        if (On##name) {                                             \
            On##name(*request);                                     \
        }                                                           \
        return name##Promise.GetFuture();                           \
    }                                                               \
    // BLOCKSTORE_IMPLEMENT_METHOD

    BLOCKSTORE_SERVICE(BLOCKSTORE_IMPLEMENT_METHOD)

#undef BLOCKSTORE_IMPLEMENT_METHOD

#define BLOCKSTORE_IMPLEMENT_PROMISE(name, ...)         \
    TPromise<NProto::T##name##Response> name##Promise = \
        NewPromise<NProto::T##name##Response>();        \
    ui32 name##Called = 0;                              \
    // BLOCKSTORE_IMPLEMENT_PROMISE

    BLOCKSTORE_SERVICE(BLOCKSTORE_IMPLEMENT_PROMISE)

#undef BLOCKSTORE_IMPLEMENT_PROMISE
};

std::shared_ptr<TTestServiceClient> CreateService()
{
    auto service = std::make_shared<TTestServiceClient>();

    auto describeCheck = [](const NProto::TDescribeVolumeRequest& req)
    {
        UNIT_ASSERT_C(
            req.GetHeaders().HasInternal(),
            "Internal should be set");
        UNIT_ASSERT_VALUES_UNEQUAL("", req.GetHeaders().GetCellId());
    };

    service->OnDescribeVolume = describeCheck;
    return service;
}

std::shared_ptr<TTestServiceClient> CreateCellEndpoint(
    const TString& cellId,
    const TString& host,
    TCellHostEndpointsByCellId& endpoints)
{
    auto describeCheck = [](const NProto::TDescribeVolumeRequest& req)
    {
        UNIT_ASSERT_C(
            !req.GetHeaders().HasInternal(),
            "Internal should not be set");
        UNIT_ASSERT_VALUES_UNEQUAL("", req.GetHeaders().GetCellId());
    };

    auto clientAppConfig = std::make_shared<NClient::TClientAppConfig>();
    auto service = std::make_shared<TTestServiceClient>();
    service->OnDescribeVolume = describeCheck;
    endpoints[cellId].emplace_back(
        clientAppConfig,
        host,
        service,
        CreateRemoteStorage(service, nullptr));
    return service;
}

NProto::TDescribeVolumeRequest CreateDescribeRequest()
{
    NProto::TDescribeVolumeRequest request;
    request.MutableHeaders()->CopyFrom(NProto::THeaders());
    *request.MutableHeaders()->MutableInternal()->MutableAuthToken() = "auth";
    return request;
}

// Drives PrepareMonitoringDescribe synchronously the way the mon search actor
// drives it asynchronously: fires each target, folds ready answers, and treats
// a target whose promise is not set as a timeout.
TVector<TCellDescribeResult> RunMonitoringDescribe(
    const NProto::TDescribeVolumeRequest& request,
    const TVector<TString>& cellIds,
    const TCellHostEndpointsByCellId& endpoints,
    const IBlockStorePtr& localService)
{
    auto plan = PrepareMonitoringDescribe(cellIds, endpoints, localService);
    for (const auto& target: plan.Targets) {
        auto future = target.Service->DescribeVolume(
            MakeIntrusive<TCallContext>(),
            PrepareCellDescribeRequest(request, target.CellId));
        auto& result = plan.Results[target.ResultIndex];
        if (future.HasValue()) {
            ApplyDescribeResponse(result, target.Fqdn, future.GetValue());
        } else {
            ApplyDescribeTimeout(result);
        }
    }
    return plan.Results;
}

////////////////////////////////////////////////////////////////////////////////

using TDescribeResponse = NProto::TDescribeVolumeResponse;

TDescribeResponse MakeVolume(const TString& id, const TString& source = {})
{
    NProto::TDescribeVolumeResponse response;
    auto& volume = *response.MutableVolume();
    volume.SetDiskId(id);
    if (source) {
        (*volume.MutableTags())[TString(SourceDiskIdTagName)] = source;
    }
    return response;
}

TDescribeResponse DescribeCopy(
    const TString& diskId,
    TVector<TDescribeResponse> replies,
    bool remote = false,
    bool exact = false)
{
    TCellHostEndpointsByCellId endpoints;
    auto local = CreateService();
    auto peer = CreateCellEndpoint("peer", "host", endpoints);
    const auto& host = remote ? peer : local;
    const auto& other = remote ? local : peer;
    const auto missing =
        ErrorResponse<TDescribeResponse>(E_NOT_FOUND, "missing");
    other->DescribeVolumePromise.SetValue(missing);
    if (remote) {
        // A second host in the same cell may still see neither volume.
        auto stale = CreateCellEndpoint("peer", "stale", endpoints);
        stale->DescribeVolumePromise.SetValue(missing);
    }

    // Only the host that found the follower should see the exact lookup.
    const TString sourceId = diskId == "disk" ? "disk-copy" : "disk";
    auto checkHeaders = host->OnDescribeVolume;
    host->OnDescribeVolume = [&](const NProto::TDescribeVolumeRequest& req)
    {
        checkHeaders(req);
        const auto i = host->DescribeVolumeCalled - 1;
        UNIT_ASSERT(i < replies.size());
        UNIT_ASSERT_VALUES_EQUAL(i == 0 ? diskId : sourceId, req.GetDiskId());
        UNIT_ASSERT_VALUES_EQUAL(
            exact || i != 0,
            req.GetHeaders().GetExactDiskIdMatch());

        // Ready futures exercise inline completion of follow-up requests.
        host->DescribeVolumePromise = NewPromise<TDescribeResponse>();
        host->DescribeVolumePromise.SetValue(std::move(replies[i]));
    };

    auto request = CreateDescribeRequest();
    request.SetDiskId(diskId);
    request.MutableHeaders()->SetExactDiskIdMatch(exact);
    NProto::TCellsConfig config;
    config.AddCells()->SetCellId("peer");
    TBootstrap bootstrap;
    bootstrap.Logging = CreateLoggingService("console");
    bootstrap.Scheduler = CreateScheduler();
    bootstrap.Scheduler->Start();
    Y_DEFER
    {
        bootstrap.Scheduler->Stop();
    };

    auto future = DescribeVolume(
        TCellsConfig(config),
        request,
        local,
        endpoints,
        false,
        bootstrap);
    auto result = future.GetValue(TDuration::Seconds(2));
    UNIT_ASSERT_VALUES_EQUAL(replies.size(), host->DescribeVolumeCalled);
    UNIT_ASSERT_VALUES_EQUAL(1, other->DescribeVolumeCalled);
    return result;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TDescribeVolumeTest)
{
    Y_UNIT_TEST(ShouldDescribeRemoteVolume)
    {
        TCellHostEndpointsByCellId endpoints;

        NProto::TCellsConfig cellsProto;
        cellsProto.AddCells()->SetCellId("cell1");
        cellsProto.AddCells()->SetCellId("cell2");
        TCellsConfig config(cellsProto);

        auto s1h1Client = CreateCellEndpoint("cell1", "s1h1", endpoints);
        auto s2h1Client = CreateCellEndpoint("cell2", "s2h1", endpoints);

        auto request = CreateDescribeRequest();
        request.SetDiskId("cell1disk");

        auto localService = CreateService();

        TBootstrap bootstrap;
        bootstrap.Logging = CreateLoggingService("console");
        bootstrap.Scheduler = CreateScheduler();
        bootstrap.Scheduler->Start();
        Y_DEFER { bootstrap.Scheduler->Stop(); };

        auto response = DescribeVolume(
            config,
            request,
            localService,
            endpoints,
            false,
            bootstrap);

        UNIT_ASSERT_VALUES_EQUAL(1, s1h1Client->DescribeVolumeCalled);
        UNIT_ASSERT_VALUES_EQUAL(1, s2h1Client->DescribeVolumeCalled);
        UNIT_ASSERT_VALUES_EQUAL(1, localService->DescribeVolumeCalled);

        NProto::TDescribeVolumeResponse msg;
        s1h1Client->DescribeVolumePromise.SetValue(std::move(msg));

        const auto& describeResponse = response.GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL("cell1", describeResponse.GetCellId());
    }

    Y_UNIT_TEST(ShouldIgnoreVolumeWithSourceDiskIdTag)
    {
        TCellHostEndpointsByCellId endpoints;

        NProto::TCellsConfig cellsProto;
        cellsProto.AddCells()->SetCellId("cell1");
        cellsProto.AddCells()->SetCellId("cell2");
        TCellsConfig config(cellsProto);

        auto s1h1Client = CreateCellEndpoint("cell1", "s1h1", endpoints);
        auto s2h1Client = CreateCellEndpoint("cell2", "s2h1", endpoints);

        auto request = CreateDescribeRequest();
        request.SetDiskId("celldisk");

        auto localService = CreateService();

        TBootstrap bootstrap;
        bootstrap.Logging = CreateLoggingService("console");
        bootstrap.Scheduler = CreateScheduler();
        bootstrap.Scheduler->Start();
        Y_DEFER { bootstrap.Scheduler->Stop(); };

        auto response = DescribeVolume(
            config,
            request,
            localService,
            endpoints,
            false,
            bootstrap);

        UNIT_ASSERT_VALUES_EQUAL(1, s1h1Client->DescribeVolumeCalled);
        UNIT_ASSERT_VALUES_EQUAL(1, s2h1Client->DescribeVolumeCalled);
        UNIT_ASSERT_VALUES_EQUAL(1, localService->DescribeVolumeCalled);

        {
            NProto::TDescribeVolumeResponse msg;
            (*msg.MutableVolume()->MutableTags())[TString(SourceDiskIdTagName)] = "source_disk_id";
            s1h1Client->DescribeVolumePromise.SetValue(std::move(msg));
        }

        {
            NProto::TDescribeVolumeResponse msg;
            (*msg.MutableVolume()->MutableTags())[TString(SourceDiskIdTagName)] = "source_disk_id";
            s2h1Client->DescribeVolumePromise.SetValue(std::move(msg));
        }

        {
            NProto::TDescribeVolumeResponse msg;
            (*msg.MutableVolume()->MutableTags())[TString(SourceDiskIdTagName)] = "source_disk_id";
            localService->DescribeVolumePromise.SetValue(std::move(msg));
        }

        const auto& describeResponse = response.GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(
            E_NOT_FOUND,
            describeResponse.GetError().GetCode());
    }

    Y_UNIT_TEST(ShouldDescribeLocalVolume)
    {
        TCellHostEndpointsByCellId endpoints;

        NProto::TCellsConfig cellsProto;
        cellsProto.AddCells()->SetCellId("cell1");
        cellsProto.AddCells()->SetCellId("cell2");
        TCellsConfig config(cellsProto);

        auto s1h1Client = CreateCellEndpoint("cell1", "s1h1", endpoints);
        auto s2h1Client = CreateCellEndpoint("cell2", "s2h1", endpoints);

        auto request = CreateDescribeRequest();
        request.SetDiskId("localdisk");

        auto localService = CreateService();

        TBootstrap bootstrap;
        bootstrap.Logging = CreateLoggingService("console");
        bootstrap.Scheduler = CreateScheduler();
        bootstrap.Scheduler->Start();
        Y_DEFER { bootstrap.Scheduler->Stop(); };

        auto response = DescribeVolume(
            config,
            request,
            localService,
            endpoints,
            false,
            bootstrap);

        UNIT_ASSERT_VALUES_EQUAL(1, s1h1Client->DescribeVolumeCalled);
        UNIT_ASSERT_VALUES_EQUAL(1, s2h1Client->DescribeVolumeCalled);
        UNIT_ASSERT_VALUES_EQUAL(1, localService->DescribeVolumeCalled);

        NProto::TDescribeVolumeResponse msg;
        localService->DescribeVolumePromise.SetValue(std::move(msg));

        const auto& describeResponse = response.GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL("", describeResponse.GetCellId());
    }

    Y_UNIT_TEST(ShouldReturnFatalErrorIfVolumeIsAbsent)
    {
        TCellHostEndpointsByCellId endpoints;

        NProto::TCellsConfig cellsProto;
        cellsProto.AddCells()->SetCellId("cell1");
        cellsProto.AddCells()->SetCellId("cell2");
        TCellsConfig config(cellsProto);

        auto s1h1Client = CreateCellEndpoint("cell1", "s1h1", endpoints);
        auto s2h1Client = CreateCellEndpoint("cell2", "s2h1", endpoints);

        auto request = CreateDescribeRequest();
        request.SetDiskId("celldisk");

        auto localService = CreateService();

        TBootstrap bootstrap;
        bootstrap.Logging = CreateLoggingService("console");
        bootstrap.Scheduler = CreateScheduler();
        bootstrap.Scheduler->Start();
        Y_DEFER { bootstrap.Scheduler->Stop(); };

        auto response = DescribeVolume(
            config,
            request,
            localService,
            endpoints,
            false,
            bootstrap);

        UNIT_ASSERT_VALUES_EQUAL(1, s1h1Client->DescribeVolumeCalled);
        UNIT_ASSERT_VALUES_EQUAL(1, s2h1Client->DescribeVolumeCalled);
        UNIT_ASSERT_VALUES_EQUAL(1, localService->DescribeVolumeCalled);

        {
            NProto::TDescribeVolumeResponse msg;
            *msg.MutableError() = std::move(MakeError(E_NOT_FOUND, "lost"));
            s1h1Client->DescribeVolumePromise.SetValue(std::move(msg));
        }

        {
            NProto::TDescribeVolumeResponse msg;
            *msg.MutableError() = std::move(MakeError(E_NOT_FOUND, "lost"));
            s2h1Client->DescribeVolumePromise.SetValue(std::move(msg));
        }

        {
            NProto::TDescribeVolumeResponse msg;
            *msg.MutableError() = std::move(MakeError(E_NOT_FOUND, "lost"));
            localService->DescribeVolumePromise.SetValue(std::move(msg));
        }

        const auto& describeResponse = response.GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(
            E_NOT_FOUND,
            describeResponse.GetError().GetCode());
    }

    Y_UNIT_TEST(ShouldReturnRetriableErrorIfAtLeastOneCellIsNotReachable)
    {
        TCellHostEndpointsByCellId endpoints;

        NProto::TCellsConfig cellsProto;
        cellsProto.AddCells()->SetCellId("cell1");
        cellsProto.AddCells()->SetCellId("cell2");
        TCellsConfig config(cellsProto);

        auto s1h1Client = CreateCellEndpoint("cell1", "s1h1", endpoints);
        auto s2h1Client = CreateCellEndpoint("cell2", "s2h1", endpoints);

        auto request = CreateDescribeRequest();
        request.SetDiskId("celldisk");

        auto localService = CreateService();

        TBootstrap bootstrap;
        bootstrap.Logging = CreateLoggingService("console");
        bootstrap.Scheduler = CreateScheduler();
        bootstrap.Scheduler->Start();
        Y_DEFER { bootstrap.Scheduler->Stop(); };

        auto response = DescribeVolume(
            config,
            request,
            localService,
            endpoints,
            false,
            bootstrap);

        UNIT_ASSERT_VALUES_EQUAL(1, s1h1Client->DescribeVolumeCalled);
        UNIT_ASSERT_VALUES_EQUAL(1, s2h1Client->DescribeVolumeCalled);
        UNIT_ASSERT_VALUES_EQUAL(1, localService->DescribeVolumeCalled);

        {
            NProto::TDescribeVolumeResponse msg;
            *msg.MutableError() = std::move(MakeError(E_NOT_FOUND, "lost"));
            s1h1Client->DescribeVolumePromise.SetValue(std::move(msg));
        }

        {
            NProto::TDescribeVolumeResponse msg;
            *msg.MutableError() =
                std::move(MakeError(E_GRPC_UNAVAILABLE, "connection lost"));
            s2h1Client->DescribeVolumePromise.SetValue(std::move(msg));
        }

        {
            NProto::TDescribeVolumeResponse msg;
            *msg.MutableError() = std::move(MakeError(E_NOT_FOUND, "lost"));
            localService->DescribeVolumePromise.SetValue(std::move(msg));
        }

        const auto& describeResponse = response.GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            describeResponse.GetError().GetCode());
    }

    Y_UNIT_TEST(ShouldReturnRetribleErrorIfAtLeastOneCellUnavailable)
    {
        TCellHostEndpointsByCellId endpoints;

        NProto::TCellsConfig cellsProto;
        cellsProto.AddCells()->SetCellId("cell1");
        TCellsConfig config(cellsProto);

        auto s1h1Client = CreateCellEndpoint("cell1", "s1h1", endpoints);

        auto request = CreateDescribeRequest();
        request.SetDiskId("celldisk");

        auto localService = CreateService();

        TBootstrap bootstrap;
        bootstrap.Logging = CreateLoggingService("console");
        bootstrap.Scheduler = CreateScheduler();
        bootstrap.Scheduler->Start();
        Y_DEFER { bootstrap.Scheduler->Stop(); };

        auto response = DescribeVolume(
            config,
            request,
            localService,
            endpoints,
            true,
            bootstrap);

        UNIT_ASSERT_VALUES_EQUAL(1, s1h1Client->DescribeVolumeCalled);
        UNIT_ASSERT_VALUES_EQUAL(1, localService->DescribeVolumeCalled);

        {
            NProto::TDescribeVolumeResponse msg;
            *msg.MutableError() = std::move(MakeError(E_NOT_FOUND, "lost"));
            s1h1Client->DescribeVolumePromise.SetValue(std::move(msg));
        }

        {
            NProto::TDescribeVolumeResponse msg;
            *msg.MutableError() = std::move(MakeError(E_NOT_FOUND, "lost"));
            localService->DescribeVolumePromise.SetValue(std::move(msg));
        }

        const auto& describeResponse = response.GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            describeResponse.GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            "Not all cells available",
            describeResponse.GetError().GetMessage());
    }

    Y_UNIT_TEST(ShouldReplyRetriableErrorOnTimeout)
    {
        TCellHostEndpointsByCellId endpoints;

        NProto::TCellsConfig cellsProto;
        cellsProto.SetDescribeVolumeTimeout(
            TDuration::Seconds(1).MilliSeconds());
        cellsProto.AddCells()->SetCellId("cell1");
        cellsProto.AddCells()->SetCellId("cell2");
        TCellsConfig config(cellsProto);

        auto s1h1Client = CreateCellEndpoint("cell1", "s1h1", endpoints);
        auto s2h1Client = CreateCellEndpoint("cell2", "s2h1", endpoints);

        auto request = CreateDescribeRequest();
        request.SetDiskId("celldisk");

        auto localService = CreateService();

        TBootstrap bootstrap;
        bootstrap.Logging = CreateLoggingService("console");
        bootstrap.Scheduler = CreateScheduler();
        bootstrap.Scheduler->Start();
        Y_DEFER { bootstrap.Scheduler->Stop(); };

        auto response = DescribeVolume(
            config,
            request,
            localService,
            endpoints,
            false,
            bootstrap);

        UNIT_ASSERT_VALUES_EQUAL(1, s1h1Client->DescribeVolumeCalled);
        UNIT_ASSERT_VALUES_EQUAL(1, s2h1Client->DescribeVolumeCalled);
        UNIT_ASSERT_VALUES_EQUAL(1, localService->DescribeVolumeCalled);

        const auto& describeResponse = response.GetValue(TDuration::Seconds(2));
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            describeResponse.GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            "Describe timeout",
            describeResponse.GetError().GetMessage());

        {
            NProto::TDescribeVolumeResponse msg;
            *msg.MutableError() = std::move(MakeError(E_NOT_FOUND, "lost"));
            s1h1Client->DescribeVolumePromise.SetValue(std::move(msg));
        }

        {
            NProto::TDescribeVolumeResponse msg;
            *msg.MutableError() = std::move(MakeError(E_NOT_FOUND, "lost"));
            s2h1Client->DescribeVolumePromise.SetValue(std::move(msg));
        }

        {
            NProto::TDescribeVolumeResponse msg;
            *msg.MutableError() = std::move(MakeError(E_NOT_FOUND, "lost"));
            localService->DescribeVolumePromise.SetValue(std::move(msg));
        }
    }

    Y_UNIT_TEST(ShouldReportEveryCellInMonitoringDescribe)
    {
        TCellHostEndpointsByCellId endpoints;
        auto found = CreateCellEndpoint("cell1", "s1h1", endpoints);
        auto absent = CreateCellEndpoint("cell2", "s2h1", endpoints);
        // cell3 is configured but has no connected endpoint

        found->DescribeVolumePromise.SetValue(NProto::TDescribeVolumeResponse());
        {
            NProto::TDescribeVolumeResponse msg;
            *msg.MutableError() = MakeError(E_NOT_FOUND, "lost");
            absent->DescribeVolumePromise.SetValue(std::move(msg));
        }

        auto request = CreateDescribeRequest();
        request.SetDiskId("disk");

        auto results = RunMonitoringDescribe(
            request,
            {"cell1", "cell2", "cell3"},
            endpoints,
            nullptr);

        UNIT_ASSERT_VALUES_EQUAL(3, results.size());

        auto byId = [&] (const TString& id) -> const TCellDescribeResult& {
            for (const auto& result: results) {
                if (result.CellId.Defined() && *result.CellId == id) {
                    return result;
                }
            }
            UNIT_FAIL("no result for cell " << id);
            return results[0];
        };

        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(ECellDescribeStatus::Found),
            static_cast<int>(byId("cell1").Status));
        UNIT_ASSERT_VALUES_EQUAL("s1h1", byId("cell1").Fqdn);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(ECellDescribeStatus::NotFound),
            static_cast<int>(byId("cell2").Status));
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(ECellDescribeStatus::Unavailable),
            static_cast<int>(byId("cell3").Status));
    }

    Y_UNIT_TEST(ShouldReportFailedCellWhenDescribeTimesOut)
    {
        TCellHostEndpointsByCellId endpoints;
        auto pending = CreateCellEndpoint("cell1", "s1h1", endpoints);
        // the promise is never set, so the describe stays in flight

        auto request = CreateDescribeRequest();
        request.SetDiskId("disk");

        auto results = RunMonitoringDescribe(
            request,
            {"cell1"},
            endpoints,
            nullptr);

        UNIT_ASSERT_VALUES_EQUAL(1, results.size());
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(ECellDescribeStatus::Failed),
            static_cast<int>(results[0].Status));

        pending->DescribeVolumePromise.SetValue(
            NProto::TDescribeVolumeResponse());
    }

    Y_UNIT_TEST(ShouldReportMigrationDestinationDistinctly)
    {
        TCellHostEndpointsByCellId endpoints;
        auto destination = CreateCellEndpoint("cell1", "s1h1", endpoints);

        NProto::TDescribeVolumeResponse msg;
        (*msg.MutableVolume()
              ->MutableTags())[TString(SourceDiskIdTagName)] = "src";
        destination->DescribeVolumePromise.SetValue(std::move(msg));

        auto request = CreateDescribeRequest();
        request.SetDiskId("disk");

        auto results = RunMonitoringDescribe(
            request,
            {"cell1"},
            endpoints,
            nullptr);

        UNIT_ASSERT_VALUES_EQUAL(1, results.size());
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(ECellDescribeStatus::MigrationDestination),
            static_cast<int>(results[0].Status));
        UNIT_ASSERT_VALUES_EQUAL("s1h1", results[0].Fqdn);
    }

    Y_UNIT_TEST(ShouldQueryLocalServiceInMonitoringDescribe)
    {
        TCellHostEndpointsByCellId endpoints;
        auto cell = CreateCellEndpoint("cell1", "s1h1", endpoints);
        {
            NProto::TDescribeVolumeResponse msg;
            *msg.MutableError() = MakeError(E_NOT_FOUND, "lost");
            cell->DescribeVolumePromise.SetValue(std::move(msg));
        }

        auto local = std::make_shared<TTestServiceClient>();
        local->DescribeVolumePromise.SetValue(
            NProto::TDescribeVolumeResponse());

        auto request = CreateDescribeRequest();
        request.SetDiskId("disk");

        auto results = RunMonitoringDescribe(
            request,
            {"cell1"},
            endpoints,
            local);

        UNIT_ASSERT_VALUES_EQUAL(2, results.size());
        UNIT_ASSERT_VALUES_EQUAL(1, local->DescribeVolumeCalled);

        const auto& localRow = results.back();
        UNIT_ASSERT(!localRow.CellId.Defined());
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(ECellDescribeStatus::Found),
            static_cast<int>(localRow.Status));
    }

    Y_UNIT_TEST(ShouldPreferConcreteAnswerOverFailureWithinCell)
    {
        TCellHostEndpointsByCellId endpoints;
        // two hosts of the same cell: one answers "not found", the other never
        // answers (times out)
        auto answered = CreateCellEndpoint("cell1", "s1h1", endpoints);
        auto timedOut = CreateCellEndpoint("cell1", "s1h2", endpoints);
        {
            NProto::TDescribeVolumeResponse msg;
            *msg.MutableError() = MakeError(E_NOT_FOUND, "lost");
            answered->DescribeVolumePromise.SetValue(std::move(msg));
        }

        auto request = CreateDescribeRequest();
        request.SetDiskId("disk");

        auto results = RunMonitoringDescribe(
            request,
            {"cell1"},
            endpoints,
            nullptr);

        UNIT_ASSERT_VALUES_EQUAL(1, results.size());
        // the definitive "not found" wins over the inconclusive timeout
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(ECellDescribeStatus::NotFound),
            static_cast<int>(results[0].Status));

        timedOut->DescribeVolumePromise.SetValue(
            NProto::TDescribeVolumeResponse());
    }

    Y_UNIT_TEST(ShouldSearchVolumeAcrossCells)
    {
        TCellHostEndpointsByCellId endpoints;
        auto found = CreateCellEndpoint("cell1", "s1h1", endpoints);
        auto otherHost = CreateCellEndpoint("cell1", "s1h2", endpoints);
        auto local = CreateService();
        // cell2 is configured but has no connected host

        found->DescribeVolumePromise.SetValue(NProto::TDescribeVolumeResponse());
        otherHost->DescribeVolumePromise.SetValue(
            NProto::TDescribeVolumeResponse());
        found->OnStatVolume = [](const NProto::TStatVolumeRequest& req)
        {
            UNIT_ASSERT_VALUES_EQUAL("disk", req.GetDiskId());
            UNIT_ASSERT_VALUES_EQUAL("cell1", req.GetHeaders().GetCellId());
            UNIT_ASSERT(!req.GetHeaders().HasInternal());
            UNIT_ASSERT(req.GetNoPartition());
        };
        NProto::TStatVolumeResponse stat;
        stat.SetTabletHost("tablet-host");
        found->StatVolumePromise.SetValue(std::move(stat));
        local->DescribeVolumePromise.SetValue(NProto::TDescribeVolumeResponse());
        NProto::TStatVolumeResponse statError;
        *statError.MutableError() = MakeError(E_FAIL);
        local->StatVolumePromise.SetValue(std::move(statError));

        auto request = CreateDescribeRequest();
        request.SetDiskId("disk");

        auto scheduler = CreateScheduler();
        scheduler->Start();
        Y_DEFER { scheduler->Stop(); };

        auto results = SearchVolumeAcrossCells(
                           request,
                           {"cell1", "cell2"},
                           endpoints,
                           local,
                           TDuration::Seconds(5),
                           scheduler)
                           .GetValue(TDuration::Seconds(5));

        UNIT_ASSERT_VALUES_EQUAL(3, results.size());

        auto byId = [&] (const TString& id) -> const TCellDescribeResult& {
            for (const auto& result: results) {
                if (result.CellId.Defined() && *result.CellId == id) {
                    return result;
                }
            }
            UNIT_FAIL("no result for cell " << id);
            return results[0];
        };

        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(ECellDescribeStatus::Found),
            static_cast<int>(byId("cell1").Status));
        UNIT_ASSERT_VALUES_EQUAL("s1h1", byId("cell1").Fqdn);
        UNIT_ASSERT_VALUES_EQUAL("tablet-host", byId("cell1").TabletHost);
        UNIT_ASSERT_VALUES_EQUAL(1, found->StatVolumeCalled);
        UNIT_ASSERT_VALUES_EQUAL(0, otherHost->StatVolumeCalled);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(ECellDescribeStatus::Unavailable),
            static_cast<int>(byId("cell2").Status));
        UNIT_ASSERT(!results.back().CellId);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(ECellDescribeStatus::Found),
            static_cast<int>(results.back().Status));
        UNIT_ASSERT_VALUES_EQUAL(
            E_FAIL,
            results.back().TabletHostError.GetCode());
    }

    Y_UNIT_TEST(ShouldTimeOutSearchOnDeadline)
    {
        TCellHostEndpointsByCellId endpoints;
        // cell-b never answers; cell-a has no endpoints
        auto pending = CreateCellEndpoint("cell-b", "s1h1", endpoints);
        // cell-c describes successfully, but the tablet doesn't answer
        auto noStat = CreateCellEndpoint("cell-c", "s2h1", endpoints);
        noStat->DescribeVolumePromise.SetValue(
            NProto::TDescribeVolumeResponse());

        auto request = CreateDescribeRequest();
        request.SetDiskId("disk");

        auto scheduler = CreateScheduler();
        scheduler->Start();
        Y_DEFER { scheduler->Stop(); };

        auto results = SearchVolumeAcrossCells(
                           request,
                           {"cell-a", "cell-b", "cell-c"},
                           endpoints,
                           nullptr,
                           TDuration::MilliSeconds(200),
                           scheduler)
                           .GetValue(TDuration::Seconds(5));

        auto byId = [&] (const TString& id) -> const TCellDescribeResult& {
            for (const auto& result: results) {
                if (result.CellId.Defined() && *result.CellId == id) {
                    return result;
                }
            }
            UNIT_FAIL("no result for cell " << id);
            return results[0];
        };

        // the queried cell timed out; the unqueried one stays Unavailable
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(ECellDescribeStatus::Failed),
            static_cast<int>(byId("cell-b").Status));
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(ECellDescribeStatus::Unavailable),
            static_cast<int>(byId("cell-a").Status));
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(ECellDescribeStatus::Found),
            static_cast<int>(byId("cell-c").Status));
        UNIT_ASSERT_VALUES_EQUAL("s2h1", byId("cell-c").Fqdn);
        UNIT_ASSERT_VALUES_EQUAL("", byId("cell-c").TabletHost);
        UNIT_ASSERT_VALUES_EQUAL(
            E_TIMEOUT,
            byId("cell-c").TabletHostError.GetCode());
        UNIT_ASSERT_VALUES_EQUAL(1, noStat->StatVolumeCalled);
        UNIT_ASSERT_VALUES_EQUAL(0, pending->StatVolumeCalled);

        pending->DescribeVolumePromise.SetValue(
            NProto::TDescribeVolumeResponse());
        noStat->StatVolumePromise.SetValue(NProto::TStatVolumeResponse());
    }

    Y_UNIT_TEST(ShouldReportFailedWhenDescribeThrows)
    {
        TCellHostEndpointsByCellId endpoints;
        auto throwing = CreateCellEndpoint("cell1", "s1h1", endpoints);
        throwing->OnDescribeVolume =
            [] (const NProto::TDescribeVolumeRequest&)
            {
                ythrow yexception() << "boom";
            };

        auto request = CreateDescribeRequest();
        request.SetDiskId("disk");

        auto scheduler = CreateScheduler();
        scheduler->Start();
        Y_DEFER { scheduler->Stop(); };

        // a synchronous throw from a describe must not escape and must still let
        // the search complete, marking just that target Failed
        auto results = SearchVolumeAcrossCells(
                           request,
                           {"cell1"},
                           endpoints,
                           nullptr,
                           TDuration::Seconds(5),
                           scheduler)
                           .GetValue(TDuration::Seconds(5));

        UNIT_ASSERT_VALUES_EQUAL(1, results.size());
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(ECellDescribeStatus::Failed),
            static_cast<int>(results[0].Status));
    }

    Y_UNIT_TEST(ShouldResolveCopySourceInTheCellThatReturnedTheFollower)
    {
        // Reverse copy: the logical name is occupied by the new follower.
        for (bool remote: {false, true}) {
            const auto response = DescribeCopy(
                "disk",
                {MakeVolume("disk", "disk-copy"), MakeVolume("disk-copy")},
                remote);
            UNIT_ASSERT(!HasError(response));
            UNIT_ASSERT_VALUES_EQUAL(
                "disk-copy",
                response.GetVolume().GetDiskId());
            UNIT_ASSERT_VALUES_EQUAL(
                remote ? "peer" : "",
                response.GetCellId());
        }
    }

    Y_UNIT_TEST(ShouldNotRedirectExactOrUnrelatedLookups)
    {
        // An exact lookup must not follow even a valid local pair.
        const auto exact = DescribeCopy(
            "disk",
            {MakeVolume("disk", "disk-copy")},
            false,   // remote
            true);   // exact
        UNIT_ASSERT_VALUES_EQUAL(E_NOT_FOUND, exact.GetError().GetCode());

        // A regular leader and an unrelated migration keep the original path.
        const auto leader = DescribeCopy("disk", {MakeVolume("disk")});
        UNIT_ASSERT_VALUES_EQUAL("disk", leader.GetVolume().GetDiskId());

        for (const auto* tag: {"peer/disk-copy", "another-disk"}) {
            const auto response =
                DescribeCopy("disk", {MakeVolume("disk", tag)});
            UNIT_ASSERT_VALUES_EQUAL(
                E_NOT_FOUND,
                response.GetError().GetCode());
        }
    }

    Y_UNIT_TEST(ShouldNeverReturnAnUnconfirmedCopySource)
    {
        // A missing source may have been removed during handover. Let the
        // caller retry from the logical ID, even if a peer reports NotFound.
        const auto pathMissing =
            MAKE_SCHEMESHARD_ERROR(NKikimrScheme::StatusPathDoesNotExist);
        for (const auto& source:
             {ErrorResponse<TDescribeResponse>(E_NOT_FOUND, "missing"),
              ErrorResponse<TDescribeResponse>(pathMissing, "missing"),
              ErrorResponse<TDescribeResponse>(E_REJECTED, "unavailable"),
              MakeVolume("other"),
              MakeVolume("disk-copy", "disk")})
        {
            const auto response = DescribeCopy(
                "disk",
                {MakeVolume("disk", "disk-copy"), source},
                true);   // remote
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response.GetError().GetCode());
            UNIT_ASSERT(!response.HasVolume());
        }
    }

    Y_UNIT_TEST(ShouldResolveSourceDuringForwardCopy)
    {
        // An explicit lookup of the follower may resolve to the original disk.
        const auto response = DescribeCopy(
            "disk-copy",
            {MakeVolume("disk-copy", "disk"), MakeVolume("disk")});
        UNIT_ASSERT_C(!HasError(response), response.GetError());
        UNIT_ASSERT_VALUES_EQUAL("disk", response.GetVolume().GetDiskId());
    }

    Y_UNIT_TEST(ShouldHandleDelayedCopySourceResponse)
    {
        for (bool timeout: {false, true}) {
            auto scheduler = std::make_shared<TTestScheduler>();
            TBootstrap bootstrap;
            bootstrap.Logging = CreateLoggingService("console");
            bootstrap.Scheduler = scheduler;

            auto request = CreateDescribeRequest();
            request.SetDiskId("disk");
            auto local = CreateService();
            auto initial = local->DescribeVolumePromise;
            auto result = DescribeVolume(
                TCellsConfig(),
                request,
                local,
                {},
                false,
                bootstrap);

            // Deliver the follower after the initial DescribeVolume returns.
            // Leave the exact lookup pending on a separate promise.
            local->DescribeVolumePromise = NewPromise<TDescribeResponse>();
            initial.SetValue(MakeVolume("disk", "disk-copy"));
            UNIT_ASSERT_VALUES_EQUAL(2, local->DescribeVolumeCalled);
            UNIT_ASSERT(!result.HasValue());

            // A late source reply must not replace the timeout result.
            if (timeout) {
                scheduler->RunAllScheduledTasks();
                UNIT_ASSERT(result.HasValue());
            }
            local->DescribeVolumePromise.SetValue(MakeVolume("disk-copy"));
            const auto& response = result.GetValue(TDuration::Seconds(2));
            if (timeout) {
                UNIT_ASSERT_VALUES_EQUAL(
                    E_REJECTED,
                    response.GetError().GetCode());
            } else {
                UNIT_ASSERT_C(!HasError(response), response.GetError());
                UNIT_ASSERT_VALUES_EQUAL(
                    "disk-copy",
                    response.GetVolume().GetDiskId());
            }
        }
    }

    Y_UNIT_TEST(ShouldPreserveDescribeErrorWhenOtherHostsReportNotFound)
    {
        const auto denied =
            ErrorResponse<TDescribeResponse>(E_UNAUTHORIZED, "access denied");

        // Deliver the error before and after the other hosts report NotFound.
        for (bool remote: {false, true}) {
            const auto response = DescribeCopy("disk", {denied}, remote);
            UNIT_ASSERT_VALUES_EQUAL(
                E_UNAUTHORIZED,
                response.GetError().GetCode());
        }

        // The same rule applies to the exact lookup of the copy source.
        const auto response = DescribeCopy(
            "disk",
            {MakeVolume("disk", "disk-copy"), denied},
            true);
        UNIT_ASSERT_VALUES_EQUAL(E_UNAUTHORIZED, response.GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            "access denied",
            response.GetError().GetMessage());
        UNIT_ASSERT(!response.HasVolume());
    }
}

}   // namespace NCloud::NBlockStore::NCells
