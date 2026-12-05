#include "service_ut_helpers.h"

#include <cloud/filestore/libs/storage/api/service.h>
#include <cloud/filestore/libs/storage/api/tablet.h>
#include <cloud/filestore/libs/storage/api/tablet_proxy.h>
#include <cloud/filestore/libs/storage/testlib/rdma_client_endpoint.h>
#include <cloud/filestore/libs/storage/testlib/service_client.h>
#include <cloud/filestore/libs/storage/testlib/test_env.h>

#include <cloud/storage/core/libs/rdma/iface/client.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;
using namespace NCloud::NStorage::NRdma;
using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TRdmaEnv
{
    const TString FileSystemId = "test";

    TTestEnv Env;
    TTestActorRuntime& Runtime;
    const ui32 NodeIdx;
    TServiceClient Service;

    THeaders Headers;
    ui64 NodeId = 0;
    ui64 Handle = 0;

    const std::shared_ptr<TTestRdmaClientEndpoint> Endpoint =
        std::make_shared<TTestRdmaClientEndpoint>();

    // the requests of the write path that IndexTabletProxy gets
    ui32 ProxyRequests = 0;
    // the requests of the read path that IndexTabletProxy gets
    ui32 ProxyReadRequests = 0;

    explicit TRdmaEnv(const NProto::TStorageConfig& storageConfig = {})
        : Env({}, storageConfig)
        , Runtime(Env.GetRuntime())
        , NodeIdx(Env.AddDynamicNode())
        , Service(Runtime, NodeIdx)
    {
        Endpoint->SetResponse<TEvService::TWriteDataMethod>(
            NProto::TWriteDataResponse());

        Service.CreateFileStore(FileSystemId, 1000);
        Headers = Service.InitSession(FileSystemId, "client");
        NodeId = Service
            .CreateNode(Headers, TCreateNodeArgs::File(RootNodeId, "file"))
            ->Record.GetNode()
            .GetId();
        Handle = Service
            .CreateHandle(
                Headers,
                FileSystemId,
                NodeId,
                "",
                TCreateHandleArgs::RDWR)
            ->Record.GetHandle();

        Runtime.SetEventFilter(
            [&] (auto& runtime, auto& event) {
                Y_UNUSED(runtime);
                if (event->Recipient != MakeIndexTabletProxyServiceId()) {
                    return false;
                }

                switch (event->GetTypeRewrite()) {
                    case TEvService::EvWriteDataRequest:
                    case TEvIndexTablet::EvGenerateBlobIdsRequest:
                    case TEvIndexTablet::EvAddDataRequest:
                        ++ProxyRequests;
                        break;
                    case TEvService::EvReadDataRequest:
                    case TEvIndexTablet::EvDescribeDataRequest:
                        ++ProxyReadRequests;
                        break;
                }
                return false;
            });
    }

    void UpdateRdmaConnection(IClientEndpointPtr endpoint)
    {
        Service.SendRequest(
            MakeStorageServiceId(),
            std::make_unique<TEvService::TEvUpdateRdmaConnection>(
                FileSystemId,
                std::move(endpoint)));
    }

    void WriteData(ui64 offset, const TString& data)
    {
        Service.WriteData(Headers, FileSystemId, NodeId, Handle, offset, data);
    }

    void WriteData(ui64 offset, const TVector<TString>& iovecs)
    {
        Service
            .WriteData(Headers, FileSystemId, NodeId, Handle, offset, iovecs);
    }

    TString ReadData(ui64 offset, ui64 length)
    {
        return Service
            .ReadData(Headers, FileSystemId, NodeId, Handle, offset, length)
            ->Record.GetBuffer();
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TStorageServiceRdmaTest)
{
    Y_UNIT_TEST(ShouldSendWriteDataOverRdma)
    {
        TRdmaEnv env;
        env.UpdateRdmaConnection(env.Endpoint);

        const auto data = GenerateValidateData(DefaultBlockSize);
        env.WriteData(0, data);

        UNIT_ASSERT_VALUES_EQUAL(0, env.ProxyRequests);
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.Endpoint->MethodIdToRequestCount.size());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.Endpoint
                ->MethodIdToRequestCount[TEvService::EvWriteDataRequest]);

        NProto::TWriteDataRequest request;
        UNIT_ASSERT(request.ParseFromString(
            env.Endpoint
                ->MethodIdToRequestBody[TEvService::EvWriteDataRequest]));
        UNIT_ASSERT_VALUES_EQUAL(env.FileSystemId, request.GetFileSystemId());
        UNIT_ASSERT_VALUES_EQUAL(env.NodeId, request.GetNodeId());
        UNIT_ASSERT_VALUES_EQUAL(env.Handle, request.GetHandle());
        UNIT_ASSERT_VALUES_EQUAL(0, request.GetOffset());
        UNIT_ASSERT_VALUES_EQUAL(data, request.GetBuffer());

        // the connection is gone
        env.UpdateRdmaConnection(nullptr /* endpoint */);
        env.WriteData(0, data);

        UNIT_ASSERT_VALUES_EQUAL(1, env.ProxyRequests);
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.Endpoint
                ->MethodIdToRequestCount[TEvService::EvWriteDataRequest]);
        UNIT_ASSERT_VALUES_EQUAL(data, env.ReadData(0, data.size()));
    }

    Y_UNIT_TEST(ShouldSendWriteDataThroughTabletProxyIfRdmaRequestFails)
    {
        TRdmaEnv env;
        env.Endpoint->Failing = true;
        env.UpdateRdmaConnection(env.Endpoint);

        const auto data = GenerateValidateData(DefaultBlockSize);
        env.WriteData(0, data);

        UNIT_ASSERT_VALUES_EQUAL(1, env.ProxyRequests);
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.Endpoint
                ->MethodIdToRequestCount[TEvService::EvWriteDataRequest]);
        UNIT_ASSERT_VALUES_EQUAL(data, env.ReadData(0, data.size()));
    }

    Y_UNIT_TEST(ShouldSendWriteDataThroughTabletProxyIfRdmaIsUnavailable)
    {
        TRdmaEnv env;
        env.Endpoint->Unavailable = true;
        env.UpdateRdmaConnection(env.Endpoint);

        const auto data = GenerateValidateData(DefaultBlockSize);
        env.WriteData(0, data);

        UNIT_ASSERT_VALUES_EQUAL(1, env.ProxyRequests);
        UNIT_ASSERT(env.Endpoint->MethodIdToRequestCount.empty());
        UNIT_ASSERT_VALUES_EQUAL(data, env.ReadData(0, data.size()));
    }

    Y_UNIT_TEST(ShouldSendWriteDataAsPayloadOverRdmaIfExternalPayloadIsEnabled)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetExternalWriteDataPayloadEnabled(true);

        TRdmaEnv env(storageConfig);
        env.UpdateRdmaConnection(env.Endpoint);

        const auto data = GenerateValidateData(DefaultBlockSize);

        auto checkRequest = [&] (ui32 requestCount) {
            UNIT_ASSERT_VALUES_EQUAL(0, env.ProxyRequests);
            UNIT_ASSERT_VALUES_EQUAL(
                requestCount,
                env.Endpoint
                    ->MethodIdToRequestCount[TEvService::EvWriteDataRequest]);

            NProto::TWriteDataRequest request;
            UNIT_ASSERT(request.ParseFromString(
                env.Endpoint
                    ->MethodIdToRequestBody[TEvService::EvWriteDataRequest]));
            UNIT_ASSERT_VALUES_EQUAL(env.Handle, request.GetHandle());
            UNIT_ASSERT_VALUES_EQUAL(0, request.IovecsSize());
            UNIT_ASSERT_VALUES_EQUAL("", request.GetBuffer());
            UNIT_ASSERT_VALUES_EQUAL(
                data,
                env.Endpoint->MethodIdToRequestPayload
                    [TEvService::EvWriteDataRequest]);
        };

        env.WriteData(
            0,
            TVector<TString>{data.substr(0, 1000), data.substr(1000)});
        checkRequest(1);

        env.Endpoint->MethodIdToRequestPayload.clear();

        env.WriteData(0, data);
        checkRequest(2);
    }

    Y_UNIT_TEST(ShouldSendWriteDataIovecsInRecordOverRdmaIfExternalPayloadIsDisabled)
    {
        TRdmaEnv env;
        env.UpdateRdmaConnection(env.Endpoint);

        const auto data = GenerateValidateData(DefaultBlockSize);
        env.WriteData(
            0,
            TVector<TString>{data.substr(0, 1000), data.substr(1000)});

        UNIT_ASSERT_VALUES_EQUAL(0, env.ProxyRequests);

        NProto::TWriteDataRequest request;
        UNIT_ASSERT(request.ParseFromString(
            env.Endpoint
                ->MethodIdToRequestBody[TEvService::EvWriteDataRequest]));
        UNIT_ASSERT_VALUES_EQUAL(0, request.IovecsSize());
        UNIT_ASSERT_VALUES_EQUAL(data, request.GetBuffer());
        UNIT_ASSERT_VALUES_EQUAL(
            "",
            env.Endpoint
                ->MethodIdToRequestPayload[TEvService::EvWriteDataRequest]);
    }

    Y_UNIT_TEST(ShouldSendWriteDataIovecsThroughTabletProxyIfRdmaRequestFails)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetExternalWriteDataPayloadEnabled(true);

        TRdmaEnv env(storageConfig);
        env.Endpoint->Failing = true;
        env.UpdateRdmaConnection(env.Endpoint);

        const auto data = GenerateValidateData(DefaultBlockSize);
        env.WriteData(
            0,
            TVector<TString>{data.substr(0, 1000), data.substr(1000)});

        UNIT_ASSERT_VALUES_EQUAL(1, env.ProxyRequests);
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.Endpoint
                ->MethodIdToRequestCount[TEvService::EvWriteDataRequest]);
        UNIT_ASSERT_VALUES_EQUAL(data, env.ReadData(0, data.size()));
    }

    Y_UNIT_TEST(ShouldSendWriteDataIovecsThroughTabletProxyIfRdmaIsUnavailable)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetExternalWriteDataPayloadEnabled(true);

        TRdmaEnv env(storageConfig);
        env.Endpoint->Unavailable = true;
        env.UpdateRdmaConnection(env.Endpoint);

        const auto data = GenerateValidateData(DefaultBlockSize);
        env.WriteData(
            0,
            TVector<TString>{data.substr(0, 1000), data.substr(1000)});

        UNIT_ASSERT_VALUES_EQUAL(1, env.ProxyRequests);
        UNIT_ASSERT(env.Endpoint->MethodIdToRequestCount.empty());
        UNIT_ASSERT_VALUES_EQUAL(data, env.ReadData(0, data.size()));
    }

    Y_UNIT_TEST(ShouldSendReadDataOverRdma)
    {
        TRdmaEnv env;

        const auto data = GenerateValidateData(DefaultBlockSize);
        NProto::TReadDataResponse answer;
        answer.SetBuffer(data);
        env.Endpoint->SetResponse<TEvService::TReadDataMethod>(answer);
        env.UpdateRdmaConnection(env.Endpoint);

        // nothing was written: the data comes from the endpoint
        UNIT_ASSERT_VALUES_EQUAL(data, env.ReadData(0, data.size()));

        UNIT_ASSERT_VALUES_EQUAL(0, env.ProxyReadRequests);
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.Endpoint->MethodIdToRequestCount.size());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.Endpoint
                ->MethodIdToRequestCount[TEvService::EvReadDataRequest]);

        NProto::TReadDataRequest request;
        UNIT_ASSERT(request.ParseFromString(
            env.Endpoint
                ->MethodIdToRequestBody[TEvService::EvReadDataRequest]));
        UNIT_ASSERT_VALUES_EQUAL(env.FileSystemId, request.GetFileSystemId());
        UNIT_ASSERT_VALUES_EQUAL(env.NodeId, request.GetNodeId());
        UNIT_ASSERT_VALUES_EQUAL(env.Handle, request.GetHandle());
        UNIT_ASSERT_VALUES_EQUAL(0, request.GetOffset());
        UNIT_ASSERT_VALUES_EQUAL(data.size(), request.GetLength());
    }

    Y_UNIT_TEST(ShouldSendReadDataThroughTabletProxyIfRdmaRequestFails)
    {
        TRdmaEnv env;

        const auto data = GenerateValidateData(DefaultBlockSize);
        env.WriteData(0, data);

        env.Endpoint->Failing = true;
        env.UpdateRdmaConnection(env.Endpoint);

        UNIT_ASSERT_VALUES_EQUAL(data, env.ReadData(0, data.size()));

        UNIT_ASSERT_VALUES_EQUAL(1, env.ProxyReadRequests);
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.Endpoint
                ->MethodIdToRequestCount[TEvService::EvReadDataRequest]);
    }

    Y_UNIT_TEST(ShouldNotSendReadDataOverRdmaIfTabletReturnsPayload)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetExternalReadDataPayload(true);

        TRdmaEnv env(storageConfig);

        const auto data = GenerateValidateData(DefaultBlockSize);
        env.WriteData(0, data);

        env.UpdateRdmaConnection(env.Endpoint);

        UNIT_ASSERT_VALUES_EQUAL(data, env.ReadData(0, data.size()));

        UNIT_ASSERT_VALUES_EQUAL(1, env.ProxyReadRequests);
        UNIT_ASSERT(env.Endpoint->MethodIdToRequestCount.empty());
    }

    Y_UNIT_TEST(ShouldSendDescribeDataOverRdma)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetTwoStageReadEnabled(true);
        storageConfig.SetTwoStageReadThreshold(1);

        TRdmaEnv env(storageConfig);

        const auto data = GenerateValidateData(DefaultBlockSize);
        NProtoPrivate::TDescribeDataResponse answer;
        answer.SetFileSize(data.size());
        auto* range = answer.AddFreshDataRanges();
        range->SetOffset(0);
        range->SetContent(data);
        env.Endpoint->SetResponse<TEvIndexTablet::TDescribeDataMethod>(answer);
        env.UpdateRdmaConnection(env.Endpoint);

        // nothing was written: the data comes from the endpoint
        UNIT_ASSERT_VALUES_EQUAL(data, env.ReadData(0, data.size()));

        UNIT_ASSERT_VALUES_EQUAL(0, env.ProxyReadRequests);
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.Endpoint->MethodIdToRequestCount.size());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.Endpoint->MethodIdToRequestCount
                [TEvIndexTablet::EvDescribeDataRequest]);

        // after a failure the request goes through the proxy, and the tablet
        // has no data
        env.Endpoint->Failing = true;
        UNIT_ASSERT_VALUES_EQUAL("", env.ReadData(0, data.size()));

        UNIT_ASSERT_VALUES_EQUAL(1, env.ProxyReadRequests);
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            env.Endpoint->MethodIdToRequestCount
                [TEvIndexTablet::EvDescribeDataRequest]);
    }

    Y_UNIT_TEST(ShouldPassThrottlingOfRdmaServerToClient)
    {
        TRdmaEnv env;
        env.Endpoint->Throttling = true;
        env.UpdateRdmaConnection(env.Endpoint);

        env.Service.SendWriteDataRequest(
            env.Headers,
            env.FileSystemId,
            env.NodeId,
            env.Handle,
            0,
            GenerateValidateData(DefaultBlockSize));

        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_FS_THROTTLED),
            env.Service.RecvWriteDataResponse()->GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(0, env.ProxyRequests);
    }

    Y_UNIT_TEST(ShouldSendThreeStageWriteRequestsOverRdma)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetThreeStageWriteEnabled(true);
        storageConfig.SetThreeStageWriteThreshold(1);

        TRdmaEnv env(storageConfig);
        env.Endpoint->Failing = true;
        env.UpdateRdmaConnection(env.Endpoint);

        const auto data = GenerateValidateData(DefaultBlockSize);
        env.WriteData(0, data);

        UNIT_ASSERT_VALUES_EQUAL(2, env.ProxyRequests);
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            env.Endpoint->MethodIdToRequestCount.size());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.Endpoint->MethodIdToRequestCount
                [TEvIndexTablet::EvGenerateBlobIdsRequest]);
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.Endpoint
                ->MethodIdToRequestCount[TEvIndexTablet::EvAddDataRequest]);
        UNIT_ASSERT_VALUES_EQUAL(data, env.ReadData(0, data.size()));
    }
}

}   // namespace NCloud::NFileStore::NStorage
