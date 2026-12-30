#include "service_ut_helpers.h"

#include <cloud/filestore/libs/storage/api/service.h>
#include <cloud/filestore/libs/storage/api/tablet.h>
#include <cloud/filestore/libs/storage/api/tablet_proxy.h>
#include <cloud/filestore/libs/storage/core/helpers.h>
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
    const ui64 FileSystemEventSourceId = 111;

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
    // all the events that IndexTabletProxy gets
    THashMap<ui32, ui32> EventTypeToProxyEventCount;
    // the events that came serialized to the other actors
    THashMap<ui32, ui32> EventTypeToSerializedEventCount;
    // the events that came to the other actors from the id of IndexTabletProxy
    THashMap<ui32, ui32> EventTypeToEventFromProxyIdCount;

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
                    if (event->HasBuffer()) {
                        ++EventTypeToSerializedEventCount[
                            event->GetTypeRewrite()];
                    }
                    if (event->Sender == MakeIndexTabletProxyServiceId()) {
                        ++EventTypeToEventFromProxyIdCount[
                            event->GetTypeRewrite()];
                    }
                    return false;
                }

                ++EventTypeToProxyEventCount[event->GetTypeRewrite()];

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
        UpdateRdmaConnection(
            FileSystemId,
            std::move(endpoint),
            FileSystemEventSourceId);
    }

    void UpdateRdmaConnection(
        const TString& fileSystemId,
        IClientEndpointPtr endpoint,
        ui64 fileSystemEventSourceId)
    {
        Service.SendRequest(
            MakeStorageServiceId(),
            std::make_unique<TEvService::TEvUpdateRdmaConnection>(
                fileSystemId,
                std::move(endpoint),
                fileSystemEventSourceId));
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

    ui32 GetWriteDataError(ui64 offset, const TString& data)
    {
        Service.SendWriteDataRequest(
            Headers,
            FileSystemId,
            NodeId,
            Handle,
            offset,
            data);
        return Service.RecvWriteDataResponse()->GetError().GetCode();
    }

    ui32 GetWriteDataError(ui64 offset, const TVector<TString>& iovecs)
    {
        Service.SendWriteDataRequest(
            Headers,
            FileSystemId,
            NodeId,
            Handle,
            offset,
            iovecs);
        return Service.RecvWriteDataResponse()->GetError().GetCode();
    }

    ui32 GetReadDataError(ui64 offset, ui64 length)
    {
        Service.SendReadDataRequest(
            Headers,
            FileSystemId,
            NodeId,
            Handle,
            offset,
            length);
        return Service.RecvReadDataResponse()->GetError().GetCode();
    }
};

// The last request of the method that the endpoint has got
template <typename TMethod>
auto GetRequest(TTestRdmaClientEndpoint& endpoint)
{
    typename TMethod::TRequest::ProtoRecordType request;
    UNIT_ASSERT(request.ParseFromString(
        endpoint.MethodIdToRequestBody[TMethod::TRequest::EventType]));
    return request;
}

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

    Y_UNIT_TEST(ShouldRejectWriteDataIfRdmaRequestFails)
    {
        TRdmaEnv env;
        env.Endpoint->Failing = true;
        env.UpdateRdmaConnection(env.Endpoint);

        const auto data = GenerateValidateData(DefaultBlockSize);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_REJECTED),
            env.GetWriteDataError(0, data));

        // the request is not sent again through the tablet proxy
        UNIT_ASSERT_VALUES_EQUAL(0, env.ProxyRequests);
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.Endpoint
                ->MethodIdToRequestCount[TEvService::EvWriteDataRequest]);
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

    Y_UNIT_TEST(ShouldRejectWriteDataWithPayloadIfRdmaRequestFails)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetExternalWriteDataPayloadEnabled(true);

        TRdmaEnv env(storageConfig);
        env.Endpoint->Failing = true;
        env.UpdateRdmaConnection(env.Endpoint);

        const auto data = GenerateValidateData(DefaultBlockSize);
        const TVector<TString> iovecs{data.substr(0, 1000), data.substr(1000)};
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_REJECTED),
            env.GetWriteDataError(0, iovecs));

        UNIT_ASSERT_VALUES_EQUAL(0, env.ProxyRequests);
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.Endpoint
                ->MethodIdToRequestCount[TEvService::EvWriteDataRequest]);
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

    Y_UNIT_TEST(ShouldRejectReadDataIfRdmaRequestFails)
    {
        TRdmaEnv env;

        const auto data = GenerateValidateData(DefaultBlockSize);
        env.WriteData(0, data);

        env.Endpoint->Failing = true;
        env.UpdateRdmaConnection(env.Endpoint);

        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_REJECTED),
            env.GetReadDataError(0, data.size()));

        UNIT_ASSERT_VALUES_EQUAL(0, env.ProxyReadRequests);
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.Endpoint
                ->MethodIdToRequestCount[TEvService::EvReadDataRequest]);
    }

    Y_UNIT_TEST(ShouldSendReadDataAgainWithLargerBufferIfResponseDoesNotFit)
    {
        TRdmaEnv env;

        const auto data = GenerateValidateData(DefaultBlockSize);
        NProto::TReadDataResponse answer;
        answer.SetBuffer(data);
        env.Endpoint->SetResponse<TEvService::TReadDataMethod>(answer);
        env.Endpoint->MinResponseBufferSize = 3 * data.size();
        env.UpdateRdmaConnection(env.Endpoint);

        UNIT_ASSERT_VALUES_EQUAL(data, env.ReadData(0, data.size()));

        // the buffer of the request is doubled twice
        UNIT_ASSERT_VALUES_EQUAL(0, env.ProxyReadRequests);
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            env.Endpoint
                ->MethodIdToRequestCount[TEvService::EvReadDataRequest]);
        UNIT_ASSERT_GT(
            env.Endpoint
                ->MethodIdToResponseBufferSize[TEvService::EvReadDataRequest],
            4 * data.size());

        // the next request starts with the regular buffer
        env.Endpoint->MinResponseBufferSize = 0;
        UNIT_ASSERT_VALUES_EQUAL(data, env.ReadData(0, data.size()));
        UNIT_ASSERT_LT(
            env.Endpoint
                ->MethodIdToResponseBufferSize[TEvService::EvReadDataRequest],
            2 * data.size());
    }

    Y_UNIT_TEST(ShouldSendWriteDataAgainWithLargerBufferIfResponseDoesNotFit)
    {
        TRdmaEnv env;
        env.Endpoint->MinResponseBufferSize = 3 * 4_KB;
        env.UpdateRdmaConnection(env.Endpoint);

        env.WriteData(0, GenerateValidateData(DefaultBlockSize));

        // the buffer of the request is doubled twice
        UNIT_ASSERT_VALUES_EQUAL(0, env.ProxyRequests);
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            env.Endpoint
                ->MethodIdToRequestCount[TEvService::EvWriteDataRequest]);
        UNIT_ASSERT_GT(
            env.Endpoint
                ->MethodIdToResponseBufferSize[TEvService::EvWriteDataRequest],
            4 * 4_KB);
    }

    Y_UNIT_TEST(ShouldSendWriteDataWithPayloadAgainIfResponseDoesNotFit)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetExternalWriteDataPayloadEnabled(true);

        TRdmaEnv env(storageConfig);
        env.Endpoint->MinResponseBufferSize = 3 * 4_KB;
        env.UpdateRdmaConnection(env.Endpoint);

        const auto data = GenerateValidateData(DefaultBlockSize);
        env.WriteData(
            0,
            TVector<TString>{data.substr(0, 1000), data.substr(1000)});

        UNIT_ASSERT_VALUES_EQUAL(0, env.ProxyRequests);
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            env.Endpoint
                ->MethodIdToRequestCount[TEvService::EvWriteDataRequest]);

        // the last request carries the data as the first one does
        NProto::TWriteDataRequest request;
        UNIT_ASSERT(request.ParseFromString(
            env.Endpoint
                ->MethodIdToRequestBody[TEvService::EvWriteDataRequest]));
        UNIT_ASSERT_VALUES_EQUAL("", request.GetBuffer());
        UNIT_ASSERT_VALUES_EQUAL(
            data,
            env.Endpoint
                ->MethodIdToRequestPayload[TEvService::EvWriteDataRequest]);
    }

    Y_UNIT_TEST(ShouldSendReadDataAgainWithLargestRdmaBuffer)
    {
        TRdmaEnv env;

        const auto data = GenerateValidateData(DefaultBlockSize);
        NProto::TReadDataResponse answer;
        answer.SetBuffer(data);
        env.Endpoint->SetResponse<TEvService::TReadDataMethod>(answer);
        env.Endpoint->MinResponseBufferSize = 3 * data.size();
        env.Endpoint->MaxResponseBufferSize = 3 * data.size() + 1_KB;
        env.UpdateRdmaConnection(env.Endpoint);

        UNIT_ASSERT_VALUES_EQUAL(data, env.ReadData(0, data.size()));

        // the buffer of the request is doubled, and there is no buffer twice
        // as large once more
        UNIT_ASSERT_VALUES_EQUAL(0, env.ProxyReadRequests);
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            env.Endpoint
                ->MethodIdToRequestCount[TEvService::EvReadDataRequest]);
        UNIT_ASSERT_VALUES_EQUAL(
            env.Endpoint->MaxResponseBufferSize,
            env.Endpoint
                ->MethodIdToResponseBufferSize[TEvService::EvReadDataRequest]);
    }

    Y_UNIT_TEST(ShouldStopRdmaEndpointIfResponseDoesNotFitLargestBuffer)
    {
        TRdmaEnv env;

        const auto data = GenerateValidateData(DefaultBlockSize);
        env.WriteData(0, data);

        env.Endpoint->MinResponseBufferSize = Max<size_t>();
        env.Endpoint->MaxResponseBufferSize = 3 * data.size();
        env.UpdateRdmaConnection(env.Endpoint);

        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_REJECTED),
            env.GetReadDataError(0, data.size()));

        // the buffer of the request is doubled and then gets the largest size
        UNIT_ASSERT(env.Endpoint->Stopped);
        UNIT_ASSERT_VALUES_EQUAL(0, env.ProxyReadRequests);
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            env.Endpoint
                ->MethodIdToRequestCount[TEvService::EvReadDataRequest]);
        UNIT_ASSERT_VALUES_EQUAL(
            env.Endpoint->MaxResponseBufferSize,
            env.Endpoint
                ->MethodIdToResponseBufferSize[TEvService::EvReadDataRequest]);

        // the requests go through the tablet proxy
        UNIT_ASSERT_VALUES_EQUAL(data, env.ReadData(0, data.size()));
        UNIT_ASSERT_VALUES_EQUAL(1, env.ProxyReadRequests);
        UNIT_ASSERT_VALUES_EQUAL(
            3,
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

        env.Endpoint->Failing = true;
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_REJECTED),
            env.GetReadDataError(0, data.size()));

        UNIT_ASSERT_VALUES_EQUAL(0, env.ProxyReadRequests);
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            env.Endpoint->MethodIdToRequestCount
                [TEvIndexTablet::EvDescribeDataRequest]);
    }

    Y_UNIT_TEST(ShouldCapDescribeDataResponseBufferAtLargestRdmaBuffer)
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
        // the request asks for more: the data and the metadata
        env.Endpoint->MaxResponseBufferSize = data.size() + 256;
        env.UpdateRdmaConnection(env.Endpoint);

        UNIT_ASSERT_VALUES_EQUAL(data, env.ReadData(0, data.size()));

        UNIT_ASSERT_VALUES_EQUAL(0, env.ProxyReadRequests);
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.Endpoint->MethodIdToRequestCount
                [TEvIndexTablet::EvDescribeDataRequest]);
        UNIT_ASSERT_VALUES_EQUAL(
            env.Endpoint->MaxResponseBufferSize,
            env.Endpoint->MethodIdToResponseBufferSize
                [TEvIndexTablet::EvDescribeDataRequest]);
    }

    Y_UNIT_TEST(ShouldSendMetadataRequestsOverRdma)
    {
        TRdmaEnv env;

        NProto::TGetNodeAttrResponse getNodeAttr;
        getNodeAttr.MutableNode()->SetSize(12345);
        env.Endpoint->SetResponse<TEvService::TGetNodeAttrMethod>(getNodeAttr);

        NProto::TCreateNodeResponse createNode;
        createNode.MutableNode()->SetId(777);
        env.Endpoint->SetResponse<TEvService::TCreateNodeMethod>(createNode);

        NProto::TGetNodeXAttrResponse getNodeXAttr;
        getNodeXAttr.SetValue("value");
        env.Endpoint->SetResponse<TEvService::TGetNodeXAttrMethod>(
            getNodeXAttr);

        env.UpdateRdmaConnection(env.Endpoint);
        env.EventTypeToProxyEventCount.clear();

        // the tablet has none of that: the responses come from the endpoint

        // forwarded by the service to the tablet of the node
        UNIT_ASSERT_VALUES_EQUAL(
            12345,
            env.Service
                .GetNodeAttr(env.Headers, env.FileSystemId, env.NodeId, "")
                ->Record.GetNode()
                .GetSize());
        UNIT_ASSERT_VALUES_EQUAL(
            "",
            GetRequest<TEvService::TGetNodeAttrMethod>(*env.Endpoint)
                .GetName());

        // sent by a worker actor
        UNIT_ASSERT_VALUES_EQUAL(
            12345,
            env.Service
                .GetNodeAttr(env.Headers, env.FileSystemId, RootNodeId, "file")
                ->Record.GetNode()
                .GetSize());
        UNIT_ASSERT_VALUES_EQUAL(
            "file",
            GetRequest<TEvService::TGetNodeAttrMethod>(*env.Endpoint)
                .GetName());

        // forwarded by the service to the tablet of the filesystem
        UNIT_ASSERT_VALUES_EQUAL(
            777,
            env.Service
                .CreateNode(
                    env.Headers,
                    TCreateNodeArgs::File(RootNodeId, "file2"))
                ->Record.GetNode()
                .GetId());

        UNIT_ASSERT_VALUES_EQUAL(
            "value",
            env.Service
                .GetNodeXAttr(
                    env.Headers,
                    env.FileSystemId,
                    env.NodeId,
                    "user.name")
                ->Record.GetValue());

        UNIT_ASSERT(env.EventTypeToProxyEventCount.empty());
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            env.Endpoint->MethodIdToRequestCount.size());
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            env.Endpoint
                ->MethodIdToRequestCount[TEvService::EvGetNodeAttrRequest]);
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.Endpoint
                ->MethodIdToRequestCount[TEvService::EvCreateNodeRequest]);
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.Endpoint
                ->MethodIdToRequestCount[TEvService::EvGetNodeXAttrRequest]);

        // IndexTabletProxy sets it in the requests that it sends
        UNIT_ASSERT_VALUES_EQUAL(
            env.FileSystemEventSourceId,
            GetRequest<TEvService::TGetNodeAttrMethod>(*env.Endpoint)
                .GetHeaders()
                .GetFileSystemEventSourceId());
        UNIT_ASSERT_VALUES_EQUAL(
            env.FileSystemEventSourceId,
            GetRequest<TEvService::TCreateNodeMethod>(*env.Endpoint)
                .GetHeaders()
                .GetFileSystemEventSourceId());
        UNIT_ASSERT_VALUES_EQUAL(
            env.FileSystemEventSourceId,
            GetRequest<TEvService::TGetNodeXAttrMethod>(*env.Endpoint)
                .GetHeaders()
                .GetFileSystemEventSourceId());

        // the connection is gone
        env.UpdateRdmaConnection(nullptr /* endpoint */);

        UNIT_ASSERT_VALUES_EQUAL(
            0,
            env.Service
                .GetNodeAttr(env.Headers, env.FileSystemId, env.NodeId, "")
                ->Record.GetNode()
                .GetSize());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.EventTypeToProxyEventCount[TEvService::EvGetNodeAttrRequest]);
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            env.Endpoint
                ->MethodIdToRequestCount[TEvService::EvGetNodeAttrRequest]);
    }

    Y_UNIT_TEST(ShouldGetLargeResponsesSerializedOverRdma)
    {
        TRdmaEnv env;
        env.Endpoint->MaxResponseBufferSize = 4_MB + 4_KB;

        NProto::TGetNodeAttrResponse getNodeAttr;
        getNodeAttr.MutableNode()->SetSize(12345);
        env.Endpoint->SetResponse<TEvService::TGetNodeAttrMethod>(getNodeAttr);

        // larger than RdmaSerializedResponseThreshold
        const ui32 nameCount = 100;
        NProto::TListNodesResponse listNodes;
        for (ui32 i = 0; i < nameCount; ++i) {
            listNodes.AddNames(TString(64, 'a') + ToString(i));
            listNodes.AddNodes()->SetId(100 + i);
        }
        UNIT_ASSERT_GT(listNodes.ByteSizeLong(), 4_KB);
        env.Endpoint->SetResponse<TEvService::TListNodesMethod>(listNodes);

        env.UpdateRdmaConnection(env.Endpoint);
        env.EventTypeToProxyEventCount.clear();
        env.EventTypeToSerializedEventCount.clear();

        // a small response: the handler of the RDMA request parses it
        UNIT_ASSERT_VALUES_EQUAL(
            12345,
            env.Service
                .GetNodeAttr(env.Headers, env.FileSystemId, env.NodeId, "")
                ->Record.GetNode()
                .GetSize());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            env.EventTypeToSerializedEventCount
                [TEvService::EvGetNodeAttrResponse]);

        // a large one: the actor that has sent the request parses it
        const auto response =
            env.Service.ListNodes(env.Headers, env.FileSystemId, RootNodeId);
        UNIT_ASSERT_VALUES_EQUAL(nameCount, response->Record.NamesSize());
        UNIT_ASSERT_VALUES_EQUAL(
            TString(64, 'a') + "99",
            response->Record.GetNames(99));
        UNIT_ASSERT_VALUES_EQUAL(199, response->Record.GetNodes(99).GetId());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.EventTypeToSerializedEventCount
                [TEvService::EvListNodesResponse]);

        UNIT_ASSERT(env.EventTypeToProxyEventCount.empty());
    }

    Y_UNIT_TEST(ShouldGetResponsesWithDataParsedOverRdma)
    {
        // larger than RdmaSerializedResponseThreshold
        const auto data = GenerateValidateData(2 * DefaultBlockSize);

        {
            TRdmaEnv env;

            NProto::TReadDataResponse answer;
            answer.SetBuffer(data);
            env.Endpoint->SetResponse<TEvService::TReadDataMethod>(answer);
            env.UpdateRdmaConnection(env.Endpoint);
            env.EventTypeToSerializedEventCount.clear();

            UNIT_ASSERT_VALUES_EQUAL(data, env.ReadData(0, data.size()));
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                env.Endpoint
                    ->MethodIdToRequestCount[TEvService::EvReadDataRequest]);
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                env.EventTypeToSerializedEventCount
                    [TEvService::EvReadDataResponse]);
        }

        {
            NProto::TStorageConfig storageConfig;
            storageConfig.SetTwoStageReadEnabled(true);
            storageConfig.SetTwoStageReadThreshold(1);

            TRdmaEnv env(storageConfig);

            NProtoPrivate::TDescribeDataResponse answer;
            answer.SetFileSize(data.size());
            auto* range = answer.AddFreshDataRanges();
            range->SetOffset(0);
            range->SetContent(data);
            env.Endpoint->SetResponse<TEvIndexTablet::TDescribeDataMethod>(
                answer);
            env.UpdateRdmaConnection(env.Endpoint);
            env.EventTypeToSerializedEventCount.clear();

            UNIT_ASSERT_VALUES_EQUAL(data, env.ReadData(0, data.size()));
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                env.Endpoint->MethodIdToRequestCount
                    [TEvIndexTablet::EvDescribeDataRequest]);
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                env.EventTypeToSerializedEventCount
                    [TEvIndexTablet::EvDescribeDataResponse]);
        }
    }

    Y_UNIT_TEST(ShouldRejectMetadataRequestIfRdmaRequestFails)
    {
        TRdmaEnv env;
        env.Endpoint->Failing = true;
        env.UpdateRdmaConnection(env.Endpoint);
        env.EventTypeToProxyEventCount.clear();

        env.Service.SendGetNodeAttrRequest(
            env.Headers,
            env.FileSystemId,
            env.NodeId,
            "");
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_REJECTED),
            env.Service.RecvGetNodeAttrResponse()->GetError().GetCode());

        env.Service.SendGetNodeAttrRequest(
            env.Headers,
            env.FileSystemId,
            RootNodeId,
            "file");
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_REJECTED),
            env.Service.RecvGetNodeAttrResponse()->GetError().GetCode());

        UNIT_ASSERT(env.EventTypeToProxyEventCount.empty());
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            env.Endpoint
                ->MethodIdToRequestCount[TEvService::EvGetNodeAttrRequest]);
    }

    Y_UNIT_TEST(ShouldSendRequestToShardOverRdmaConnectionOfShard)
    {
        TRdmaEnv env;

        const TString shardId = "shard";
        const ui64 shardFileSystemEventSourceId = 222;
        auto shardEndpoint = std::make_shared<TTestRdmaClientEndpoint>();
        env.Service.CreateFileStore(shardId, 1000);

        // the shard is known only from the response of the leader
        NProto::TGetNodeAttrResponse leaderResponse;
        leaderResponse.MutableNode()->SetShardFileSystemId(shardId);
        leaderResponse.MutableNode()->SetShardNodeName("shard-node");
        env.Endpoint->SetResponse<TEvService::TGetNodeAttrMethod>(
            leaderResponse);

        NProto::TGetNodeAttrResponse shardResponse;
        shardResponse.MutableNode()->SetSize(12345);
        shardEndpoint->SetResponse<TEvService::TGetNodeAttrMethod>(
            shardResponse);

        env.UpdateRdmaConnection(env.Endpoint);
        env.UpdateRdmaConnection(
            shardId,
            shardEndpoint,
            shardFileSystemEventSourceId);
        env.EventTypeToProxyEventCount.clear();

        UNIT_ASSERT_VALUES_EQUAL(
            12345,
            env.Service
                .GetNodeAttr(env.Headers, env.FileSystemId, RootNodeId, "file")
                ->Record.GetNode()
                .GetSize());

        UNIT_ASSERT(env.EventTypeToProxyEventCount.empty());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.Endpoint
                ->MethodIdToRequestCount[TEvService::EvGetNodeAttrRequest]);
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            shardEndpoint
                ->MethodIdToRequestCount[TEvService::EvGetNodeAttrRequest]);

        const auto leaderRequest =
            GetRequest<TEvService::TGetNodeAttrMethod>(*env.Endpoint);
        UNIT_ASSERT_VALUES_EQUAL(
            env.FileSystemId,
            leaderRequest.GetFileSystemId());
        UNIT_ASSERT_VALUES_EQUAL("file", leaderRequest.GetName());
        UNIT_ASSERT_VALUES_EQUAL(
            env.FileSystemEventSourceId,
            leaderRequest.GetHeaders().GetFileSystemEventSourceId());

        const auto shardRequest =
            GetRequest<TEvService::TGetNodeAttrMethod>(*shardEndpoint);
        UNIT_ASSERT_VALUES_EQUAL(shardId, shardRequest.GetFileSystemId());
        UNIT_ASSERT_VALUES_EQUAL("shard-node", shardRequest.GetName());
        UNIT_ASSERT_VALUES_EQUAL(
            shardFileSystemEventSourceId,
            shardRequest.GetHeaders().GetFileSystemEventSourceId());

        // the shard has lost its connection: its tablet has no such session
        env.UpdateRdmaConnection(
            shardId,
            nullptr /* endpoint */,
            0 /* fileSystemEventSourceId */);

        env.Service.SendGetNodeAttrRequest(
            env.Headers,
            env.FileSystemId,
            RootNodeId,
            "file");
        UNIT_ASSERT(
            HasError(env.Service.RecvGetNodeAttrResponse()->GetError()));

        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.EventTypeToProxyEventCount[TEvService::EvGetNodeAttrRequest]);
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            env.Endpoint
                ->MethodIdToRequestCount[TEvService::EvGetNodeAttrRequest]);
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            shardEndpoint
                ->MethodIdToRequestCount[TEvService::EvGetNodeAttrRequest]);
    }

    Y_UNIT_TEST(ShouldSendListNodesOverRdma)
    {
        TRdmaEnv env;
        env.Endpoint->MaxResponseBufferSize = 4_MB + 4_KB;

        NProto::TListNodesResponse listNodes;
        listNodes.AddNames("name");
        listNodes.AddNodes()->SetId(777);
        env.Endpoint->SetResponse<TEvService::TListNodesMethod>(listNodes);

        env.UpdateRdmaConnection(env.Endpoint);
        env.EventTypeToProxyEventCount.clear();

        // the tablet has another file: the response comes from the endpoint
        const auto response =
            env.Service.ListNodes(env.Headers, env.FileSystemId, RootNodeId);
        UNIT_ASSERT_VALUES_EQUAL(1, response->Record.NamesSize());
        UNIT_ASSERT_VALUES_EQUAL("name", response->Record.GetNames(0));
        UNIT_ASSERT_VALUES_EQUAL(777, response->Record.GetNodes(0).GetId());

        UNIT_ASSERT(env.EventTypeToProxyEventCount.empty());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.Endpoint->MethodIdToRequestCount.size());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.Endpoint
                ->MethodIdToRequestCount[TEvService::EvListNodesRequest]);
        UNIT_ASSERT_VALUES_EQUAL(
            env.FileSystemEventSourceId,
            GetRequest<TEvService::TListNodesMethod>(*env.Endpoint)
                .GetHeaders()
                .GetFileSystemEventSourceId());
        // the size of a page is not known in advance
        UNIT_ASSERT_GE(
            env.Endpoint
                ->MethodIdToResponseBufferSize[TEvService::EvListNodesRequest],
            2_MB);
        UNIT_ASSERT_LT(
            env.Endpoint
                ->MethodIdToResponseBufferSize[TEvService::EvListNodesRequest],
            env.Endpoint->MaxResponseBufferSize);

        // a larger page is requested again
        env.Endpoint->MinResponseBufferSize = 3_MB;
        env.Service.ListNodes(env.Headers, env.FileSystemId, RootNodeId);
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            env.Endpoint
                ->MethodIdToRequestCount[TEvService::EvListNodesRequest]);
        UNIT_ASSERT_GT(
            env.Endpoint
                ->MethodIdToResponseBufferSize[TEvService::EvListNodesRequest],
            4_MB);
        env.Endpoint->MinResponseBufferSize = 0;

        env.Endpoint->Failing = true;
        env.Service.SendListNodesRequest(
            env.Headers,
            env.FileSystemId,
            RootNodeId);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_REJECTED),
            env.Service.RecvListNodesResponse()->GetError().GetCode());
        UNIT_ASSERT(env.EventTypeToProxyEventCount.empty());
    }

    Y_UNIT_TEST(ShouldSendListNodesInternalAndGetNodeAttrBatchOverRdma)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetUseListNodesInternal(true);

        TRdmaEnv env(storageConfig);
        env.Endpoint->MaxResponseBufferSize = 4_MB + 4_KB;

        // there is no such filesystem: the endpoint answers for it
        const TString shardId = "shard";
        const ui64 shardEventSourceId = 222;

        NProtoPrivate::TListNodesInternalResponse listNodes;
        {
            TListNodesInternalResponseBuilder builder(
                listNodes,
                2 /* nameBufferSize */,
                2 * shardId.size() + 14 /* externalRefBufferSize */,
                2 /* nameCount */,
                2 /* externalRefCount */);
            UNIT_ASSERT(builder.AddNodeRef("a", shardId, "shard-a"));
            UNIT_ASSERT(builder.AddNodeRef("b", shardId, "shard-b"));
        }
        env.Endpoint->SetResponse<TEvIndexTablet::TListNodesInternalMethod>(
            listNodes);

        NProto::TGetNodeAttrBatchResponse batch;
        batch.AddResponses()->MutableNode()->SetId(101);
        batch.AddResponses()->MutableNode()->SetId(102);
        env.Endpoint->SetResponse<TEvIndexTablet::TGetNodeAttrBatchMethod>(
            batch);

        env.UpdateRdmaConnection(env.Endpoint);
        env.UpdateRdmaConnection(shardId, env.Endpoint, shardEventSourceId);
        env.EventTypeToProxyEventCount.clear();

        const auto response =
            env.Service.ListNodes(env.Headers, env.FileSystemId, RootNodeId);
        UNIT_ASSERT_VALUES_EQUAL(2, response->Record.NamesSize());
        UNIT_ASSERT_VALUES_EQUAL("a", response->Record.GetNames(0));
        UNIT_ASSERT_VALUES_EQUAL("b", response->Record.GetNames(1));
        UNIT_ASSERT_VALUES_EQUAL(101, response->Record.GetNodes(0).GetId());
        UNIT_ASSERT_VALUES_EQUAL(102, response->Record.GetNodes(1).GetId());

        UNIT_ASSERT(env.EventTypeToProxyEventCount.empty());
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            env.Endpoint->MethodIdToRequestCount.size());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.Endpoint->MethodIdToRequestCount
                [TEvIndexTablet::EvListNodesInternalRequest]);
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.Endpoint->MethodIdToRequestCount
                [TEvIndexTablet::EvGetNodeAttrBatchRequest]);

        UNIT_ASSERT_GE(
            env.Endpoint->MethodIdToResponseBufferSize
                [TEvIndexTablet::EvListNodesInternalRequest],
            2_MB);
        UNIT_ASSERT_LT(
            env.Endpoint->MethodIdToResponseBufferSize
                [TEvIndexTablet::EvListNodesInternalRequest],
            env.Endpoint->MaxResponseBufferSize);

        const auto batchRequest =
            GetRequest<TEvIndexTablet::TGetNodeAttrBatchMethod>(*env.Endpoint);
        UNIT_ASSERT_VALUES_EQUAL(shardId, batchRequest.GetFileSystemId());
        UNIT_ASSERT_VALUES_EQUAL(2, batchRequest.NamesSize());
        UNIT_ASSERT_VALUES_EQUAL("shard-a", batchRequest.GetNames(0));
        UNIT_ASSERT_VALUES_EQUAL("shard-b", batchRequest.GetNames(1));
        UNIT_ASSERT_VALUES_EQUAL(
            shardEventSourceId,
            batchRequest.GetHeaders().GetFileSystemEventSourceId());
        // grows with the number of the names
        UNIT_ASSERT_LT(
            env.Endpoint->MethodIdToResponseBufferSize
                [TEvIndexTablet::EvGetNodeAttrBatchRequest],
            8_KB);
        UNIT_ASSERT_GT(
            env.Endpoint->MethodIdToResponseBufferSize
                [TEvIndexTablet::EvGetNodeAttrBatchRequest],
            4_KB + 256);
    }

    Y_UNIT_TEST(ShouldPassThrottlingOfRdmaServerToClient)
    {
        TRdmaEnv env;
        env.Endpoint->Throttling = true;
        env.UpdateRdmaConnection(env.Endpoint);

        const auto data = GenerateValidateData(DefaultBlockSize);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_FS_THROTTLED),
            env.GetWriteDataError(0, data));
        UNIT_ASSERT_VALUES_EQUAL(0, env.ProxyRequests);
        // it comes as a transport error: from the id of the proxy
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.EventTypeToEventFromProxyIdCount
                [TEvService::EvWriteDataResponse]);
    }

    Y_UNIT_TEST(ShouldPassThrottlingOfTabletToClient)
    {
        TRdmaEnv env;
        NProto::TWriteDataResponse response;
        *response.MutableError() = MakeError(E_FS_THROTTLED, "Throttled");
        env.Endpoint->SetResponse<TEvService::TWriteDataMethod>(response);
        env.UpdateRdmaConnection(env.Endpoint);

        const auto data = GenerateValidateData(DefaultBlockSize);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_FS_THROTTLED),
            env.GetWriteDataError(0, data));
        UNIT_ASSERT_VALUES_EQUAL(0, env.ProxyRequests);
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            env.EventTypeToEventFromProxyIdCount
                [TEvService::EvWriteDataResponse]);
    }

    Y_UNIT_TEST(ShouldRejectThreeStageWriteIfGenerateBlobIdsFailsOverRdma)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetThreeStageWriteEnabled(true);
        storageConfig.SetThreeStageWriteThreshold(1);

        TRdmaEnv env(storageConfig);
        env.Endpoint->Failing = true;
        env.UpdateRdmaConnection(env.Endpoint);

        const auto data = GenerateValidateData(DefaultBlockSize);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_REJECTED),
            env.GetWriteDataError(0, data));

        UNIT_ASSERT_VALUES_EQUAL(0, env.ProxyRequests);
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.Endpoint->MethodIdToRequestCount.size());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.Endpoint->MethodIdToRequestCount
                [TEvIndexTablet::EvGenerateBlobIdsRequest]);
    }
}

}   // namespace NCloud::NFileStore::NStorage
