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

    Y_UNIT_TEST(ShouldSendReadDataOverRdmaIfTabletReturnsPayload)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetExternalReadDataPayload(true);

        TRdmaEnv env(storageConfig);

        const auto data = GenerateValidateData(DefaultBlockSize);
        NProto::TReadDataResponse answer;
        answer.SetLength(data.size());
        env.Endpoint->SetResponse<TEvService::TReadDataMethod>(answer, data);
        env.UpdateRdmaConnection(env.Endpoint);

        // nothing was written: the data comes from the endpoint
        UNIT_ASSERT_VALUES_EQUAL(data, env.ReadData(0, data.size()));

        const TVector<TString> iovecs = {
            TString(1000, 0),
            TString(data.size() - 1000, 0)};
        env.Service.ReadData(
            env.Headers,
            env.FileSystemId,
            env.NodeId,
            env.Handle,
            0 /* offset */,
            data.size(),
            iovecs);
        UNIT_ASSERT_VALUES_EQUAL(data, iovecs[0] + iovecs[1]);

        UNIT_ASSERT_VALUES_EQUAL(0, env.ProxyReadRequests);
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            env.Endpoint
                ->MethodIdToRequestCount[TEvService::EvReadDataRequest]);
    }

    Y_UNIT_TEST(ShouldSendReadDataWithPayloadAgainIfResponseDoesNotFit)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetExternalReadDataPayload(true);

        TRdmaEnv env(storageConfig);

        const auto data = GenerateValidateData(DefaultBlockSize);
        NProto::TReadDataResponse answer;
        answer.SetLength(data.size());
        env.Endpoint->SetResponse<TEvService::TReadDataMethod>(answer, data);
        env.Endpoint->MinResponseBufferSize = 3 * data.size();
        env.UpdateRdmaConnection(env.Endpoint);

        UNIT_ASSERT_VALUES_EQUAL(data, env.ReadData(0, data.size()));

        UNIT_ASSERT_VALUES_EQUAL(0, env.ProxyReadRequests);
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            env.Endpoint
                ->MethodIdToRequestCount[TEvService::EvReadDataRequest]);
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
