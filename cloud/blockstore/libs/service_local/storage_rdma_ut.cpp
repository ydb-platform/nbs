#include "storage_rdma.h"

#include "rdma_protocol.h"

#include <cloud/blockstore/libs/diagnostics/server_stats.h>
#include <cloud/blockstore/libs/service/context.h>
#include <cloud/blockstore/libs/service/storage.h>
#include <cloud/blockstore/libs/service/storage_provider.h>
#include <cloud/blockstore/libs/storage/protos/disk.pb.h>

#include <cloud/storage/core/libs/rdma/iface/client.h>
#include <cloud/storage/core/libs/rdma/iface/protobuf.h>
#include <cloud/storage/core/libs/rdma/iface/protocol.h>

#include <library/cpp/testing/common/env.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

#define UNIT_ASSERT_SUCCEEDED(e) \
    UNIT_ASSERT_C(SUCCEEDED(e.GetCode()), e.GetMessage())

class TTestClientEndpoint: public NCloud::NStorage::NRdma::IClientEndpoint
{
    struct TRequest: NCloud::NStorage::NRdma::TClientRequest
    {
        TRequest(
                NCloud::NStorage::NRdma::IClientRequestHandlerPtr handler,
                std::unique_ptr<NCloud::NStorage::NRdma::TNullContext> context)
            : TClientRequest(std::move(handler), std::move(context))
        {}
    };

    // the endpoint owns the buffers, as the buffer pool does: a reconnect
    // reuses them whatever requests still point into them
    TVector<char> RequestBuffer;
    TVector<char> ResponseBuffer;

public:
    TResultOrError<NCloud::NStorage::NRdma::TClientRequestPtr> AllocateRequest(
        NCloud::NStorage::NRdma::IClientRequestHandlerPtr handler,
        std::unique_ptr<NCloud::NStorage::NRdma::TNullContext> context,
        size_t requestBytes,
        size_t responseBytes) override
    {
        RequestBuffer.assign(requestBytes, 0);
        ResponseBuffer.assign(responseBytes, 0);

        auto req =
            std::make_unique<TRequest>(std::move(handler), std::move(context));
        req->RequestBuffer = {RequestBuffer.data(), RequestBuffer.size()};
        req->ResponseBuffer = {ResponseBuffer.data(), ResponseBuffer.size()};

        return NCloud::NStorage::NRdma::TClientRequestPtr(std::move(req));
    }

    ui64 SendRequest(
        NCloud::NStorage::NRdma::TClientRequestPtr req,
        TCallContextBasePtr callContext) override
    {
        Y_UNUSED(callContext);

        auto* serializer = TBlockStoreProtocol::Serializer();
        auto [result, error] = serializer->Parse(req->RequestBuffer);
        UNIT_ASSERT_SUCCEEDED(error);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(TBlockStoreProtocol::ReadDeviceBlocksRequest),
            result.MsgId);

        const auto& request =
            static_cast<NProto::TReadDeviceBlocksRequest&>(*result.Proto);
        TString data(request.GetBlockSize() * request.GetBlocksCount(), 'r');

        const size_t responseBytes =
            NCloud::NStorage::NRdma::TProtoMessageSerializer::SerializeWithData(
                req->ResponseBuffer,
                TBlockStoreProtocol::ReadDeviceBlocksResponse,
                0,   // flags
                NProto::TReadDeviceBlocksResponse(),
                TSgList{{data.data(), data.size()}});

        auto handler = req->Handler;
        handler->HandleResponse(
            std::move(req),
            NCloud::NStorage::NRdma::RDMA_PROTO_OK,
            responseBytes);

        std::fill(ResponseBuffer.begin(), ResponseBuffer.end(), 0);

        return 1;
    }

    void CancelRequest(ui64 reqId) override
    {
        Y_UNUSED(reqId);
    }

    NThreading::TFuture<void> Stop() override
    {
        return MakeFuture();
    }

    void TryForceReconnect() override
    {}

    size_t GetMaxBufferSize() const override
    {
        return Max<size_t>();
    }
};

class TRdmaClientHelper: public NCloud::NStorage::NRdma::IClient
{
public:
    TVector<std::tuple<TString, ui32>> StartedEndpoints;

public:
    TFuture<NCloud::NStorage::NRdma::IClientEndpointPtr> StartEndpoint(
        TString host,
        ui32 port,
        TBuffer externalData) noexcept override
    {
        Y_UNUSED(externalData);

        StartedEndpoints.emplace_back(host, port);

        return MakeFuture<NCloud::NStorage::NRdma::IClientEndpointPtr>(
            std::make_shared<TTestClientEndpoint>());
    }

    TResultOrError<NCloud::NStorage::NRdma::IClientEndpointPtr> StartEndpoint(
        TString host,
        ui32 port,
        NCloud::IClientConnectionHandlerPtr handler,
        TBuffer externalData) noexcept override
    {
        Y_UNUSED(handler);
        Y_UNUSED(externalData);

        StartedEndpoints.emplace_back(host, port);

        return NCloud::NStorage::NRdma::IClientEndpointPtr(
            std::make_shared<TTestClientEndpoint>());
    }

    void Start() override
    {}

    void Stop() override
    {}

    void DumpHtml(IOutputStream& out) const override
    {
        Y_UNUSED(out);
    }

    bool IsAlignedDataEnabled() const override
    {
        return false;
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TRdmaStorageTest)
{
    Y_UNIT_TEST(ShouldCreateEndpointForEachDeviceOnSameHost)
    {
        auto client = std::make_shared<TRdmaClientHelper>();
        auto provider = CreateRdmaStorageProvider(
            NCloud::NBlockStore::CreateServerStatsStub(),
            client,
            ERdmaTaskQueueOpt::DontUse);

        NProto::TVolume volume;
        volume.SetDiskId("disk0");
        volume.SetBlockSize(4096);
        volume.SetBlocksCount(1000000);
        volume.SetStorageMediaKind(NProto::STORAGE_MEDIA_SSD_NONREPLICATED);

        TString hostName = "host1";
        ui32 hostPort = 1111;
        for (auto i = 0; i < 2; i++) {
            auto* device = volume.AddDevices();
            device->SetDeviceName("dev" + std::to_string(i));
            device->SetDeviceUUID("uuid" + std::to_string(i));
            device->SetAgentId(hostName);
            device->SetBlockCount(4'000);
            device->SetPhysicalOffset(32'000);
            auto* rdma = device->MutableRdmaEndpoint();
            rdma->SetHost(hostName);
            rdma->SetPort(hostPort);
        }

        auto future = provider->CreateStorage(
            volume,
            "",
            NProto::VOLUME_ACCESS_READ_WRITE);
        auto storage = future.GetValue();

        UNIT_ASSERT_VALUES_EQUAL(2, client->StartedEndpoints.size());

        for (auto i = 0; i < 2; i++) {
            UNIT_ASSERT_VALUES_EQUAL(
                hostName,
                std::get<0>(client->StartedEndpoints[i]));
            UNIT_ASSERT_VALUES_EQUAL(
                hostPort,
                std::get<1>(client->StartedEndpoints[i]));
        }
    }

    Y_UNIT_TEST(ShouldReadResponseBufferOnlyInsideCallback)
    {
        auto client = std::make_shared<TRdmaClientHelper>();
        auto provider = CreateRdmaStorageProvider(
            NCloud::NBlockStore::CreateServerStatsStub(),
            client,
            ERdmaTaskQueueOpt::Use);

        NProto::TVolume volume;
        volume.SetDiskId("disk0");
        volume.SetBlockSize(4096);
        volume.SetBlocksCount(4'000);
        volume.SetStorageMediaKind(NProto::STORAGE_MEDIA_SSD_NONREPLICATED);

        auto* device = volume.AddDevices();
        device->SetDeviceUUID("uuid0");
        device->SetBlockCount(4'000);
        device->MutableRdmaEndpoint()->SetHost("host1");
        device->MutableRdmaEndpoint()->SetPort(1111);

        auto storage = provider->CreateStorage(
            volume,
            "",
            NProto::VOLUME_ACCESS_READ_WRITE).GetValueSync();
        UNIT_ASSERT(storage);

        TString buffer(4096, 0);
        auto request = std::make_shared<NProto::TReadBlocksLocalRequest>();
        request->SetStartIndex(0);
        request->SetBlocksCount(1);
        request->SetBlockSize(4096);
        request->Sglist = TGuardedSgList({{buffer.data(), buffer.size()}});

        auto response = storage->ReadBlocksLocal(
            MakeIntrusive<TCallContext>(),
            std::move(request)).GetValueSync();

        UNIT_ASSERT_SUCCEEDED(response.GetError());
        UNIT_ASSERT_VALUES_EQUAL(TString(4096, 'r'), buffer);
    }
}

}   // namespace NCloud::NBlockStore::NStorage
