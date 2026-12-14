#include "server_handler.h"

#include "error_handler.h"
#include "protocol.h"
#include "utils.h"

#include <cloud/blockstore/libs/common/block_range.h>
#include <cloud/blockstore/libs/diagnostics/server_stats.h>
#include <cloud/blockstore/libs/diagnostics/server_stats_test.h>
#include <cloud/blockstore/libs/service/context.h>
#include <cloud/blockstore/libs/service/device_handler.h>
#include <cloud/blockstore/libs/service/storage_test.h>
#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/stream/str.h>

#include <array>

namespace NCloud::NBlockStore::NBD {

using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

static const TString DefaultDiskId = "test";
static const ui64 DefaultBlocksCount = 1024;

////////////////////////////////////////////////////////////////////////////////

class TBootstrap
{
private:
    ILoggingServicePtr Logging;
    IStoragePtr Storage;

public:
    TBootstrap(
            ILoggingServicePtr logging,
            IStoragePtr storage)
        : Logging(std::move(logging))
        , Storage(std::move(storage))
    {}

    void Start()
    {
        if (Logging) {
            Logging->Start();
        }
    }

    void Stop()
    {
        if (Logging) {
            Logging->Stop();
        }
    }

    ILoggingServicePtr GetLogging()
    {
        return Logging;
    }

    IStoragePtr GetStorage()
    {
        return Storage;
    }
};

////////////////////////////////////////////////////////////////////////////////

std::unique_ptr<TBootstrap> CreateBootstrap(
    std::shared_ptr<TTestStorage> storage)
{
    return std::make_unique<TBootstrap>(
        CreateLoggingService("console", { TLOG_DEBUG }),
        std::move(storage));
}

////////////////////////////////////////////////////////////////////////////////

class TServerContext
    : public IServerContext
{
private:
    IOutputStream& Out;

public:
    TServerContext(IOutputStream& out)
        : Out(out)
    {}

    void Start() override
    {
    }

    void Stop() override
    {
    }

    bool AcquireRequest(size_t requestBytes) override
    {
        Y_UNUSED(requestBytes);
        return true;
    }

    void AbandonRequest(size_t) override
    {
    }

    void Enqueue(ITaskPtr task) override
    {
        task->Execute();
    }

    const NProto::TReadBlocksLocalResponse& WaitFor(
        const TFuture<NProto::TReadBlocksLocalResponse>& future) override
    {
        return future.GetValue(TDuration::Max());
    }

    const NProto::TWriteBlocksLocalResponse& WaitFor(
        const TFuture<NProto::TWriteBlocksLocalResponse>& future) override
    {
        return future.GetValue(TDuration::Max());
    }

    const NProto::TZeroBlocksResponse& WaitFor(
        const TFuture<NProto::TZeroBlocksResponse>& future) override
    {
        return future.GetValue(TDuration::Max());
    }

    void SendResponse(TServerResponsePtr response) override
    {
        Out.Write(response->HeaderBuffer.Data(), response->HeaderBuffer.Size());

        if (response->DataBuffer) {
            Out.Write(response->DataBuffer.get(), response->RequestBytes);
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

void SetupStorage(TTestStorage& storage)
{
    storage.ZeroBlocksHandler = [&] (
        TCallContextPtr callContext,
        std::shared_ptr<NProto::TZeroBlocksRequest> request)
    {
        Y_UNUSED(callContext);
        Y_UNUSED(request);
        return MakeFuture<NProto::TZeroBlocksResponse>();
    };

    storage.ReadBlocksLocalHandler = [&] (
        TCallContextPtr callContext,
        std::shared_ptr<NProto::TReadBlocksLocalRequest> request)
    {
        Y_UNUSED(callContext);
        Y_UNUSED(request);
        return MakeFuture<NProto::TReadBlocksLocalResponse>();
    };

    storage.WriteBlocksLocalHandler = [&] (
        TCallContextPtr callContext,
        std::shared_ptr<NProto::TWriteBlocksLocalRequest> request)
    {
        Y_UNUSED(callContext);
        Y_UNUSED(request);
        return MakeFuture<NProto::TWriteBlocksLocalResponse>();
    };
}

TExportInfo NegotiateClient(
    IServerHandler& handler,
    TStringStream& in,
    TStringStream& out)
{
    TRequestReader reader(in);
    TRequestWriter writer(out);

    writer.WriteClientHello(NBD_FLAG_C_FIXED_NEWSTYLE | NBD_FLAG_C_NO_ZEROES);
    writer.WriteOption(NBD_OPT_STRUCTURED_REPLY);
    writer.WriteOption(NBD_OPT_LIST);

    {
        TExportInfoRequest request;
        request.InfoTypes = { NBD_INFO_NAME, NBD_INFO_BLOCK_SIZE };

        TBufferRequestWriter requestOut;
        requestOut.WriteExportInfoRequest(request);

        writer.WriteOption(NBD_OPT_GO, AsStringBuf(requestOut.Buffer()));
    }

    UNIT_ASSERT(handler.NegotiateClient(out, in));

    TExportInfo result {};

    {
        TServerHello hello;
        UNIT_ASSERT(reader.ReadServerHello(hello));
        UNIT_ASSERT(hello.Flags == NBD_FLAG_FIXED_NEWSTYLE | NBD_FLAG_NO_ZEROES);
    }

    {
        TOptionReply reply;
        TBuffer replyData;
        UNIT_ASSERT(reader.ReadOptionReply(reply, replyData));
        UNIT_ASSERT(reply.Option == NBD_OPT_STRUCTURED_REPLY);
        UNIT_ASSERT(reply.Type == NBD_REP_ACK);
        UNIT_ASSERT(!replyData.Size());
    }

    {
        TOptionReply reply;
        TBuffer replyData;
        UNIT_ASSERT(reader.ReadOptionReply(reply, replyData));
        UNIT_ASSERT(reply.Option == NBD_OPT_LIST);
        UNIT_ASSERT(reply.Type == NBD_REP_SERVER);
        TBufferRequestReader response(replyData);

        TExportInfo exp {};
        UNIT_ASSERT(response.ReadExportList(exp));
        UNIT_ASSERT(exp.Name == DefaultDiskId);
    }

    {
        TOptionReply reply;
        TBuffer replyData;
        UNIT_ASSERT(reader.ReadOptionReply(reply, replyData));
        UNIT_ASSERT(reply.Option == NBD_OPT_LIST);
        UNIT_ASSERT(reply.Type == NBD_REP_ACK);
        UNIT_ASSERT(!replyData.Size());
    }

    {
        TOptionReply reply;
        TBuffer replyData;
        UNIT_ASSERT(reader.ReadOptionReply(reply, replyData));
        UNIT_ASSERT(reply.Option == NBD_OPT_GO);
        UNIT_ASSERT(reply.Type == NBD_REP_INFO);
        TBufferRequestReader replyIn(replyData);

        TExportInfo exp {};
        ui16 type;
        UNIT_ASSERT(replyIn.ReadExportInfo(exp, type));
        UNIT_ASSERT(type == NBD_INFO_NAME);
        UNIT_ASSERT(exp.Name == DefaultDiskId);
        result.Name = exp.Name;
    }

    {
        TOptionReply reply;
        TBuffer replyData;
        UNIT_ASSERT(reader.ReadOptionReply(reply, replyData));
        UNIT_ASSERT(reply.Option == NBD_OPT_GO);
        UNIT_ASSERT(reply.Type == NBD_REP_INFO);
        TBufferRequestReader replyIn(replyData);

        TExportInfo exp {};
        ui16 type;
        UNIT_ASSERT(replyIn.ReadExportInfo(exp, type));
        UNIT_ASSERT(type == NBD_INFO_BLOCK_SIZE);
        result.MinBlockSize = exp.MinBlockSize;
        result.OptBlockSize = exp.OptBlockSize;
        result.MaxBlockSize = exp.MaxBlockSize;
    }

    {
        TOptionReply reply;
        TBuffer replyData;
        UNIT_ASSERT(reader.ReadOptionReply(reply, replyData));
        UNIT_ASSERT(reply.Option == NBD_OPT_GO);
        UNIT_ASSERT(reply.Type == NBD_REP_INFO);
        TBufferRequestReader replyIn(replyData);

        TExportInfo exp {};
        ui16 type;
        UNIT_ASSERT(replyIn.ReadExportInfo(exp, type));
        UNIT_ASSERT(type == NBD_INFO_EXPORT);
        result.Size = exp.Size;
        result.Flags = exp.Flags;
    }

    {
        TOptionReply reply;
        TBuffer replyData;
        UNIT_ASSERT(reader.ReadOptionReply(reply, replyData));
        UNIT_ASSERT(reply.Option == NBD_OPT_GO);
        UNIT_ASSERT(reply.Type == NBD_REP_ACK);
        UNIT_ASSERT(!replyData.Size());
    }

    return result;
}

void ProcessRequests(
    IServerHandler& handler,
    TStringStream& in,
    TStringStream& out,
    ui32 length = 4*1024)
{
    TRequestReader reader(in);
    TRequestWriter writer(out);

    {
        TRequest request;
        request.Magic = NBD_REQUEST_MAGIC;
        request.Flags = 0;
        request.Type = NBD_CMD_READ;
        request.Handle = 1;
        request.From = 0;
        request.Length = length;

        writer.WriteRequest(request);
    }

    {
        TRequest request;
        request.Magic = NBD_REQUEST_MAGIC;
        request.Flags = 0;
        request.Type = NBD_CMD_WRITE;
        request.Handle = 2;
        request.From = 0;
        request.Length = length;

        writer.WriteRequest(request, TString(request.Length, 'a'));
    }

    {
        TRequest request;
        request.Magic = NBD_REQUEST_MAGIC;
        request.Flags = 0;
        request.Type = NBD_CMD_WRITE_ZEROES;
        request.Handle = 3;
        request.From = 0;
        request.Length = length;

        writer.WriteRequest(request);
    }

    auto ctx = MakeIntrusive<TServerContext>(in);
    handler.ProcessRequests(ctx, out, in, nullptr);

    {
        TStructuredReply reply;
        TBuffer replyData;
        UNIT_ASSERT(reader.ReadStructuredReply(reply));
        reader.ReadStructuredReplyData(reply, replyData);
        UNIT_ASSERT(reply.Type == NBD_REPLY_TYPE_OFFSET_DATA);
        UNIT_ASSERT(reply.Handle == 1);
        UNIT_ASSERT(replyData.Size() == length);
    }

    {
        TStructuredReply reply;
        TBuffer replyData;
        UNIT_ASSERT(reader.ReadStructuredReply(reply));
        reader.ReadStructuredReplyData(reply, replyData);
        UNIT_ASSERT(reply.Type == NBD_REPLY_TYPE_NONE);
        UNIT_ASSERT(reply.Handle == 2);
        UNIT_ASSERT(!replyData.Size());
    }

    {
        TStructuredReply reply;
        TBuffer replyData;
        UNIT_ASSERT(reader.ReadStructuredReply(reply));
        reader.ReadStructuredReplyData(reply, replyData);
        UNIT_ASSERT(reply.Type == NBD_REPLY_TYPE_NONE);
        UNIT_ASSERT(reply.Handle == 3);
        UNIT_ASSERT(!replyData.Size());
    }
}

void ProcessUnalignedRequests(
    IServerHandler& handler,
    TStringStream& in,
    TStringStream& out)
{
    TRequestReader reader(in);
    TRequestWriter writer(out);

    {
        TRequest request;
        request.Magic = NBD_REQUEST_MAGIC;
        request.Flags = 0;
        request.Type = NBD_CMD_READ;
        request.Handle = 1;
        request.From = 13 * 512;
        request.Length = 11 * 512;

        writer.WriteRequest(request);
    }

    {
        TRequest request;
        request.Magic = NBD_REQUEST_MAGIC;
        request.Flags = 0;
        request.Type = NBD_CMD_WRITE;
        request.Handle = 2;
        request.From = 8 * 512;
        request.Length = 13 * 512;

        writer.WriteRequest(request, TString(request.Length, 'a'));
    }

    {
        TRequest request;
        request.Magic = NBD_REQUEST_MAGIC;
        request.Flags = 0;
        request.Type = NBD_CMD_WRITE_ZEROES;
        request.Handle = 3;
        request.From = 13 * 512;
        request.Length = 8 * 512;

        writer.WriteRequest(request);
    }

    auto ctx = MakeIntrusive<TServerContext>(in);
    handler.ProcessRequests(ctx, out, in, nullptr);

    {
        TStructuredReply reply;
        TBuffer replyData;
        UNIT_ASSERT(reader.ReadStructuredReply(reply));
        reader.ReadStructuredReplyData(reply, replyData);
        UNIT_ASSERT(reply.Type == NBD_REPLY_TYPE_OFFSET_DATA);
        UNIT_ASSERT(reply.Handle == 1);
        UNIT_ASSERT(replyData.Size() == 11 * 512);
    }

    {
        TStructuredReply reply;
        TBuffer replyData;
        UNIT_ASSERT(reader.ReadStructuredReply(reply));
        reader.ReadStructuredReplyData(reply, replyData);
        UNIT_ASSERT(reply.Type == NBD_REPLY_TYPE_NONE);
        UNIT_ASSERT(reply.Handle == 2);
        UNIT_ASSERT(!replyData.Size());
    }

    {
        TStructuredReply reply;
        TBuffer replyData;
        UNIT_ASSERT(reader.ReadStructuredReply(reply));
        reader.ReadStructuredReplyData(reply, replyData);
        UNIT_ASSERT(reply.Type == NBD_REPLY_TYPE_NONE);
        UNIT_ASSERT(reply.Handle == 3);
        UNIT_ASSERT(!replyData.Size());
    }
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TServerHandlerTest)
{
    Y_UNIT_TEST(ShouldAccountOnlyRegisteredWritesOnFailure)
    {
        enum EFailure
        {
            Checkpoint,
            Payload,
            Send,
            Disconnect
        };

        for (auto failure: {Checkpoint, Payload, Send, Disconnect}) {
            auto storage = std::make_shared<TTestStorage>();
            SetupStorage(*storage);
            auto stats = std::make_shared<TTestServerStats>();
            ui32 started = 0;
            TVector<ui32> errors;
            bool uncertain = false;
            bool clientFault = false;
            stats->RequestStartedHandler = [&](auto&, auto&, auto&, const auto&)
            {
                ++started;
            };
            stats->RequestCompletedHandler =
                [&](auto&, auto& metric, auto&, const auto& error)
            {
                errors.push_back(error.GetCode());
                uncertain = metric.ResponseDeliveryUncertain;
                clientFault = metric.ClientFault;
            };
            TStorageOptions options;
            options.DiskId = DefaultDiskId;
            options.BlockSize = DefaultBlockSize;
            options.BlocksCount = DefaultBlocksCount;
            if (failure == Checkpoint) {
                options.CheckpointId = "checkpoint";
            }
            auto handler =
                CreateServerHandlerFactory(
                    CreateDefaultDeviceHandlerFactory(),
                    CreateLoggingService("console"),
                    storage,
                    stats,
                    CreateErrorHandlerStub(),
                    options)
                    ->CreateHandler();
            TStringStream in;
            TStringStream out;
            NegotiateClient(*handler, in, out);

            struct TCaptureContext: TServerContext
            {
                TServerResponsePtr Response;
                size_t AbandonedBytes = 0;
                using TServerContext::TServerContext;

                void AbandonRequest(size_t bytes) override
                {
                    AbandonedBytes += bytes;
                }

                void SendResponse(TServerResponsePtr response) override
                {
                    Response = std::move(response);
                }
            };

            auto ctx = MakeIntrusive<TCaptureContext>(in);
            TRequest request{};
            request.Magic = NBD_REQUEST_MAGIC;
            request.Type = NBD_CMD_WRITE;
            request.Handle = 1;
            request.Length = failure == Checkpoint ? 0 : 4096;
            TRequestWriter writer(out);
            writer.WriteRequest(request, TString(request.Length, 'a'));
            if (failure == Disconnect) {
                TRequest disconnect{};
                disconnect.Magic = NBD_REQUEST_MAGIC;
                disconnect.Type = NBD_CMD_DISC;
                writer.WriteRequest(disconnect);
            }
            if (failure == Payload) {
                out.Str().pop_back();
                UNIT_ASSERT_EXCEPTION(
                    handler->ProcessRequests(ctx, out, in, nullptr),
                    yexception);
            } else {
                handler->ProcessRequests(ctx, out, in, nullptr);
            }
            if (failure == Checkpoint) {
                TRequestReader reader(in);
                TStructuredReply reply;
                TBuffer data;
                UNIT_ASSERT(reader.ReadStructuredReply(reply));
                UNIT_ASSERT(reply.Type == NBD_REPLY_TYPE_ERROR);
                reader.ReadStructuredReplyData(reply, data);
                UNIT_ASSERT(reply.Error.Error == NBD_EINVAL);
                UNIT_ASSERT_VALUES_EQUAL(0, started);
                UNIT_ASSERT(errors.empty());
                continue;
            }
            if (failure == Send || failure == Disconnect) {
                UNIT_ASSERT(ctx->Response);
                UNIT_ASSERT(errors.empty());
                if (failure == Send) {
                    struct TBrokenOutput: IOutputStream
                    {
                        void DoWrite(const void*, size_t) override
                        {
                            ythrow yexception() << "disconnected";
                        }
                    } broken;

                    UNIT_ASSERT_EXCEPTION(
                        handler->SendResponse(broken, *ctx->Response),
                        yexception);
                } else {
                    handler->CancelResponse(*ctx->Response);
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(1, started);
            UNIT_ASSERT_VALUES_EQUAL(1, errors.size());
            UNIT_ASSERT_VALUES_EQUAL(
                failure == Payload || failure == Send,
                uncertain);
            UNIT_ASSERT_VALUES_EQUAL(failure == Disconnect, clientFault);
            UNIT_ASSERT_VALUES_EQUAL(
                failure == Payload ? 4096 : 0,
                ctx->AbandonedBytes);
            UNIT_ASSERT_VALUES_EQUAL(E_CANCELLED, errors[0]);
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                handler->CollectRequests(
                    [](const auto&, const auto&, auto) {}));
        }
    }

    Y_UNIT_TEST(ShouldNegotiateClient)
    {
        auto storage = std::make_shared<TTestStorage>();
        SetupStorage(*storage);

        auto bootstrap = CreateBootstrap(storage);
        bootstrap->Start();

        TStorageOptions options;
        options.DiskId = DefaultDiskId;
        options.BlockSize = DefaultBlockSize;
        options.BlocksCount = DefaultBlocksCount;

        auto factory = CreateServerHandlerFactory(
            CreateDefaultDeviceHandlerFactory(),
            bootstrap->GetLogging(),
            bootstrap->GetStorage(),
            CreateServerStatsStub(),
            CreateErrorHandlerStub(),
            options);

        auto handler = factory->CreateHandler();

        TStringStream in;
        TStringStream out;

        NegotiateClient(*handler, in, out);

        bootstrap->Stop();
    }

    Y_UNIT_TEST(ShouldHandleRequests)
    {
        auto storage = std::make_shared<TTestStorage>();
        SetupStorage(*storage);

        auto bootstrap = CreateBootstrap(storage);
        bootstrap->Start();

        TStorageOptions options;
        options.DiskId = DefaultDiskId;
        options.BlockSize = DefaultBlockSize;
        options.BlocksCount = DefaultBlocksCount;

        auto factory = CreateServerHandlerFactory(
            CreateDefaultDeviceHandlerFactory(),
            bootstrap->GetLogging(),
            bootstrap->GetStorage(),
            CreateServerStatsStub(),
            CreateErrorHandlerStub(),
            options);

        auto handler = factory->CreateHandler();

        TStringStream in;
        TStringStream out;

        NegotiateClient(*handler, in, out);
        ProcessRequests(*handler, in, out);
        ProcessRequests(*handler, in, out, 0);

        bootstrap->Stop();
    }

    Y_UNIT_TEST(ShouldSendMinBlockSizeToClientIfNeeded)
    {
        auto storage = std::make_shared<TTestStorage>();
        SetupStorage(*storage);

        auto bootstrap = CreateBootstrap(storage);
        bootstrap->Start();

        const ui32 defaultMinBlockSize = 512;
        const ui32 blockSize = 8192;

        TStorageOptions options;
        options.DiskId = DefaultDiskId;
        options.BlockSize = blockSize;
        options.BlocksCount = DefaultBlocksCount;

        {
            auto factory = CreateServerHandlerFactory(
                CreateDefaultDeviceHandlerFactory(),
                bootstrap->GetLogging(),
                bootstrap->GetStorage(),
                CreateServerStatsStub(),
                CreateErrorHandlerStub(),
                options);

            auto handler = factory->CreateHandler();

            TStringStream in;
            TStringStream out;

            auto exportInfo = NegotiateClient(*handler, in, out);
            UNIT_ASSERT_VALUES_EQUAL(defaultMinBlockSize, exportInfo.MinBlockSize);
            UNIT_ASSERT_VALUES_EQUAL(blockSize, exportInfo.OptBlockSize);
        }

        {
            options.UnalignedRequestsDisabled = true;

            auto factory = CreateServerHandlerFactory(
                CreateDefaultDeviceHandlerFactory(),
                bootstrap->GetLogging(),
                bootstrap->GetStorage(),
                CreateServerStatsStub(),
                CreateErrorHandlerStub(),
                options);

            auto handler = factory->CreateHandler();

            TStringStream in;
            TStringStream out;

            auto exportInfo = NegotiateClient(*handler, in, out);
            UNIT_ASSERT_VALUES_EQUAL(blockSize, exportInfo.MinBlockSize);
            UNIT_ASSERT_VALUES_EQUAL(blockSize, exportInfo.OptBlockSize);
        }

        {
            options.UnalignedRequestsDisabled = false;
            options.SendMinBlockSize = true;

            auto factory = CreateServerHandlerFactory(
                CreateDefaultDeviceHandlerFactory(),
                bootstrap->GetLogging(),
                bootstrap->GetStorage(),
                CreateServerStatsStub(),
                CreateErrorHandlerStub(),
                options);

            auto handler = factory->CreateHandler();

            TStringStream in;
            TStringStream out;

            auto exportInfo = NegotiateClient(*handler, in, out);
            UNIT_ASSERT_VALUES_EQUAL(blockSize, exportInfo.MinBlockSize);
            UNIT_ASSERT_VALUES_EQUAL(blockSize, exportInfo.OptBlockSize);
        }

        bootstrap->Stop();
    }

    Y_UNIT_TEST(ShouldPassCorrectMetrics)
    {
        auto storage = std::make_shared<TTestStorage>();
        SetupStorage(*storage);

        auto bootstrap = CreateBootstrap(storage);
        bootstrap->Start();

        TStorageOptions options;
        options.DiskId = DefaultDiskId;
        options.BlockSize = DefaultBlockSize;
        options.BlocksCount = DefaultBlocksCount;

        auto serverStats = std::make_shared<TTestServerStats>();

        bool expectedUnaligned = false;
        ui64 expectedStartIndex = 0;
        ui64 expectedBlockCount = 0;

        ui32 requestCounter = 0;
        ui32 expectedRequestCounter = 0;

        serverStats->PrepareMetricRequestHandler = [&] (
            TMetricRequest& metricRequest,
            TString clientId,
            TString diskId,
            ui64 startIndex,
            ui32 requestBytes,
            bool unaligned)
        {
            Y_UNUSED(clientId);

            UNIT_ASSERT(diskId == DefaultDiskId);
            metricRequest.DiskId = std::move(diskId);

            UNIT_ASSERT_VALUES_EQUAL(expectedUnaligned, unaligned);

            switch (metricRequest.RequestType)
            {
                case EBlockStoreRequest::ReadBlocks:
                case EBlockStoreRequest::WriteBlocks:
                case EBlockStoreRequest::ZeroBlocks:
                    UNIT_ASSERT_VALUES_EQUAL(expectedStartIndex, startIndex);
                    UNIT_ASSERT_VALUES_EQUAL(expectedBlockCount * DefaultBlockSize, requestBytes);
                    break;
                case EBlockStoreRequest::MountVolume:
                case EBlockStoreRequest::UnmountVolume:
                    break;
                default:
                    UNIT_FAIL("Unexpected request");
                    break;
            }

            ++requestCounter;
        };

        ui32 startedRequests = 0;
        serverStats->RequestStartedHandler = [&](
            TLog&,
            TMetricRequest& request,
            TCallContext&,
            const TString&)
        {
            const ui64 bytes = !expectedUnaligned ? DefaultBlockSize
                : request.RequestType == EBlockStoreRequest::ReadBlocks
                    ? 11 * 512
                : request.RequestType == EBlockStoreRequest::WriteBlocks
                    ? 13 * 512
                : 8 * 512;
            UNIT_ASSERT_VALUES_EQUAL(bytes, request.OriginalRequestBytes);
            ++startedRequests;
        };

        auto factory = CreateServerHandlerFactory(
            CreateDefaultDeviceHandlerFactory(),
            bootstrap->GetLogging(),
            bootstrap->GetStorage(),
            serverStats,
            CreateErrorHandlerStub(),
            options);

        auto handler = factory->CreateHandler();

        TStringStream in;
        TStringStream out;

        NegotiateClient(*handler, in, out);

        expectedUnaligned = false;
        expectedStartIndex = 0;
        expectedBlockCount = 1;
        expectedRequestCounter += 3;

        ProcessRequests(*handler, in, out);
        UNIT_ASSERT_VALUES_EQUAL(expectedRequestCounter, requestCounter);

        expectedUnaligned = true;
        expectedStartIndex = 1;
        expectedBlockCount = 2;
        expectedRequestCounter += 3;
        ProcessUnalignedRequests(*handler, in, out);
        UNIT_ASSERT_VALUES_EQUAL(expectedRequestCounter, startedRequests);

        bootstrap->Stop();
    }

    // TODO: simple/structured
}

}   // namespace NCloud::NBlockStore::NBD
