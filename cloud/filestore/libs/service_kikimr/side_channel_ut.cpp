#include "side_channel.h"

#include <cloud/filestore/libs/diagnostics/profile_log.h>
#include <cloud/filestore/libs/service/filestore.h>
#include <cloud/filestore/libs/service/request.h>
#include <cloud/filestore/libs/storage/model/utils.h>

#include <cloud/fastshard/libs/filesystem/client/async_client.h>

#include <cloud/storage/core/libs/common/timer_test.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NFileStore {

using namespace NThreading;
using namespace NCloud::NFastShard;
using namespace NCloud::NProto::NFastShard::NFileSystem;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr TStringBuf FileSystemId = "fs";

////////////////////////////////////////////////////////////////////////////////

struct TTestAsyncEndpoint: public IFileSystemAsyncEndpoint
{
    TPromise<TResponse> Response;
    TRequest Req;
    bool RequestReceived = false;
    TAdaptiveLock Lock;

    TFuture<TResponse> Send(TRequest req) override
    {
        auto g = Guard(Lock);
        UNIT_ASSERT(!RequestReceived);
        Req = std::move(req);
        RequestReceived = true;
        Response = NewPromise<TResponse>();
        return Response;
    }

    bool Reply(TResponse r)
    {
        auto g = Guard(Lock);
        if (!RequestReceived) {
            return false;
        }
        RequestReceived = false;
        UNIT_ASSERT(Response.Initialized());
        Response.SetValue(std::move(r));
        return true;
    }
};

struct TTestProfileLog: public IProfileLog
{
    TAdaptiveLock Lock;
    TVector<TRecord> Records;

    void Start() override
    {}

    void Stop() override
    {}

    void Write(TRecord record) override
    {
        auto g = Guard(Lock);
        Records.push_back(std::move(record));
    }

    void RegisterCounters(NMonitoring::TDynamicCounters& root) override
    {
        Y_UNUSED(root);
    }
};

struct TConnInfo
{
    TString Host;
    ui16 Port = 0;
};

struct TTestAsyncClient: public IFileSystemAsyncClient
{
    TDeque<TPromise<IFileSystemAsyncEndpointPtr>> Endpoints;
    TDeque<TConnInfo> ConnInfos;
    TAdaptiveLock Lock;

    TFuture<IFileSystemAsyncEndpointPtr> Connect(
        const TString& host,
        ui16 port) override
    {
        auto g = Guard(Lock);
        Endpoints.push_back(NewPromise<IFileSystemAsyncEndpointPtr>());
        ConnInfos.push_back({host, port});
        return Endpoints.back();
    }

    std::shared_ptr<TTestAsyncEndpoint> CompleteConnection(TConnInfo* connInfo)
    {
        auto g = Guard(Lock);
        if (Endpoints.empty()) {
            return nullptr;
        }

        UNIT_ASSERT(Endpoints.front().Initialized());
        auto e = std::make_shared<TTestAsyncEndpoint>();
        Endpoints.front().SetValue(e);
        Endpoints.pop_front();
        *connInfo = std::move(ConnInfos.front());
        ConnInfos.pop_front();

        return e;
    }

    void FailConnection(TConnInfo* connInfo)
    {
        auto g = Guard(Lock);
        if (Endpoints.empty()) {
            return;
        }

        UNIT_ASSERT(Endpoints.front().Initialized());
        Endpoints.front().SetValue(nullptr);
        Endpoints.pop_front();
        *connInfo = std::move(ConnInfos.front());
        ConnInfos.pop_front();
    }
};

////////////////////////////////////////////////////////////////////////////////

auto CC()
{
    return MakeIntrusive<TCallContext>();
}

auto ReadReq(ui64 handle, ui64 offset, ui64 len)
{
    auto r = std::make_shared<NProto::TReadDataRequest>();
    r->SetFileSystemId(TString(FileSystemId));
    r->SetHandle(handle);
    r->SetOffset(offset);
    r->SetLength(len);
    return r;
}

auto WriteReq(ui64 handle, ui64 offset, TString data)
{
    auto r = std::make_shared<NProto::TWriteDataRequest>();
    r->SetFileSystemId(TString(FileSystemId));
    r->SetHandle(handle);
    r->SetOffset(offset);
    r->SetBuffer(std::move(data));
    return r;
}

auto WriteResp(NProto::TError e)
{
    TResponse r;
    auto* wd = r.MutableWriteData();
    *wd->MutableError() = std::move(e);
    return r;
}

auto ReadResp(NProto::TError e, TString data)
{
    TResponse r;
    auto* rd = r.MutableReadData();
    *rd->MutableError() = std::move(e);
    rd->SetBuffer(std::move(data));
    return r;
}

auto BackendInfo()
{
    NProto::TBackendInfo backendInfo;
    backendInfo.SetFastShardHost("h1");
    backendInfo.SetFastShardPort(111);
    backendInfo.SetActualFileSystemId(TString(FileSystemId));
    return backendInfo;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TSideChannelTest)
{
    Y_UNIT_TEST(ShouldReadWriteAfterUpdate)
    {
        auto logging = CreateLoggingService("console", { TLOG_DEBUG });
        auto client = std::make_shared<TTestAsyncClient>();
        auto profileLog = std::make_shared<TTestProfileLog>();
        auto timer = std::make_shared<TTestTimer>();
        auto sideChannel =
            CreateTCPSideChannel(*logging, profileLog, timer, client);

        auto writeResponse = NewPromise<NProto::TWriteDataResponse>();
        bool success = sideChannel->ExecuteRequest(
            CC(),
            WriteReq(1, 0, TString(1_KB, 'a')),
            writeResponse);
        UNIT_ASSERT(!success);

        auto readResponse = NewPromise<NProto::TReadDataResponse>();
        success = sideChannel->ExecuteRequest(
            CC(),
            ReadReq(1, 0, 1_KB),
            readResponse);
        UNIT_ASSERT(!success);

        sideChannel->Update(BackendInfo());

        TConnInfo connInfo;
        auto e = client->CompleteConnection(&connInfo);
        UNIT_ASSERT(e);
        UNIT_ASSERT_VALUES_EQUAL("h1", connInfo.Host);
        UNIT_ASSERT_VALUES_EQUAL(111, connInfo.Port);

        UNIT_ASSERT(!client->CompleteConnection(&connInfo));

        success = sideChannel->ExecuteRequest(
            CC(),
            WriteReq(1, 0, TString(1_KB, 'a')),
            writeResponse);
        UNIT_ASSERT(success);
        UNIT_ASSERT(e->RequestReceived);
        UNIT_ASSERT_VALUES_EQUAL(
            TString(1_KB, 'a'),
            e->Req.GetWriteData().GetBuffer());
        UNIT_ASSERT(!writeResponse.HasValue());

        UNIT_ASSERT(e->Reply(WriteResp(MakeError(S_ALREADY))));
        UNIT_ASSERT(writeResponse.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(
            S_ALREADY,
            writeResponse.GetValue().GetError().GetCode());

        success = sideChannel->ExecuteRequest(
            CC(),
            ReadReq(1, 0, 1_KB),
            readResponse);
        UNIT_ASSERT(success);

        UNIT_ASSERT(e->RequestReceived);
        UNIT_ASSERT_VALUES_EQUAL(1_KB, e->Req.GetReadData().GetLength());
        UNIT_ASSERT(!readResponse.HasValue());

        UNIT_ASSERT(e->Reply(ReadResp(MakeError(S_OK), TString(1_KB, 'a'))));
        UNIT_ASSERT(readResponse.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            readResponse.GetValue().GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            TString(1_KB, 'a'),
            readResponse.GetValue().GetBuffer());
    }

    Y_UNIT_TEST(ShouldWriteProfileLogRecords)
    {
        auto logging = CreateLoggingService("console", { TLOG_DEBUG });
        auto client = std::make_shared<TTestAsyncClient>();
        auto profileLog = std::make_shared<TTestProfileLog>();
        auto timer = std::make_shared<TTestTimer>();
        auto sideChannel =
            CreateTCPSideChannel(*logging, profileLog, timer, client);

        //
        // A request which the side channel refuses to dispatch is served and
        // profile-logged by the main channel - no record should appear here.
        //

        auto writeResponse = NewPromise<NProto::TWriteDataResponse>();
        bool success = sideChannel->ExecuteRequest(
            CC(),
            WriteReq(1, 100, TString(1_KB, 'a')),
            writeResponse);
        UNIT_ASSERT(!success);
        UNIT_ASSERT_VALUES_EQUAL(0, profileLog->Records.size());

        sideChannel->Update(BackendInfo());

        TConnInfo connInfo;
        auto e = client->CompleteConnection(&connInfo);
        UNIT_ASSERT(e);

        success = sideChannel->ExecuteRequest(
            CC(),
            WriteReq(1, 100, TString(1_KB, 'a')),
            writeResponse);
        UNIT_ASSERT(success);
        UNIT_ASSERT_VALUES_EQUAL(0, profileLog->Records.size());

        timer->AdvanceTime(TDuration::Seconds(1));
        UNIT_ASSERT(e->Reply(WriteResp(MakeError(S_ALREADY))));

        UNIT_ASSERT_VALUES_EQUAL(1, profileLog->Records.size());
        {
            const auto& record = profileLog->Records[0];
            UNIT_ASSERT_VALUES_EQUAL(FileSystemId, record.FileSystemId);
            UNIT_ASSERT_VALUES_EQUAL(
                static_cast<ui32>(EFileStoreRequest::WriteData),
                record.Request.GetRequestType());
            UNIT_ASSERT_VALUES_EQUAL(0, record.Request.GetTimestampMcs());
            UNIT_ASSERT_VALUES_EQUAL(
                1'000'000,
                record.Request.GetDurationMcs());
            UNIT_ASSERT_VALUES_EQUAL(
                S_ALREADY,
                record.Request.GetErrorCode());
            UNIT_ASSERT_VALUES_EQUAL(1, record.Request.RangesSize());
            const auto& range = record.Request.GetRanges(0);
            UNIT_ASSERT_VALUES_EQUAL(1, range.GetHandle());
            UNIT_ASSERT_VALUES_EQUAL(100, range.GetOffset());
            UNIT_ASSERT_VALUES_EQUAL(1_KB, range.GetBytes());
        }

        auto readResponse = NewPromise<NProto::TReadDataResponse>();
        success = sideChannel->ExecuteRequest(
            CC(),
            ReadReq(1, 200, 1_KB),
            readResponse);
        UNIT_ASSERT(success);

        timer->AdvanceTime(TDuration::Seconds(3));
        UNIT_ASSERT(e->Reply(ReadResp(MakeError(S_OK), TString(1_KB, 'b'))));

        UNIT_ASSERT_VALUES_EQUAL(2, profileLog->Records.size());
        {
            const auto& record = profileLog->Records[1];
            UNIT_ASSERT_VALUES_EQUAL(FileSystemId, record.FileSystemId);
            UNIT_ASSERT_VALUES_EQUAL(
                static_cast<ui32>(EFileStoreRequest::ReadData),
                record.Request.GetRequestType());
            UNIT_ASSERT_VALUES_EQUAL(
                1'000'000,
                record.Request.GetTimestampMcs());
            UNIT_ASSERT_VALUES_EQUAL(
                3'000'000,
                record.Request.GetDurationMcs());
            UNIT_ASSERT_VALUES_EQUAL(S_OK, record.Request.GetErrorCode());
            UNIT_ASSERT_VALUES_EQUAL(1, record.Request.RangesSize());
            const auto& range = record.Request.GetRanges(0);
            UNIT_ASSERT_VALUES_EQUAL(1, range.GetHandle());
            UNIT_ASSERT_VALUES_EQUAL(200, range.GetOffset());
            UNIT_ASSERT_VALUES_EQUAL(1_KB, range.GetBytes());
            UNIT_ASSERT_VALUES_EQUAL(1_KB, range.GetActualBytes());
        }
    }

    Y_UNIT_TEST(ShouldDropBrokenEndpoints)
    {
        auto logging = CreateLoggingService("console", { TLOG_DEBUG });
        auto client = std::make_shared<TTestAsyncClient>();
        auto profileLog = std::make_shared<TTestProfileLog>();
        auto timer = std::make_shared<TTestTimer>();
        auto sideChannel =
            CreateTCPSideChannel(*logging, profileLog, timer, client);

        sideChannel->Update(BackendInfo());

        TConnInfo connInfo;
        auto e = client->CompleteConnection(&connInfo);
        UNIT_ASSERT(e);

        //
        // A top-level E_UNAVAILABLE response means the connection is broken -
        // the error should be propagated and the endpoint should not go back
        // to the pool.
        //

        auto writeResponse = NewPromise<NProto::TWriteDataResponse>();
        bool success = sideChannel->ExecuteRequest(
            CC(),
            WriteReq(1, 0, TString(1_KB, 'a')),
            writeResponse);
        UNIT_ASSERT(success);

        TResponse brokenResp;
        *brokenResp.MutableError() =
            MakeError(E_UNAVAILABLE, "recv length failed: 104");
        UNIT_ASSERT(e->Reply(std::move(brokenResp)));

        UNIT_ASSERT(writeResponse.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(
            E_UNAVAILABLE,
            writeResponse.GetValue().GetError().GetCode());

        //
        // The next request should not reuse the broken endpoint - it should
        // trigger a new connection attempt instead.
        //

        auto readResponse = NewPromise<NProto::TReadDataResponse>();
        success = sideChannel->ExecuteRequest(
            CC(),
            ReadReq(1, 0, 1_KB),
            readResponse);
        UNIT_ASSERT(success);
        UNIT_ASSERT(!e->RequestReceived);

        auto e2 = client->CompleteConnection(&connInfo);
        UNIT_ASSERT(e2);
        UNIT_ASSERT(e2->RequestReceived);

        UNIT_ASSERT(e2->Reply(ReadResp(MakeError(S_OK), TString(1_KB, 'b'))));
        UNIT_ASSERT(readResponse.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            readResponse.GetValue().GetError().GetCode());
    }

    Y_UNIT_TEST(ShouldNotStripIovecsWhenRefusingToDispatch)
    {
        auto logging = CreateLoggingService("console", { TLOG_DEBUG });
        auto client = std::make_shared<TTestAsyncClient>();
        auto profileLog = std::make_shared<TTestProfileLog>();
        auto timer = std::make_shared<TTestTimer>();
        auto sideChannel =
            CreateTCPSideChannel(*logging, profileLog, timer, client);

        char buffer[16] = {};
        auto request = ReadReq(1, 0, sizeof(buffer));
        auto* iovec = request->AddIovecs();
        iovec->SetBase(reinterpret_cast<ui64>(buffer));
        iovec->SetLength(sizeof(buffer));

        //
        // No backend info yet - the side channel refuses to dispatch and
        // the caller forwards the request to the main channel. The refusal
        // must leave the request intact - in particular the iovecs.
        //

        auto readResponse = NewPromise<NProto::TReadDataResponse>();
        const bool success = sideChannel->ExecuteRequest(
            CC(),
            request,
            readResponse);
        UNIT_ASSERT(!success);

        UNIT_ASSERT_VALUES_EQUAL(1, request->IovecsSize());
        UNIT_ASSERT_VALUES_EQUAL(
            reinterpret_cast<ui64>(buffer),
            request->GetIovecs(0).GetBase());
        UNIT_ASSERT_VALUES_EQUAL(
            sizeof(buffer),
            request->GetIovecs(0).GetLength());
    }

    Y_UNIT_TEST(ShouldProcessRequestsBeforeConnectionCompletes)
    {
        auto logging = CreateLoggingService("console", { TLOG_DEBUG });
        auto client = std::make_shared<TTestAsyncClient>();
        auto profileLog = std::make_shared<TTestProfileLog>();
        auto timer = std::make_shared<TTestTimer>();
        auto sideChannel =
            CreateTCPSideChannel(*logging, profileLog, timer, client);

        sideChannel->Update(BackendInfo());

        auto writeResponse = NewPromise<NProto::TWriteDataResponse>();
        bool success = sideChannel->ExecuteRequest(
            CC(),
            WriteReq(1, 0, TString(1_KB, 'a')),
            writeResponse);
        UNIT_ASSERT(success);

        TConnInfo connInfo;
        auto e = client->CompleteConnection(&connInfo);
        UNIT_ASSERT(e);
        UNIT_ASSERT_VALUES_EQUAL("h1", connInfo.Host);
        UNIT_ASSERT_VALUES_EQUAL(111, connInfo.Port);

        e = client->CompleteConnection(&connInfo);
        UNIT_ASSERT_VALUES_EQUAL("h1", connInfo.Host);
        UNIT_ASSERT_VALUES_EQUAL(111, connInfo.Port);

        UNIT_ASSERT(!client->CompleteConnection(&connInfo));

        UNIT_ASSERT(e->RequestReceived);
        UNIT_ASSERT_VALUES_EQUAL(
            TString(1_KB, 'a'),
            e->Req.GetWriteData().GetBuffer());
        UNIT_ASSERT(!writeResponse.HasValue());

        UNIT_ASSERT(e->Reply(WriteResp(MakeError(S_ALREADY))));
        UNIT_ASSERT(writeResponse.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(
            S_ALREADY,
            writeResponse.GetValue().GetError().GetCode());
    }

    Y_UNIT_TEST(ShouldProcessConcurrentRequests)
    {
        auto logging = CreateLoggingService("console", { TLOG_DEBUG });
        auto client = std::make_shared<TTestAsyncClient>();
        auto profileLog = std::make_shared<TTestProfileLog>();
        auto timer = std::make_shared<TTestTimer>();
        auto sideChannel =
            CreateTCPSideChannel(*logging, profileLog, timer, client);

        sideChannel->Update(BackendInfo());

        TConnInfo connInfo;
        auto e = client->CompleteConnection(&connInfo);
        UNIT_ASSERT(e);
        UNIT_ASSERT_VALUES_EQUAL("h1", connInfo.Host);
        UNIT_ASSERT_VALUES_EQUAL(111, connInfo.Port);
        TVector<std::shared_ptr<TTestAsyncEndpoint>> es;
        es.push_back(std::move(e));

        UNIT_ASSERT(!client->CompleteConnection(&connInfo));

        TVector<TPromise<NProto::TWriteDataResponse>> writeResponses;
        const ui32 writeCount = 10;
        for (ui32 i = 0; i < writeCount; ++i) {
            writeResponses.emplace_back(
                NewPromise<NProto::TWriteDataResponse>());
        }

        for (ui32 i = 0; i < writeCount; ++i) {
            bool success = sideChannel->ExecuteRequest(
                CC(),
                WriteReq(1, i * 1_KB, TString(1_KB, 'a' + i)),
                writeResponses[i]);
            UNIT_ASSERT(success);
            UNIT_ASSERT(!writeResponses[i].HasValue());
        }

        for (ui32 i = 0; i < writeCount - 1; ++i) {
            e = client->CompleteConnection(&connInfo);
            UNIT_ASSERT(e);
            UNIT_ASSERT_VALUES_EQUAL("h1", connInfo.Host);
            UNIT_ASSERT_VALUES_EQUAL(111, connInfo.Port);
            es.push_back(std::move(e));
        }

        UNIT_ASSERT(!client->CompleteConnection(&connInfo));

        for (ui32 i = 0; i < writeCount; ++i) {
            UNIT_ASSERT(!writeResponses[i].HasValue());
        }

        for (ui32 i = 0; i < writeCount; ++i) {
            UNIT_ASSERT(es[i]->Reply(WriteResp(MakeError(S_ALREADY))));
            UNIT_ASSERT(writeResponses[i].HasValue());
            UNIT_ASSERT_VALUES_EQUAL(
                S_ALREADY,
                writeResponses[i].GetValue().GetError().GetCode());
        }
    }

    Y_UNIT_TEST(ShouldHandleConnectionFailure)
    {
        auto logging = CreateLoggingService("console", { TLOG_DEBUG });
        auto client = std::make_shared<TTestAsyncClient>();
        auto profileLog = std::make_shared<TTestProfileLog>();
        auto timer = std::make_shared<TTestTimer>();
        auto sideChannel =
            CreateTCPSideChannel(*logging, profileLog, timer, client);

        sideChannel->Update(BackendInfo());

        TConnInfo connInfo;
        client->FailConnection(&connInfo);
        UNIT_ASSERT_VALUES_EQUAL("h1", connInfo.Host);
        UNIT_ASSERT_VALUES_EQUAL(111, connInfo.Port);

        UNIT_ASSERT(!client->CompleteConnection(&connInfo));

        auto writeResponse = NewPromise<NProto::TWriteDataResponse>();
        bool success = sideChannel->ExecuteRequest(
            CC(),
            WriteReq(1, 1_KB, TString(1_KB, 'a')),
            writeResponse);
        UNIT_ASSERT(success);

        client->FailConnection(&connInfo);
        UNIT_ASSERT_VALUES_EQUAL("h1", connInfo.Host);
        UNIT_ASSERT_VALUES_EQUAL(111, connInfo.Port);

        UNIT_ASSERT(!client->CompleteConnection(&connInfo));

        UNIT_ASSERT(writeResponse.HasValue());
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_UNAVAILABLE,
            writeResponse.GetValue().GetError().GetCode(),
            writeResponse.GetValue().GetError().GetMessage());

        writeResponse = NewPromise<NProto::TWriteDataResponse>();
        success = sideChannel->ExecuteRequest(
            CC(),
            WriteReq(1, 1_KB, TString(1_KB, 'a')),
            writeResponse);
        UNIT_ASSERT(!success);

        writeResponse = NewPromise<NProto::TWriteDataResponse>();
        sideChannel->Update(BackendInfo());

        auto e = client->CompleteConnection(&connInfo);
        UNIT_ASSERT(e);
        UNIT_ASSERT_VALUES_EQUAL("h1", connInfo.Host);
        UNIT_ASSERT_VALUES_EQUAL(111, connInfo.Port);

        UNIT_ASSERT(!client->CompleteConnection(&connInfo));

        success = sideChannel->ExecuteRequest(
            CC(),
            WriteReq(1, 0, TString(1_KB, 'a')),
            writeResponse);
        UNIT_ASSERT(success);
        UNIT_ASSERT(e->RequestReceived);
        UNIT_ASSERT_VALUES_EQUAL(
            TString(1_KB, 'a'),
            e->Req.GetWriteData().GetBuffer());
        UNIT_ASSERT(!writeResponse.HasValue());

        UNIT_ASSERT(e->Reply(WriteResp(MakeError(S_ALREADY))));

        UNIT_ASSERT(writeResponse.HasValue());
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_ALREADY,
            writeResponse.GetValue().GetError().GetCode(),
            writeResponse.GetValue().GetError().GetMessage());
    }

    Y_UNIT_TEST(ShouldSendRequestsToCorrectEndpoint)
    {
        auto logging = CreateLoggingService("console", { TLOG_RESOURCES });
        auto client = std::make_shared<TTestAsyncClient>();
        auto profileLog = std::make_shared<TTestProfileLog>();
        auto timer = std::make_shared<TTestTimer>();
        auto sideChannel =
            CreateTCPSideChannel(*logging, profileLog, timer, client);

        sideChannel->Update(BackendInfo());

        TConnInfo connInfo;
        auto e = client->CompleteConnection(&connInfo);
        UNIT_ASSERT(e);
        UNIT_ASSERT_VALUES_EQUAL("h1", connInfo.Host);
        UNIT_ASSERT_VALUES_EQUAL(111, connInfo.Port);
        TVector<std::shared_ptr<TTestAsyncEndpoint>> es;
        es.push_back(std::move(e));

        UNIT_ASSERT(!client->CompleteConnection(&connInfo));

        constexpr ui32 Sid1 = 10;
        constexpr ui32 Sid2 = 15;

        auto w1 = NewPromise<NProto::TWriteDataResponse>();
        bool success = sideChannel->ExecuteRequest(
            CC(),
            WriteReq(NStorage::ShardedId(1, Sid1), 1_KB, TString(1_KB, 'a')),
            w1);
        UNIT_ASSERT(!success);

        auto backendInfo1 = BackendInfo();
        backendInfo1.SetFastShardHost("h2");
        backendInfo1.SetActualFileSystemId(
            TStringBuilder() << FileSystemId << "_s10");
        sideChannel->Update(backendInfo1);

        success = sideChannel->ExecuteRequest(
            CC(),
            WriteReq(NStorage::ShardedId(1, Sid1), 1_KB, TString(1_KB, 'a')),
            w1);
        UNIT_ASSERT(success);
        UNIT_ASSERT(!w1.HasValue());

        auto e11 = client->CompleteConnection(&connInfo);
        UNIT_ASSERT(e11);
        UNIT_ASSERT_VALUES_EQUAL("h2", connInfo.Host);
        auto e12 = client->CompleteConnection(&connInfo);
        UNIT_ASSERT(e12);
        UNIT_ASSERT_VALUES_EQUAL("h2", connInfo.Host);
        UNIT_ASSERT(e12->Reply(WriteResp(MakeError(S_ALREADY))));
        UNIT_ASSERT(w1.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(S_ALREADY, w1.GetValue().GetError().GetCode());

        w1 = NewPromise<NProto::TWriteDataResponse>();
        success = sideChannel->ExecuteRequest(
            CC(),
            WriteReq(NStorage::ShardedId(1, Sid1), 1_KB, TString(1_KB, 'a')),
            w1);
        UNIT_ASSERT(success);
        UNIT_ASSERT(!w1.HasValue());

        UNIT_ASSERT(!client->CompleteConnection(&connInfo));
        UNIT_ASSERT(e11->Reply(WriteResp(MakeError(S_FALSE))));
        UNIT_ASSERT(w1.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(S_FALSE, w1.GetValue().GetError().GetCode());

        auto w2 = NewPromise<NProto::TWriteDataResponse>();
        success = sideChannel->ExecuteRequest(
            CC(),
            WriteReq(NStorage::ShardedId(1, Sid2), 1_KB, TString(1_KB, 'a')),
            w2);
        UNIT_ASSERT(!success);

        auto backendInfo2 = BackendInfo();
        backendInfo2.SetFastShardHost("h3");
        backendInfo2.SetActualFileSystemId(
            TStringBuilder() << FileSystemId << "_s15");
        sideChannel->Update(backendInfo2);

        success = sideChannel->ExecuteRequest(
            CC(),
            WriteReq(NStorage::ShardedId(1, Sid2), 1_KB, TString(1_KB, 'a')),
            w2);
        UNIT_ASSERT(success);
        UNIT_ASSERT(!w2.HasValue());

        auto e21 = client->CompleteConnection(&connInfo);
        UNIT_ASSERT(e21);
        UNIT_ASSERT_VALUES_EQUAL("h3", connInfo.Host);
        auto e22 = client->CompleteConnection(&connInfo);
        UNIT_ASSERT(e22);
        UNIT_ASSERT_VALUES_EQUAL("h3", connInfo.Host);
        UNIT_ASSERT(e22->Reply(WriteResp(MakeError(E_IO))));
        UNIT_ASSERT(w2.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(E_IO, w2.GetValue().GetError().GetCode());
    }

    Y_UNIT_TEST(ShouldRouteHandlelessRequestsByNodeId)
    {
        auto logging = CreateLoggingService("console", { TLOG_RESOURCES });
        auto client = std::make_shared<TTestAsyncClient>();
        auto profileLog = std::make_shared<TTestProfileLog>();
        auto timer = std::make_shared<TTestTimer>();
        auto sideChannel =
            CreateTCPSideChannel(*logging, profileLog, timer, client);

        //
        // Both the main filesystem and shard 10 have an endpoint.
        //

        sideChannel->Update(BackendInfo());

        TConnInfo connInfo;
        auto mainEndpoint = client->CompleteConnection(&connInfo);
        UNIT_ASSERT(mainEndpoint);
        UNIT_ASSERT_VALUES_EQUAL("h1", connInfo.Host);

        constexpr ui32 ShardNo = 10;
        auto shardBackendInfo = BackendInfo();
        shardBackendInfo.SetFastShardHost("h2");
        shardBackendInfo.SetActualFileSystemId(
            TStringBuilder() << FileSystemId << "_s" << ShardNo);
        sideChannel->Update(shardBackendInfo);

        auto shardEndpoint = client->CompleteConnection(&connInfo);
        UNIT_ASSERT(shardEndpoint);
        UNIT_ASSERT_VALUES_EQUAL("h2", connInfo.Host);

        //
        // A handleless request carries no handle to infer the shard from -
        // it must be routed by its NodeId, like the storage service does.
        //

        const ui64 nodeId = NStorage::ShardedId(1, ShardNo);

        auto writeRequest = WriteReq(InvalidHandle, 0, TString(1_KB, 'a'));
        writeRequest->SetNodeId(nodeId);
        auto writeResponse = NewPromise<NProto::TWriteDataResponse>();
        UNIT_ASSERT(sideChannel->ExecuteRequest(
            CC(),
            writeRequest,
            writeResponse));

        UNIT_ASSERT(!mainEndpoint->RequestReceived);
        UNIT_ASSERT(shardEndpoint->RequestReceived);
        UNIT_ASSERT_VALUES_EQUAL(
            nodeId,
            shardEndpoint->Req.GetWriteData().GetNodeId());
        UNIT_ASSERT(shardEndpoint->Reply(WriteResp(MakeError(S_OK))));
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            writeResponse.GetValue().GetError().GetCode());

        auto readRequest = ReadReq(InvalidHandle, 0, 1_KB);
        readRequest->SetNodeId(nodeId);
        auto readResponse = NewPromise<NProto::TReadDataResponse>();
        UNIT_ASSERT(sideChannel->ExecuteRequest(
            CC(),
            readRequest,
            readResponse));

        UNIT_ASSERT(!mainEndpoint->RequestReceived);
        UNIT_ASSERT(shardEndpoint->RequestReceived);
        UNIT_ASSERT_VALUES_EQUAL(
            nodeId,
            shardEndpoint->Req.GetReadData().GetNodeId());
        UNIT_ASSERT(shardEndpoint->Reply(
            ReadResp(MakeError(S_OK), TString(1_KB, 'a'))));
        UNIT_ASSERT_VALUES_EQUAL(
            TString(1_KB, 'a'),
            readResponse.GetValue().GetBuffer());
    }

    Y_UNIT_TEST(ShouldHandleZeroCopyReadWrite)
    {
        auto logging = CreateLoggingService("console", { TLOG_DEBUG });
        auto client = std::make_shared<TTestAsyncClient>();
        auto profileLog = std::make_shared<TTestProfileLog>();
        auto timer = std::make_shared<TTestTimer>();
        auto sideChannel =
            CreateTCPSideChannel(*logging, profileLog, timer, client);

        sideChannel->Update(BackendInfo());

        TConnInfo connInfo;
        auto e = client->CompleteConnection(&connInfo);
        UNIT_ASSERT(e);
        UNIT_ASSERT_VALUES_EQUAL("h1", connInfo.Host);
        UNIT_ASSERT_VALUES_EQUAL(111, connInfo.Port);

        UNIT_ASSERT(!client->CompleteConnection(&connInfo));

        // Zero-copy write: pass two iovec-described chunks of data.
        TString writeBuf1(512, 'a');
        TString writeBuf2(512, 'b');
        auto writeReq = std::make_shared<NProto::TWriteDataRequest>();
        writeReq->SetFileSystemId(TString(FileSystemId));
        writeReq->SetHandle(1);
        writeReq->SetOffset(0);
        {
            auto* iov = writeReq->AddIovecs();
            iov->SetBase(reinterpret_cast<ui64>(writeBuf1.data()));
            iov->SetLength(writeBuf1.size());
        }
        {
            auto* iov = writeReq->AddIovecs();
            iov->SetBase(reinterpret_cast<ui64>(writeBuf2.data()));
            iov->SetLength(writeBuf2.size());
        }

        auto writeResponse = NewPromise<NProto::TWriteDataResponse>();
        bool success = sideChannel->ExecuteRequest(
            CC(),
            writeReq,
            writeResponse);
        UNIT_ASSERT(success);
        UNIT_ASSERT(e->RequestReceived);
        // Iovec base addresses are local pointers, so they must be
        // materialized into Buffer before being sent over the wire.
        UNIT_ASSERT_VALUES_EQUAL(0, e->Req.GetWriteData().IovecsSize());
        UNIT_ASSERT_VALUES_EQUAL(
            TString(512, 'a') + TString(512, 'b'),
            e->Req.GetWriteData().GetBuffer());
        UNIT_ASSERT(!writeResponse.HasValue());

        UNIT_ASSERT(e->Reply(WriteResp(MakeError(S_ALREADY))));
        UNIT_ASSERT(writeResponse.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(
            S_ALREADY,
            writeResponse.GetValue().GetError().GetCode());

        // Zero-copy read: iovecs describe destination buffers in this
        // process. The side channel must strip them from the wire request
        // and copy the response Buffer back into them on completion.
        TString readBuf1(512, '\0');
        TString readBuf2(512, '\0');
        auto readReq = std::make_shared<NProto::TReadDataRequest>();
        readReq->SetFileSystemId(TString(FileSystemId));
        readReq->SetHandle(1);
        readReq->SetOffset(0);
        readReq->SetLength(1_KB);
        {
            auto* iov = readReq->AddIovecs();
            iov->SetBase(reinterpret_cast<ui64>(readBuf1.begin()));
            iov->SetLength(readBuf1.size());
        }
        {
            auto* iov = readReq->AddIovecs();
            iov->SetBase(reinterpret_cast<ui64>(readBuf2.begin()));
            iov->SetLength(readBuf2.size());
        }

        auto readResponse = NewPromise<NProto::TReadDataResponse>();
        success = sideChannel->ExecuteRequest(
            CC(),
            readReq,
            readResponse);
        UNIT_ASSERT(success);

        UNIT_ASSERT(e->RequestReceived);
        UNIT_ASSERT_VALUES_EQUAL(1_KB, e->Req.GetReadData().GetLength());
        UNIT_ASSERT_VALUES_EQUAL(0, e->Req.GetReadData().IovecsSize());
        UNIT_ASSERT(!readResponse.HasValue());

        UNIT_ASSERT(e->Reply(ReadResp(
            MakeError(S_OK),
            TString(512, 'c') + TString(512, 'd'))));
        UNIT_ASSERT(readResponse.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            readResponse.GetValue().GetError().GetCode());
        // Buffer should be consumed into the iovecs, leaving Length set.
        UNIT_ASSERT_VALUES_EQUAL("", readResponse.GetValue().GetBuffer());
        UNIT_ASSERT_VALUES_EQUAL(1_KB, readResponse.GetValue().GetLength());
        UNIT_ASSERT_VALUES_EQUAL(TString(512, 'c'), readBuf1);
        UNIT_ASSERT_VALUES_EQUAL(TString(512, 'd'), readBuf2);
    }
}

}   // namespace NCloud::NFileStore
