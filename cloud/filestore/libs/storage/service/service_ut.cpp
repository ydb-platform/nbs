#include "service.h"
#include "service_private.h"
#include "service_ut_helpers.h"

#include <cloud/filestore/libs/diagnostics/critical_events.h>
#include <cloud/filestore/libs/storage/api/ss_proxy.h>
#include <cloud/filestore/libs/storage/api/tablet.h>
#include <cloud/filestore/libs/storage/api/tablet_proxy.h>
#include <cloud/filestore/libs/storage/model/utils.h>
#include <cloud/filestore/libs/storage/tablet/subsessions.h>
#include <cloud/filestore/libs/storage/testlib/service_client.h>
#include <cloud/filestore/libs/storage/testlib/tablet_client.h>
#include <cloud/filestore/libs/storage/testlib/test_env.h>
#include <cloud/filestore/private/api/protos/actions.pb.h>
#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <cloud/storage/core/libs/api/hive_proxy.h>
#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>

#include <contrib/ydb/core/base/blobstorage.h>
#include <contrib/ydb/core/blobstorage/base/blobstorage_events.h>

#include <contrib/ydb/core/protos/schemeshard/operations.pb.h>
#include <contrib/ydb/core/base/hive.h>
#include <contrib/ydb/core/base/tablet_pipe.h>

#include <contrib/ydb/library/actors/core/events.h>
#include <contrib/ydb/library/actors/core/mon.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/monlib/service/mon_service_http_request.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;
using namespace NKikimr;
using namespace NMonitoring;

namespace {

////////////////////////////////////////////////////////////////////////////////

// GET request with no parameters.
struct TTestHttpRequest: IHttpRequest
{
    TCgiParameters Params;
    THttpHeaders Headers;

    const char* GetURI() const override { return ""; }
    const char* GetPath() const override { return ""; }
    const TCgiParameters& GetParams() const override { return Params; }
    const TCgiParameters& GetPostParams() const override { return Params; }
    TStringBuf GetPostContent() const override { return {}; }
    HTTP_METHOD GetMethod() const override { return HTTP_METHOD_GET; }
    const THttpHeaders& GetHeaders() const override { return Headers; }
    TString GetRemoteAddr() const override { return {}; }
};

////////////////////////////////////////////////////////////////////////////////

NProtoPrivate::TChangeStorageConfigResponse ExecuteChangeStorageConfig(
    NProto::TStorageConfig config,
    TServiceClient& service,
    bool mergeWithConfig = false)
{
    NProtoPrivate::TChangeStorageConfigRequest request;
    request.SetFileSystemId("test");

    *request.MutableStorageConfig() = std::move(config);
    request.SetMergeWithStorageConfigFromTabletDB(mergeWithConfig);

    TString buf;
    google::protobuf::util::MessageToJsonString(request, &buf);

    auto jsonResponse = service.ExecuteAction(
        "changestorageconfig", buf);
    NProtoPrivate::TChangeStorageConfigResponse response;
    UNIT_ASSERT(google::protobuf::util::JsonStringToMessage(
        jsonResponse->Record.GetOutput(), &response).ok());
    return response;
}

////////////////////////////////////////////////////////////////////////////////

NProtoPrivate::TSetHasXAttrsResponse ExecuteSetHasXAttrs(
    TServiceClient& service,
    bool value = true)
{
    NProtoPrivate::TSetHasXAttrsRequest request;
    request.SetFileSystemId("test");

    request.SetValue(value);

    TString buf;
    google::protobuf::util::MessageToJsonString(request, &buf);

    auto jsonResponse = service.ExecuteAction("sethasxattrs", buf);
    NProtoPrivate::TSetHasXAttrsResponse response;
    UNIT_ASSERT(
        google::protobuf::util::JsonStringToMessage(
            jsonResponse->Record.GetOutput(),
            &response)
            .ok());
    return response;
}

////////////////////////////////////////////////////////////////////////////////

TVector<TString> CreateIovecs(size_t totalSize, size_t iovecSize)
{
    TVector<TString> iovecs;
    size_t fullIovecsCount = totalSize / iovecSize;
    size_t lastIovecSize = totalSize % iovecSize;
    size_t totalIovecsCount = fullIovecsCount + (lastIovecSize != 0 ? 1 : 0);
    iovecs.reserve(totalIovecsCount);
    for (size_t i = 0; i < fullIovecsCount; ++i) {
        iovecs.emplace_back(iovecSize, '\0');
    }
    if (lastIovecSize != 0) {
        iovecs.emplace_back(lastIovecSize, '\0');
    }
    return iovecs;
}

////////////////////////////////////////////////////////////////////////////////

TString GetBufferFromIovecs(const TVector<TString>& iovecs, size_t length)
{
    size_t bufOffset = 0;
    TString buf;
    buf.resize(length);

    for (const auto& iovec: iovecs) {
        if (length == 0) {
            break;
        }

        size_t len = std::min(iovec.size(), length);
        memcpy(&buf[bufOffset], iovec.data(), len);
        length -= len;
        bufOffset += len;
    }

    return buf;
}

////////////////////////////////////////////////////////////////////////////////

TTabletStorageInfoPtr GetTabletStorageInfo(
    TTestActorRuntime& runtime,
    ui64 tabletId,
    ui32 nodeIdx)
{
    using TEvHiveProxy = NCloud::NStorage::TEvHiveProxy;

    auto sender = runtime.AllocateEdgeActor(nodeIdx);
    runtime.Send(new IEventHandle(
        NCloud::NStorage::MakeHiveProxyServiceId(),
        sender,
        new TEvHiveProxy::TEvGetStorageInfoRequest(tabletId)),
        nodeIdx);

    TAutoPtr<IEventHandle> handle;
    auto* event =
        runtime.GrabEdgeEvent<TEvHiveProxy::TEvGetStorageInfoResponse>(
            handle);
    UNIT_ASSERT(event);
    UNIT_ASSERT_VALUES_EQUAL(S_OK, event->GetError().GetCode());

    auto storageInfo = event->StorageInfo;
    UNIT_ASSERT(storageInfo);
    return storageInfo;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

#define PARAMETRIZED_TEST(name)                                              \
    void TestImpl##name(NProto::TStorageConfig storageConfig);               \
    Y_UNIT_TEST(name)                                                        \
    {                                                                        \
        NProto::TStorageConfig storageConfig;                                \
        storageConfig.SetPermanentReadWriteDataActorsEnabled(false);                \
        TestImpl##name(std::move(storageConfig));                            \
    }                                                                        \
    Y_UNIT_TEST(name##WithPreallocatedActors)                                \
    {                                                                        \
        NProto::TStorageConfig storageConfig;                                \
        storageConfig.SetPermanentReadWriteDataActorsEnabled(true);                 \
        TestImpl##name(std::move(storageConfig));                            \
    }                                                                        \
    void TestImpl##name(NProto::TStorageConfig storageConfig)

Y_UNIT_TEST_SUITE(TStorageServiceTest)
{
    Y_UNIT_TEST(ShouldCreateFileStore)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1'000);

        auto response = service.GetFileStoreInfo("test")->Record.GetFileStore();
        UNIT_ASSERT_VALUES_EQUAL("test", response.GetFileSystemId());
        UNIT_ASSERT_VALUES_EQUAL("test_cloud", response.GetCloudId());
        UNIT_ASSERT_VALUES_EQUAL("test_folder", response.GetFolderId());
        UNIT_ASSERT_VALUES_EQUAL(1'000, response.GetBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(DefaultBlockSize, response.GetBlockSize());
        UNIT_ASSERT_VALUES_EQUAL(1, response.GetConfigVersion());
        UNIT_ASSERT(response.GetMainTabletId() != 0);

        const auto& profile = response.GetPerformanceProfile();
        UNIT_ASSERT(!profile.GetThrottlingEnabled());
        UNIT_ASSERT_VALUES_EQUAL(100, profile.GetMaxReadIops());
        UNIT_ASSERT_VALUES_EQUAL(300, profile.GetMaxWriteIops());
        UNIT_ASSERT_VALUES_EQUAL(30_MB, profile.GetMaxReadBandwidth());
        UNIT_ASSERT_VALUES_EQUAL(30_MB, profile.GetMaxWriteBandwidth());
        UNIT_ASSERT_VALUES_EQUAL(128_MB, profile.GetMaxPostponedWeight());
        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::Seconds(20).MilliSeconds(),
            profile.GetMaxPostponedTime());
        UNIT_ASSERT_VALUES_EQUAL(1024, profile.GetMaxPostponedCount());
        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::Minutes(30).MilliSeconds(),
            profile.GetBoostTime());
        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::Hours(12).MilliSeconds(),
            profile.GetBoostRefillTime());
        UNIT_ASSERT_VALUES_EQUAL(400, profile.GetBoostPercentage());
        UNIT_ASSERT_VALUES_EQUAL(10, profile.GetBurstPercentage());
        UNIT_ASSERT_VALUES_EQUAL(20, profile.GetMaxWriteCostMultiplier());
        UNIT_ASSERT_VALUES_EQUAL(
            4_KB,
            profile.GetDefaultPostponedRequestWeight());

        service.DestroyFileStore("test");
        service.AssertGetFileStoreInfoFailed("test");
    }

    Y_UNIT_TEST(ShouldAlterFileStore)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1'000);
        service.AlterFileStore("test", "yyyy", "zzzz");

        auto response = service.GetFileStoreInfo("test")->Record.GetFileStore();
        UNIT_ASSERT_VALUES_EQUAL("test", response.GetFileSystemId());
        UNIT_ASSERT_VALUES_EQUAL("yyyy", response.GetCloudId());
        UNIT_ASSERT_VALUES_EQUAL("zzzz", response.GetFolderId());
        UNIT_ASSERT_VALUES_EQUAL(1'000, response.GetBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(DefaultBlockSize, response.GetBlockSize());
        UNIT_ASSERT_VALUES_EQUAL(2, response.GetConfigVersion());

        const auto& profile = response.GetPerformanceProfile();
        UNIT_ASSERT(!profile.GetThrottlingEnabled());
        UNIT_ASSERT_VALUES_EQUAL(100, profile.GetMaxReadIops());
        UNIT_ASSERT_VALUES_EQUAL(300, profile.GetMaxWriteIops());
        UNIT_ASSERT_VALUES_EQUAL(30_MB, profile.GetMaxReadBandwidth());
        UNIT_ASSERT_VALUES_EQUAL(30_MB, profile.GetMaxWriteBandwidth());
        UNIT_ASSERT_VALUES_EQUAL(128_MB, profile.GetMaxPostponedWeight());
        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::Seconds(20).MilliSeconds(),
            profile.GetMaxPostponedTime());
        UNIT_ASSERT_VALUES_EQUAL(1024, profile.GetMaxPostponedCount());
        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::Minutes(30).MilliSeconds(),
            profile.GetBoostTime());
        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::Hours(12).MilliSeconds(),
            profile.GetBoostRefillTime());
        UNIT_ASSERT_VALUES_EQUAL(400, profile.GetBoostPercentage());
        UNIT_ASSERT_VALUES_EQUAL(10, profile.GetBurstPercentage());
        UNIT_ASSERT_VALUES_EQUAL(20, profile.GetMaxWriteCostMultiplier());
        UNIT_ASSERT_VALUES_EQUAL(
            4_KB,
            profile.GetDefaultPostponedRequestWeight());
    }

    Y_UNIT_TEST(ShouldResizeFileStore)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1'000);
        service.ResizeFileStore("test", 100'000'000);

        auto response = service.GetFileStoreInfo("test")->Record.GetFileStore();
        UNIT_ASSERT_VALUES_EQUAL("test", response.GetFileSystemId());
        UNIT_ASSERT_VALUES_EQUAL("test_cloud", response.GetCloudId());
        UNIT_ASSERT_VALUES_EQUAL("test_folder", response.GetFolderId());
        UNIT_ASSERT_VALUES_EQUAL(100'000'000, response.GetBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(DefaultBlockSize, response.GetBlockSize());
        UNIT_ASSERT_VALUES_EQUAL(2, response.GetConfigVersion());

        const auto& profile = response.GetPerformanceProfile();
        UNIT_ASSERT(!profile.GetThrottlingEnabled());
        UNIT_ASSERT_VALUES_EQUAL(200, profile.GetMaxReadIops());
        UNIT_ASSERT_VALUES_EQUAL(600, profile.GetMaxWriteIops());
        UNIT_ASSERT_VALUES_EQUAL(60_MB, profile.GetMaxReadBandwidth());
        UNIT_ASSERT_VALUES_EQUAL(60_MB, profile.GetMaxWriteBandwidth());
        UNIT_ASSERT_VALUES_EQUAL(128_MB, profile.GetMaxPostponedWeight());
        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::Seconds(20).MilliSeconds(),
            profile.GetMaxPostponedTime());
        UNIT_ASSERT_VALUES_EQUAL(1024, profile.GetMaxPostponedCount());
        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::Minutes(30).MilliSeconds(),
            profile.GetBoostTime());
        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::Hours(12).MilliSeconds(),
            profile.GetBoostRefillTime());
        UNIT_ASSERT_VALUES_EQUAL(200, profile.GetBoostPercentage());
        UNIT_ASSERT_VALUES_EQUAL(10, profile.GetBurstPercentage());
        UNIT_ASSERT_VALUES_EQUAL(20, profile.GetMaxWriteCostMultiplier());
        UNIT_ASSERT_VALUES_EQUAL(
            4_KB,
            profile.GetDefaultPostponedRequestWeight());

        service.AssertResizeFileStoreFailed("test", 1'000);
        service.AssertResizeFileStoreFailed("test", 0);
    }

    Y_UNIT_TEST(ShouldReplyIfAlterFileStoreFails)
    {
        TTestEnv env;
        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1'000);

        auto& runtime = env.GetRuntime();

        bool alterFailed = false;

        runtime.SetEventFilter(
            [&] (TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) {
                if (event->GetTypeRewrite() ==
                    TEvSSProxy::EvAlterFileStoreRequest)
                {
                    auto response =
                        std::make_unique<TEvSSProxy::TEvAlterFileStoreResponse>(
                            MakeError(E_REJECTED, "alter failed"));

                    runtime.Send(
                        new IEventHandle(
                            event->Sender,
                            event->Recipient,
                            response.release(),
                            0,
                            event->Cookie),
                        nodeIdx);

                    alterFailed = true;

                    // swallow original request
                    return true;
                }

                return false;
            });

        service.SendAlterFileStoreRequest("test", "yyyy", "zzzz");

        auto response = service.RecvAlterFileStoreResponse();

        UNIT_ASSERT(alterFailed);

        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            response->Record.GetError().GetCode());
    }

    Y_UNIT_TEST(ShouldDownsizeFileStore)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 100'000'000);

        {
            service.SendResizeFileStoreRequest("test", 10'000'000);
            auto response = service.RecvResizeFileStoreResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_ARGUMENT,
                response->GetStatus(),
                response->GetErrorReason());

            service.SendResizeFileStoreRequest("test", 10'000'000, true);
            response = service.RecvResizeFileStoreResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
        }

        auto response = service.GetFileStoreInfo("test")->Record.GetFileStore();
        UNIT_ASSERT_VALUES_EQUAL("test", response.GetFileSystemId());
        UNIT_ASSERT_VALUES_EQUAL("test_cloud", response.GetCloudId());
        UNIT_ASSERT_VALUES_EQUAL("test_folder", response.GetFolderId());
        UNIT_ASSERT_VALUES_EQUAL(100'000'00, response.GetBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(DefaultBlockSize, response.GetBlockSize());
        UNIT_ASSERT_VALUES_EQUAL(2, response.GetConfigVersion());

        const auto& profile = response.GetPerformanceProfile();
        UNIT_ASSERT(!profile.GetThrottlingEnabled());
        UNIT_ASSERT_VALUES_EQUAL(200, profile.GetMaxReadIops());
        UNIT_ASSERT_VALUES_EQUAL(600, profile.GetMaxWriteIops());
        UNIT_ASSERT_VALUES_EQUAL(60_MB, profile.GetMaxReadBandwidth());
        UNIT_ASSERT_VALUES_EQUAL(60_MB, profile.GetMaxWriteBandwidth());
        UNIT_ASSERT_VALUES_EQUAL(128_MB, profile.GetMaxPostponedWeight());
        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::Seconds(20).MilliSeconds(),
            profile.GetMaxPostponedTime());
        UNIT_ASSERT_VALUES_EQUAL(1024, profile.GetMaxPostponedCount());
        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::Minutes(30).MilliSeconds(),
            profile.GetBoostTime());
        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::Hours(12).MilliSeconds(),
            profile.GetBoostRefillTime());
        UNIT_ASSERT_VALUES_EQUAL(400, profile.GetBoostPercentage());
        UNIT_ASSERT_VALUES_EQUAL(10, profile.GetBurstPercentage());
        UNIT_ASSERT_VALUES_EQUAL(20, profile.GetMaxWriteCostMultiplier());
        UNIT_ASSERT_VALUES_EQUAL(
            4_KB,
            profile.GetDefaultPostponedRequestWeight());
    }

    Y_UNIT_TEST(ShouldResizeFileStoreWithCustomPerformanceProfile)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const char* fsId = "test";
        const auto initialBlockCount = 1'000;
        const auto blockCount = 100'000'000;
        const auto customMaxReadIops = 111;
        const auto customMaxWriteIops = 222;
        service.CreateFileStore("test", initialBlockCount);
        auto resizeRequest = service.CreateResizeFileStoreRequest(
            "test",
            blockCount);
        resizeRequest->Record.MutablePerformanceProfile()->SetMaxReadIops(
            customMaxReadIops);
        service.SendRequest(MakeStorageServiceId(), std::move(resizeRequest));
        auto resizeResponse = service.RecvResizeFileStoreResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            resizeResponse->GetStatus(),
            resizeResponse->GetErrorReason());

        auto response = service.GetFileStoreInfo(fsId)->Record.GetFileStore();
        UNIT_ASSERT_VALUES_EQUAL(fsId, response.GetFileSystemId());
        UNIT_ASSERT_VALUES_EQUAL(blockCount, response.GetBlocksCount());

        auto profile = response.GetPerformanceProfile();
        UNIT_ASSERT(!profile.GetThrottlingEnabled());
        // autocalculated
        UNIT_ASSERT_VALUES_EQUAL(600, profile.GetMaxWriteIops());
        // custom
        UNIT_ASSERT_VALUES_EQUAL(customMaxReadIops, profile.GetMaxReadIops());

        resizeRequest = service.CreateResizeFileStoreRequest(
            "test",
            blockCount);
        resizeRequest->Record.MutablePerformanceProfile()->SetMaxWriteIops(
            customMaxWriteIops);

        service.SendRequest(MakeStorageServiceId(), std::move(resizeRequest));
        resizeResponse = service.RecvResizeFileStoreResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            resizeResponse->GetStatus(),
            resizeResponse->GetErrorReason());

        response = service.GetFileStoreInfo(fsId)->Record.GetFileStore();
        UNIT_ASSERT_VALUES_EQUAL(fsId, response.GetFileSystemId());
        UNIT_ASSERT_VALUES_EQUAL(blockCount, response.GetBlocksCount());

        profile = response.GetPerformanceProfile();
        UNIT_ASSERT(!profile.GetThrottlingEnabled());
        // custom
        UNIT_ASSERT_VALUES_EQUAL(customMaxWriteIops, profile.GetMaxWriteIops());
        // autocalculated
        UNIT_ASSERT_VALUES_EQUAL(200, profile.GetMaxReadIops());
    }

    Y_UNIT_TEST(ShouldResizeFileStoreAndAddChannels)
    {
        TTestEnv env;
        ui32 nodeIdx = env.AddDynamicNode();

        auto& runtime = env.GetRuntime();

        ui32 createChannelsCount = 0;
        runtime.SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvStorageSSProxy::EvModifySchemeRequest: {
                        auto* msg = event->Get<TEvStorageSSProxy::TEvModifySchemeRequest>();
                        if (msg->ModifyScheme.GetOperationType() ==
                            NKikimrSchemeOp::ESchemeOpCreateFileStore)
                        {
                            const auto& request = msg->ModifyScheme.GetCreateFileStore();
                            const auto& config = request.GetConfig();
                            createChannelsCount = config.ExplicitChannelProfilesSize();
                        }
                        break;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1000);
        UNIT_ASSERT(createChannelsCount > 0);

        ui32 alterChannelsCount = 0;
        runtime.SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvStorageSSProxy::EvModifySchemeRequest: {
                        auto* msg = event->Get<TEvStorageSSProxy::TEvModifySchemeRequest>();
                        if (msg->ModifyScheme.GetOperationType() ==
                            NKikimrSchemeOp::ESchemeOpAlterFileStore)
                        {
                            const auto& request = msg->ModifyScheme.GetAlterFileStore();
                            const auto& config = request.GetConfig();
                            alterChannelsCount = config.ExplicitChannelProfilesSize();
                        }
                        break;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });
        service.ResizeFileStore("test", 4_TB / DefaultBlockSize);
        UNIT_ASSERT(alterChannelsCount > 0);
        UNIT_ASSERT(alterChannelsCount > createChannelsCount);
    }

    Y_UNIT_TEST(ShouldFailAlterIfDescribeFails)
    {
        TTestEnv env;
        ui32 nodeIdx = env.AddDynamicNode();

        auto& runtime = env.GetRuntime();

        TServiceClient service(runtime, nodeIdx);
        service.CreateFileStore("test", 1000);

        runtime.SetObserverFunc([nodeIdx, &runtime] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvSSProxy::EvDescribeFileStoreRequest: {
                        auto response =
                            std::make_unique<TEvSSProxy::TEvDescribeFileStoreResponse>(
                                MakeError(E_ARGUMENT, "Error"));
                        runtime.Send(
                            new IEventHandle(
                                event->Sender,
                                event->Recipient,
                                response.release(),
                                0, // flags
                                event->Cookie),
                            nodeIdx);
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        service.AssertAlterFileStoreFailed("test", "xxxx", "yyyy");
    }

    Y_UNIT_TEST(ShouldDescribeModel)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const auto size1 = 1_GB/DefaultBlockSize;

        auto response1 = service.DescribeFileStoreModel(size1);
        auto& model1 = response1->Record.GetFileStoreModel();
        UNIT_ASSERT_VALUES_EQUAL(model1.GetBlocksCount(), size1);
        UNIT_ASSERT_VALUES_EQUAL(model1.GetBlockSize(), DefaultBlockSize);
        UNIT_ASSERT_VALUES_EQUAL(model1.GetChannelsCount(), 7);

        auto& profile1 = model1.GetPerformanceProfile();
        UNIT_ASSERT(!profile1.GetThrottlingEnabled());
        UNIT_ASSERT_VALUES_EQUAL(profile1.GetMaxReadIops(), 100);
        UNIT_ASSERT_VALUES_EQUAL(profile1.GetMaxWriteIops(), 300);
        UNIT_ASSERT_VALUES_EQUAL(profile1.GetMaxReadBandwidth(), 30_MB);
        UNIT_ASSERT_VALUES_EQUAL(profile1.GetMaxWriteBandwidth(), 30_MB);
        UNIT_ASSERT_VALUES_EQUAL(profile1.GetMaxPostponedWeight(), 128_MB);
        UNIT_ASSERT_VALUES_EQUAL(profile1.GetMaxPostponedTime(), TDuration::Seconds(20).MilliSeconds());
        UNIT_ASSERT_VALUES_EQUAL(profile1.GetMaxPostponedCount(), 1024);
        UNIT_ASSERT_VALUES_EQUAL(profile1.GetBoostTime(), TDuration::Minutes(30).MilliSeconds());
        UNIT_ASSERT_VALUES_EQUAL(profile1.GetBoostRefillTime(), TDuration::Hours(12).MilliSeconds());
        UNIT_ASSERT_VALUES_EQUAL(profile1.GetBoostPercentage(), 400);
        UNIT_ASSERT_VALUES_EQUAL(profile1.GetBurstPercentage(), 10);
        UNIT_ASSERT_VALUES_EQUAL(profile1.GetMaxWriteCostMultiplier(), 20);
        UNIT_ASSERT_VALUES_EQUAL(profile1.GetDefaultPostponedRequestWeight(), 4_KB);

        const auto size2 = 4_TB/DefaultBlockSize;
        auto response2 = service.DescribeFileStoreModel(size2);
        auto& model2 = response2->Record.GetFileStoreModel();
        UNIT_ASSERT_VALUES_EQUAL(model2.GetBlocksCount(), size2);
        UNIT_ASSERT_VALUES_EQUAL(model2.GetBlockSize(), DefaultBlockSize);
        UNIT_ASSERT_VALUES_EQUAL(model2.GetChannelsCount(), 19);

        auto& profile2 = model2.GetPerformanceProfile();
        UNIT_ASSERT(!profile2.GetThrottlingEnabled());
        UNIT_ASSERT_VALUES_EQUAL(profile2.GetMaxReadIops(), 300);
        UNIT_ASSERT_VALUES_EQUAL(profile2.GetMaxWriteIops(), 4800);
        UNIT_ASSERT_VALUES_EQUAL(profile2.GetMaxReadBandwidth(), 240_MB);
        UNIT_ASSERT_VALUES_EQUAL(profile2.GetMaxWriteBandwidth(), 240_MB);
        UNIT_ASSERT_VALUES_EQUAL(profile2.GetMaxPostponedWeight(), 128_MB);
        UNIT_ASSERT_VALUES_EQUAL(profile2.GetMaxPostponedTime(), TDuration::Seconds(20).MilliSeconds());
        UNIT_ASSERT_VALUES_EQUAL(profile2.GetMaxPostponedCount(), 1024);
        UNIT_ASSERT_VALUES_EQUAL(profile2.GetBoostTime(), TDuration::Minutes(30).MilliSeconds());
        UNIT_ASSERT_VALUES_EQUAL(profile2.GetBoostRefillTime(), TDuration::Hours(12).MilliSeconds());
        UNIT_ASSERT_VALUES_EQUAL(profile2.GetBoostPercentage(), 25);
        UNIT_ASSERT_VALUES_EQUAL(profile2.GetBurstPercentage(), 10);
        UNIT_ASSERT_VALUES_EQUAL(profile2.GetMaxWriteCostMultiplier(), 20);
        UNIT_ASSERT_VALUES_EQUAL(profile2.GetDefaultPostponedRequestWeight(), 4_KB);

        service.AssertDescribeFileStoreModelFailed(0);
        service.AssertDescribeFileStoreModelFailed(1000, 0);
    }

    Y_UNIT_TEST(ShouldCreateSession)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1000);

        auto headers = service.InitSession("test", "client");

        service.PingSession(headers);
        service.DestroySession(headers);
    }

    Y_UNIT_TEST(ShouldReturnFileStoreInfoWhenCreateSession)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1000, DefaultBlockSize, NProto::EStorageMediaKind::STORAGE_MEDIA_SSD);

        auto response = service.CreateSession(THeaders{"test", "client", ""});

        UNIT_ASSERT(response->Record.HasFileStore());
        UNIT_ASSERT_EQUAL(
            NProto::EStorageMediaKind::STORAGE_MEDIA_SSD,
            static_cast<NProto::EStorageMediaKind>(response->Record.GetFileStore().GetStorageMediaKind()));
    }

    Y_UNIT_TEST(ShouldRestoreSessionIfPipeFailed)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1000);

        auto& runtime = env.GetRuntime();

        // The first pipe of the session actor is killed instead of connected.
        bool failed = false;
        TActorId worker;
        runtime.SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvSSProxy::EvDescribeFileStoreRequest: {
                        worker = event->Sender;
                        break;
                    }
                    case TEvTabletPipe::EvClientConnected: {
                        if (!failed && worker && event->Recipient == worker) {
                            failed = true;
                            runtime.Send(
                                new IEventHandle(
                                    event->Sender,
                                    TActorId(),
                                    new TEvents::TEvPoisonPill()),
                                nodeIdx);
                            return TTestActorRuntime::EEventAction::DROP;
                        }
                        break;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        THeaders headers = {"test", "client", ""};
        service.CreateSession(headers);
        UNIT_ASSERT(failed);
    }

    Y_UNIT_TEST(ShouldRestoreSessionIfPipeDisconnected)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1000);

        auto& runtime = env.GetRuntime();

        TActorId worker;
        runtime.SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvSSProxy::EvDescribeFileStoreRequest: {
                        worker = event->Sender;
                        break;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        THeaders headers = {"test", "client", ""};
        service.CreateSession(headers);

        auto msg = std::make_unique<TEvTabletPipe::TEvClientDestroyed>(
            static_cast<ui64>(0),
            TActorId(),
            TActorId());

        runtime.Send(
            new IEventHandle(
                // send back
                worker,
                TActorId(),
                msg.release(),
                0, // flags
                0),
            nodeIdx);

        TDispatchOptions options;
        options.FinalEvents = {
            TDispatchOptions::TFinalEventCondition(
                TEvIndexTablet::EvCreateSessionInternalRequest)
        };
        env.GetRuntime().DispatchEvents(options, TDuration::Seconds(1));
    }

    Y_UNIT_TEST(ShouldRestoreSessionIfCreateFailed)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1000);

        auto& runtime = env.GetRuntime();

        bool fail = true;
        runtime.SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                if (!fail) {
                    return TTestActorRuntime::DefaultObserverFunc(event);
                }

                switch (event->GetTypeRewrite()) {
                    case TEvIndexTablet::EvCreateSessionInternalRequest: {
                        fail = false;
                        using TResponse =
                            TEvIndexTablet::TEvCreateSessionInternalResponse;
                        auto response = std::make_unique<TResponse>(
                            MakeError(E_REJECTED, "xxx"));

                        runtime.Send(
                            new IEventHandle(
                                // send back
                                event->Sender,
                                event->Sender,
                                response.release(),
                                0, // flags
                                event->Cookie),
                            nodeIdx);

                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        THeaders headers = {"test", "client", ""};
        service.AssertCreateSessionFailed(headers);
        service.CreateSession(headers);
    }

    Y_UNIT_TEST(ShouldFailIfCreateSessionFailed)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1000);

        auto& runtime = env.GetRuntime();

        bool fail = true;
        runtime.SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                if (!fail) {
                    return TTestActorRuntime::DefaultObserverFunc(event);
                }

                switch (event->GetTypeRewrite()) {
                    case TEvIndexTablet::EvCreateSessionInternalRequest: {
                        fail = false;
                        using TResponse =
                            TEvIndexTablet::TEvCreateSessionInternalResponse;
                        auto response = std::make_unique<TResponse>(
                            MakeError(E_REJECTED, "xxx"));

                        runtime.Send(
                            new IEventHandle(
                                // send back
                                event->Sender,
                                event->Sender,
                                response.release(),
                                0, // flags
                                event->Cookie),
                            nodeIdx);

                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        THeaders headers = {"test", "client", ""};
        service.AssertCreateSessionFailed(headers);
        service.CreateSession(headers);
    }

    Y_UNIT_TEST(ShouldReportDescribeFileStoreErrorOnCreateSession)
    {
        TTestEnv env;
        ui32 nodeIdx = env.AddDynamicNode();
        TServiceClient service(env.GetRuntime(), nodeIdx);

        TDynamicCountersPtr counters = new TDynamicCounters();
        InitCriticalEventsCounter(counters);
        auto describeFileStoreError = counters->GetCounter(
            "AppCriticalEvents/DescribeFileStoreError",
            true);
        UNIT_ASSERT_VALUES_EQUAL(0, describeFileStoreError->Val());

        // external source (e.g. public gRPC API): not-found is expected
        THeaders headers = {"nonexistent", "client", ""};
        auto request = service.CreateCreateSessionRequest(headers);
        request->Record.MutableHeaders()->MutableInternal()->SetRequestOrigin(
            NProto::THeaders::TInternal::REQUEST_ORIGIN_EXTERNAL);
        auto response = service.SendAndRecvCreateSession(std::move(request));
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_NOT_FOUND,
            response->GetError().GetCode(),
            FormatError(response->GetError()));
        UNIT_ASSERT_VALUES_EQUAL(0, describeFileStoreError->Val());

        // internal source (default): not-found is unexpected
        service.AssertCreateSessionFailed(headers);
        UNIT_ASSERT_VALUES_EQUAL(1, describeFileStoreError->Val());
    }

    Y_UNIT_TEST(ShouldRejectPendingCreateSessionOnReconnectFailure)
    {
        TTestEnv env;
        const ui32 nodeIdx = env.AddDynamicNode();
        auto& runtime = env.GetRuntime();
        TServiceClient service(runtime, nodeIdx);
        service.CreateFileStore("test", 1000);

        TActorId actor;
        TAutoPtr<IEventHandle> failure;
        TAutoPtr<IEventHandle> delayedReply;
        ui32 responses = 0;
        bool poisoned = false;
        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                const auto type = event->GetTypeRewrite();
                if (type == TEvServicePrivate::EvSessionCreated) {
                    const auto* msg =
                        event->Get<TEvServicePrivate::TEvSessionCreated>();
                    if (msg->ClientId == "client" && !actor) {
                        actor = event->Sender;
                    } else if (event->Sender == actor && !msg->RequestInfo &&
                               msg->GetStatus() == E_REJECTED && !failure && !delayedReply)
                    {
                        failure = event.Release();
                        return true;
                    }
                } else if (type == TEvIndexTablet::EvCreateSessionInternalResponse &&
                           event->Recipient == actor && failure && !delayedReply)
                {
                    delayedReply = event.Release();
                    return true;
                } else if (type == TEvents::TEvPoisonPill::EventType &&
                           event->Recipient == actor)
                {
                    poisoned = true;
                } else if (type == TEvService::EvCreateSessionResponse) {
                    ++responses;
                }

                return false;
            });

        auto headers = service.InitSession("test", "client");
        UNIT_ASSERT(actor);
        responses = 0;

        // Simulate a failed background reconnect without rebooting the tablet.
        using TResponse = TEvIndexTablet::TEvCreateSessionInternalResponse;
        runtime.Send(
            new IEventHandle(
                actor,
                actor,
                new TResponse(MakeError(E_REJECTED, "Tablet is dead"))),
            nodeIdx);
        runtime.DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&] { return !!failure; }},
            TDuration::Seconds(1));
        UNIT_ASSERT(failure);

        // Let the same actor accept the external request before the service
        // learns that the reconnect failed.
        service.SendCreateSessionRequest(headers);
        runtime.DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&] { return !!delayedReply; }},
            TDuration::Seconds(1));
        UNIT_ASSERT(delayedReply);
        UNIT_ASSERT_VALUES_EQUAL(0, responses);

        runtime.Send(failure.Release(), nodeIdx);
        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));
        UNIT_ASSERT(poisoned);
        UNIT_ASSERT_VALUES_EQUAL_C(
            1,
            responses,
            "The session actor lost the pending CreateSession on shutdown");
        auto response = service.RecvCreateSessionResponse();
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());

        runtime.Send(delayedReply.Release(), nodeIdx);
        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));
        UNIT_ASSERT_VALUES_EQUAL(1, responses);
        runtime.SetEventFilter(TTestActorRuntimeBase::DefaultFilterFunc);

        service.CreateSession(headers);
        service.PingSession(headers);
        service.DestroySession(headers);
    }

    Y_UNIT_TEST(ShouldCleanUpIfSessionFailed)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        auto& runtime = env.GetRuntime();

        ui64 tabletId = -1;
        TActorId session;
        runtime.SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) mutable {
            switch (event->GetTypeRewrite()) {
                case TEvSSProxy::EvDescribeFileStoreResponse: {
                    const auto* msg = event->Get<TEvSSProxy::TEvDescribeFileStoreResponse>();
                    const auto& desc = msg->PathDescription.GetFileStoreDescription();
                    tabletId = desc.GetIndexTabletId();

                    return TTestActorRuntime::EEventAction::PROCESS;
                }
                case TEvIndexTablet::EvCreateSessionInternalRequest: {
                    session = event->Sender;
                    return TTestActorRuntime::EEventAction::PROCESS;
                }
            }

            return TTestActorRuntime::DefaultObserverFunc(event);
        });

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1000);

        auto headers = service.InitSession("test", "client");
        UNIT_ASSERT(headers.SessionId);
        UNIT_ASSERT(tabletId != -1llu);
        UNIT_ASSERT(session);

        runtime.SetObserverFunc(TTestActorRuntime::DefaultObserverFunc);

        // explicitly fail session actor, proper way is to catch
        // IndexTablet::CreateSession request via observer func and respond w error
        // but for some reason runtime doesn't catch this event during tablet restart
        // though it actually happens and session resotres by the end of restart
        runtime.Send(
            new IEventHandle(
                // send back
                session,
                session,
                new TEvents::TEvPoisonPill(),
                0, // flags
                0),
            nodeIdx);

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId);
        tablet.RebootTablet();

        auto response = service.AssertCreateNodeFailed(
            headers,
            TCreateNodeArgs::File(RootNodeId, "aaa"));

        UNIT_ASSERT_VALUES_EQUAL(response->GetError().GetCode(), (ui32)E_FS_INVALID_SESSION);

        service.CreateSession(headers);
        service.CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "aaa"));
    }

    Y_UNIT_TEST(ShouldRestoreClientSession)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1000);

        auto headers = service.InitSession(
            "test",
            "client",
            "",         // checkpointId
            true        // restoreClientSession
        );
        UNIT_ASSERT_VALUES_UNEQUAL("", headers.SessionId);

        auto headers2 = service.InitSession(
            "test",
            "client",
            "",         // checkpointId
            true        // restoreClientSession
        );
        UNIT_ASSERT_VALUES_EQUAL(headers.SessionId, headers2.SessionId);

        auto headers3 = service.InitSession(
            "test",
            "client",
            "",         // checkpointId
            false       // restoreClientSession
        );
        UNIT_ASSERT_VALUES_UNEQUAL(headers.SessionId, headers3.SessionId);

        service.DestroySession(headers);
    }

    Y_UNIT_TEST(ShouldPropagateSessionOwnerGeneration)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        auto& runtime = env.GetRuntime();
        TServiceClient service(runtime, nodeIdx);
        service.CreateFileStore("test", 1000);

        struct TSessionCreatedNotification
        {
            ui64 SessionSeqNo;
            bool ReadOnly;
            ui64 OwnerGeneration;
        };

        TVector<TSessionCreatedNotification> notifications;
        runtime.SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvServicePrivate::EvSessionCreated)
            {
                const auto* msg =
                    event->Get<TEvServicePrivate::TEvSessionCreated>();
                if (SUCCEEDED(msg->GetStatus()) &&
                    msg->ClientId == "client" &&
                    msg->FileStore.GetFileSystemId() == "test")
                {
                    notifications.push_back({
                        msg->SessionSeqNo,
                        msg->ReadOnly,
                        msg->OwnerGeneration});
                }
            }

            return TTestActorRuntime::DefaultObserverFunc(event);
        });

        auto headers = service.InitSession("test", "client");

        THeaders roHeaders;
        service.InitSession(
            roHeaders,
            "test",
            "client",
            "",     // checkpointId
            true,   // restoreClientSession
            1,
            true);  // readOnly

        THeaders rwHeaders;
        service.InitSession(
            rwHeaders,
            "test",
            "client",
            "",     // checkpointId
            true,   // restoreClientSession
            1,
            false);  // readOnly

        UNIT_ASSERT_VALUES_EQUAL(3, notifications.size());

        UNIT_ASSERT_VALUES_EQUAL(0, notifications[0].SessionSeqNo);
        UNIT_ASSERT_VALUES_EQUAL(false, notifications[0].ReadOnly);
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            ExtractSubSessionOwnerGeneration(notifications[0].OwnerGeneration));

        UNIT_ASSERT_VALUES_EQUAL(1, notifications[1].SessionSeqNo);
        UNIT_ASSERT_VALUES_EQUAL(true, notifications[1].ReadOnly);
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            ExtractSubSessionOwnerGeneration(notifications[1].OwnerGeneration));

        UNIT_ASSERT_VALUES_EQUAL(1, notifications[2].SessionSeqNo);
        UNIT_ASSERT_VALUES_EQUAL(false, notifications[2].ReadOnly);
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            ExtractSubSessionOwnerGeneration(notifications[2].OwnerGeneration));
        UNIT_ASSERT_C(
            notifications[1].OwnerGeneration < notifications[2].OwnerGeneration,
            "roOwnerGeneration=" << notifications[1].OwnerGeneration
                                 << ", rwOwnerGeneration="
                                 << notifications[2].OwnerGeneration);

        runtime.SetObserverFunc(TTestActorRuntime::DefaultObserverFunc);

        service.DestroySession(rwHeaders);
        service.DestroySession(headers);
    }

    Y_UNIT_TEST(ShouldKeepDifferentSessionActorsForSeveralSubSessions)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        auto& runtime = env.GetRuntime();

        TServiceClient service(runtime, nodeIdx);
        service.CreateFileStore("test", 1000);

        TActorId subSessionActor0;
        TActorId subSessionActor1;
        ui32 subSessionActor0Pings = 0;
        ui32 subSessionActor1Pings = 0;
        bool capturePings = false;

        runtime.SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
            switch (event->GetTypeRewrite()) {
                case TEvServicePrivate::EvSessionCreated: {
                    const auto* msg =
                        event->Get<TEvServicePrivate::TEvSessionCreated>();
                    if (msg->ClientId == "client" &&
                        msg->FileStore.GetFileSystemId() == "test")
                    {
                        if (msg->SessionSeqNo == 0) {
                            subSessionActor0 = event->Sender;
                        } else if (msg->SessionSeqNo == 1) {
                            subSessionActor1 = event->Sender;
                        }
                    }

                    break;
                }

                case TEvServicePrivate::EvPingSession: {
                    if (capturePings) {
                        if (event->Recipient == subSessionActor0) {
                            ++subSessionActor0Pings;
                        } else if (event->Recipient == subSessionActor1) {
                            ++subSessionActor1Pings;
                        }
                    }

                    break;
                }
            }

            return TTestActorRuntime::DefaultObserverFunc(event);
        });

        auto headers = service.InitSession("test", "client");
        service.PingSession(headers);

        THeaders restoredHeaders;
        // Recover the same client session without specifying SessionId.
        // The tablet should return the same SessionId and create a new
        // subsession for seqNo=1.
        service.InitSession(
            restoredHeaders,
            "test",
            "client",
            "",     // checkpointId
            true,   // restoreClientSession
            1);

        UNIT_ASSERT_VALUES_EQUAL(headers.SessionId, restoredHeaders.SessionId);
        UNIT_ASSERT(subSessionActor0);
        UNIT_ASSERT(subSessionActor1);
        UNIT_ASSERT_VALUES_UNEQUAL(subSessionActor0, subSessionActor1);

        capturePings = true;
        service.PingSession(headers);
        service.PingSession(restoredHeaders);
        capturePings = false;

        UNIT_ASSERT_VALUES_EQUAL(1, subSessionActor0Pings);
        UNIT_ASSERT_VALUES_EQUAL(1, subSessionActor1Pings);

        service.DestroySession(restoredHeaders);
        service.DestroySession(headers);
    }

    Y_UNIT_TEST(ShouldNotPingAndDestroyInvalidSession)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1000);

        auto headers = service.InitSession("test", "client");

        THeaders invalidFileSystem = {"xxx", "client", headers.SessionId};
        THeaders invalidClient = {"test", "invalid client", headers.SessionId};
        THeaders invalidSession = {"test", "client", "invalid session"};

        // FIXME
        // service.AssertPingSessionFailed(invalidFileSystem);
        service.AssertPingSessionFailed(invalidClient);
        service.AssertPingSessionFailed(invalidSession);

        service.AssertDestroySessionFailed(invalidFileSystem);
        service.AssertDestroySessionFailed(invalidClient);
        // fail safe
        service.DestroySession(invalidSession);
    }

    Y_UNIT_TEST(ShouldForwardRequests)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1000);

        auto headers = service.InitSession("test", "client");

        auto request = service.CreateCreateNodeRequest(
            headers,
            TCreateNodeArgs::File(RootNodeId, "file"));

        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));
        service.SendCreateNodeRequest(std::move(request));

        auto response = service.RecvCreateNodeResponse();
        UNIT_ASSERT(response);
        UNIT_ASSERT_C(SUCCEEDED(response->GetStatus()), response->GetErrorReason().c_str());
    }

    Y_UNIT_TEST(ShouldNotForwardRequestsWithInvalidSession)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1000);

        auto headers = service.InitSession("test", "client");

        THeaders invalidFileSystem = {"xxx", "client", headers.SessionId};
        THeaders invalidClient = {"test", "invalid client", headers.SessionId};
        THeaders invalidSession = {"test", "client", "invalid session"};

        auto nodeArgs = TCreateNodeArgs::File(RootNodeId, "file");

        service.AssertCreateNodeFailed(invalidFileSystem, nodeArgs);
        service.AssertCreateNodeFailed(invalidClient, nodeArgs);
        service.AssertCreateNodeFailed(invalidSession, nodeArgs);

        // sanity check
        service.CreateNode(headers, nodeArgs);
    }

    Y_UNIT_TEST(ShouldListFileStores)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        TServiceClient service(env.GetRuntime(), nodeIdx);

        TVector<TString> expected = {"dir/fs1", "dir/fs2", "dir1/fs", "dir2/fs"};
        for (const auto& id : expected) {
            service.CreateFileStore(id, 1000);
        }

        auto response = service.ListFileStores();
        const auto& proto = response->Record.GetFileStores();

        TVector<TString> filestores;
        Copy(proto.begin(), proto.end(), std::back_inserter(filestores));
        Sort(filestores);

        UNIT_ASSERT_VALUES_EQUAL(filestores, expected);

        auto counters = env.GetCounters()
            ->FindSubgroup("component", "service")
            ->FindSubgroup("request", "ListFileStores");
        counters->OutputPlainText(Cerr);
        UNIT_ASSERT_EQUAL(1, counters->GetCounter("Count")->GetAtomic());
        UNIT_ASSERT_EQUAL(0, counters->GetCounter("InProgress")->GetAtomic());
    }

    Y_UNIT_TEST(ShouldFailListFileStoresIfDescribeSchemeFails)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("fs1", 10000);
        service.CreateFileStore("fs2", 10000);

        auto error = MakeError(E_ARGUMENT, "Error");

        auto& runtime = env.GetRuntime();
        runtime.SetObserverFunc( [nodeIdx, error, &runtime] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvStorageSSProxy::EvDescribeSchemeRequest: {
                        auto response = std::make_unique<TEvStorageSSProxy::TEvDescribeSchemeResponse>(
                            error);
                        runtime.Send(
                            new IEventHandle(
                                event->Sender,
                                event->Recipient,
                                response.release(),
                                0, // flags
                                event->Cookie),
                            nodeIdx);
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        auto response = service.AssertListFileStoresFailed();
        UNIT_ASSERT(response->GetStatus() == error.GetCode());
        UNIT_ASSERT(response->GetErrorReason() == error.GetMessage());
    }

    Y_UNIT_TEST(ShouldProfileRequests)
    {
        const auto profileLog = std::make_shared<TTestProfileLog>();
        TTestEnv env({}, {}, {}, profileLog);

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);

        profileLog->Start();

        service.CreateFileStore("test", 1'000);
        UNIT_ASSERT_VALUES_EQUAL(1, profileLog->Requests.size());

        service.AlterFileStore("test", "yyyy", "zzzz");
        UNIT_ASSERT_VALUES_EQUAL(2, profileLog->Requests.size());

        service.ResizeFileStore("test", 100'000'000);
        UNIT_ASSERT_VALUES_EQUAL(3, profileLog->Requests.size());

        service.DescribeFileStoreModel(1_GB / DefaultBlockSize);
        UNIT_ASSERT_VALUES_EQUAL(3, profileLog->Requests.size());

        service.ListFileStores();
        UNIT_ASSERT_VALUES_EQUAL(4, profileLog->Requests.size());

        auto headers = service.InitSession("test", "client");
        UNIT_ASSERT_VALUES_EQUAL(5, profileLog->Requests.size());

        service.PingSession(headers);
        UNIT_ASSERT_VALUES_EQUAL(5, profileLog->Requests.size());

        service.CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"));
        UNIT_ASSERT_VALUES_EQUAL(6, profileLog->Requests.size());
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            profileLog->Requests[static_cast<ui32>(EFileStoreRequest::CreateNode)].size());

        service.ListNodes(headers, 1);
        UNIT_ASSERT_VALUES_EQUAL(7, profileLog->Requests.size());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            profileLog->Requests[static_cast<ui32>(EFileStoreRequest::ListNodes)].size());

        service.DestroySession(headers);
        UNIT_ASSERT_VALUES_EQUAL(8, profileLog->Requests.size());

        service.DestroyFileStore("test");
        UNIT_ASSERT_VALUES_EQUAL(9, profileLog->Requests.size());

        profileLog->Stop();
    }

    Y_UNIT_TEST(ShouldSupportInterHostMigration)
    {
        TTestEnvConfig cfg;
        cfg.StaticNodes = 1;
        cfg.DynamicNodes = 2;
        TTestEnv env(cfg);

        ui32 nodeIdx1 = env.AddDynamicNode();
        ui32 nodeIdx2 = env.AddDynamicNode();

        TServiceClient service1(env.GetRuntime(), nodeIdx1);
        TServiceClient service2(env.GetRuntime(), nodeIdx2);

        service1.CreateFileStore("test", 1'000);
        auto headers1 = service1.InitSession("test", "client");
        service1.PingSession(headers1);

        service1.CreateNode(headers1, TCreateNodeArgs::File(RootNodeId, "file"));
        service1.ListNodes(headers1, 1);

        auto headers2 = service2.InitSession("test", "client", "", false, 1, true);
        service2.PingSession(headers2);

        headers2 = service2.InitSession("test", "client", "", true, 1);
        service2.PingSession(headers2);

        service2.CreateNode(headers2, TCreateNodeArgs::File(RootNodeId, "file2"));
        service2.ListNodes(headers2, 1);

        service1.DestroySession(headers1);

        service2.CreateNode(headers2, TCreateNodeArgs::File(RootNodeId, "file3"));
        service2.DestroySession(headers2);
    }

    Y_UNIT_TEST(ShouldSupportIntraHostMigration)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);

        service.CreateFileStore("test", 1'000);
        auto headers1 = service.InitSession("test", "client");
        service.PingSession(headers1);

        service.CreateNode(headers1, TCreateNodeArgs::File(RootNodeId, "file"));
        service.ListNodes(headers1, 1);

        auto headers2 = service.InitSession("test", "client", "", true, 1, true);
        service.PingSession(headers2);

        headers2 = service.InitSession("test", "client", "", true, 1);
        service.PingSession(headers2);

        service.CreateNode(headers2, TCreateNodeArgs::File(RootNodeId, "file2"));
        service.ListNodes(headers2, 1);

        service.DestroySession(headers1);

        service.CreateNode(headers2, TCreateNodeArgs::File(RootNodeId, "file3"));
    }

    Y_UNIT_TEST(ShouldProperlyDeleteSubsessions)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);

        service.CreateFileStore("test", 1'000);

        auto headers1 = service.InitSession("test", "client");
        service.PingSession(headers1);
        service.CreateNode(headers1, TCreateNodeArgs::File(RootNodeId, "file"));
        service.ListNodes(headers1, 1);

        auto headers2 = service.InitSession("test", "client", "", true, 1, true);
        service.PingSession(headers2);

        service.DestroySession(headers1);

        service.CreateNode(headers2, TCreateNodeArgs::File(RootNodeId, "file3"));
    }

    Y_UNIT_TEST(ShouldProperlyDeleteCounters)
    {
        TTestEnv env;

        auto counters = env.GetCounters();
        counters = counters->FindSubgroup("component", "service_fs");
        UNIT_ASSERT(counters);
        counters = counters->FindSubgroup("host", "cluster");
        UNIT_ASSERT(counters);

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);

        service.CreateFileStore("test", 1'000);

        auto headers1 = service.InitSession("test", "client");
        service.PingSession(headers1);

        {
            auto counter = counters->FindSubgroup("filesystem", "test");
            UNIT_ASSERT(counter);

            counter = counter->FindSubgroup("client", "client");
            UNIT_ASSERT(counter);
        }

        auto headers2 = service.InitSession("test", "client", "", true, 1, true);
        service.PingSession(headers2);

        {
            auto counter = counters->FindSubgroup("filesystem", "test");
            UNIT_ASSERT(counter);

            counter = counter->FindSubgroup("client", "client");
            UNIT_ASSERT(counter);
        }

        service.DestroySession(headers1);

        {
            auto counter = counters->FindSubgroup("filesystem", "test");
            UNIT_ASSERT(counter);

            counter = counter->FindSubgroup("client", "client");
            UNIT_ASSERT(counter);
        }

        service.DestroySession(headers2);

        {
            auto counter = counters->FindSubgroup("filesystem", "test");
            UNIT_ASSERT(counter);

            counter = counter->FindSubgroup("client", "client");
            UNIT_ASSERT(!counter);
        }
    }

    Y_UNIT_TEST(ShouldRejectParallelCreateOrDestroyRequests)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1000);

        auto& runtime = env.GetRuntime();

        TActorId worker;
        TAutoPtr<IEventHandle> resp;
        bool fail = false;
        runtime.SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvIndexTablet::EvCreateSessionInternalRequest: {
                        worker = event->Sender;
                        break;
                    }
                    case TEvIndexTablet::EvCreateSessionInternalResponse: {
                        if (!resp && fail) {
                            resp = event;
                            return TTestActorRuntime::EEventAction::DROP;
                        }
                        break;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        THeaders headers = {"test", "client", ""};
        auto response = service.CreateSession(headers);
        auto sessionId = response->Record.GetSession().GetSessionId();
        headers.SessionId = sessionId;

        fail = true;
        service.SendCreateSessionRequest(headers);

        service.AssertDestroySessionFailed(headers);

        runtime.Send(resp.Release(), nodeIdx);

        service.DestroySession(headers);
    }

    Y_UNIT_TEST(ShouldNotDestroyWholeSessionIfSubSessionFailes)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1000);

        auto& runtime = env.GetRuntime();

        TActorId worker;
        bool fail = false;
        runtime.SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvIndexTablet::EvCreateSessionInternalResponse: {
                        if (fail) {
                            using TResponse = TEvIndexTablet::
                                TEvCreateSessionInternalResponse;
                            auto response = std::make_unique<TResponse>(
                                MakeError(E_REJECTED, "xxx"));
                            fail = false;
                            runtime.Send(
                                new IEventHandle(
                                    // send back
                                    event->Recipient,
                                    event->Recipient,
                                    response.release(),
                                    0, // flags
                                    event->Cookie),
                                nodeIdx);

                            return TTestActorRuntime::EEventAction::DROP;
                        }
                        break;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        THeaders headers = {"test", "client", ""};
        auto response = service.CreateSession(headers);
        auto sessionId = response->Record.GetSession().GetSessionId();
        headers.SessionId = sessionId;

        service.PingSession(headers);

        fail = true;
        headers.SessionSeqNo = 1;
        service.AssertCreateSessionFailed(headers, "", true, 1);
        service.AssertPingSessionFailed(headers);

        headers.SessionSeqNo = 0;
        service.PingSession(headers);
    }

    Y_UNIT_TEST(ShouldUpdateSessionStateWhenRestoringSession)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);

        service.CreateFileStore("test", 1'000);
        auto headers = service.InitSession("test", "client");
        service.PingSession(headers);

        service.ResetSession(headers, "123");

        service.CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"));
        service.ListNodes(headers, 1);

        THeaders headers1;
        auto response1 = service.InitSession(headers1, "test", "client", "", true, 1, true);
        UNIT_ASSERT_VALUES_EQUAL(response1->Record.GetSession().GetSessionState(), "123");
        service.PingSession(headers1);

        THeaders headers2;
        auto response2 = service.InitSession(headers2, "test", "client", "", true, 1, false);
        UNIT_ASSERT_VALUES_EQUAL(response2->Record.GetSession().GetSessionState(), "123");
        service.PingSession(headers2);

        service.CreateNode(headers2, TCreateNodeArgs::File(RootNodeId, "file2"));
        service.ListNodes(headers2, 1);

        service.DestroySession(headers);

        service.CreateNode(headers2, TCreateNodeArgs::File(RootNodeId, "file3"));
    }

    Y_UNIT_TEST(ShouldGetStorageConfigValues)
    {
        NProto::TStorageConfig config;
        config.SetCompactionThreshold(1000);
        TTestEnv env({}, config);

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1'000);

        NProtoPrivate::TGetStorageConfigFieldsRequest request;
        request.SetFileSystemId("test");
        request.AddStorageConfigFields("Unknown");
        request.AddStorageConfigFields("SSDBoostTime");
        request.AddStorageConfigFields("CompactionThreshold");

        TString buf;
        google::protobuf::util::MessageToJsonString(request, &buf);
        auto jsonResponse = service.ExecuteAction("getstorageconfigfields", buf);
        NProtoPrivate::TGetStorageConfigFieldsResponse response;
        UNIT_ASSERT(google::protobuf::util::JsonStringToMessage(
            jsonResponse->Record.GetOutput(), &response).ok());

        const auto& storageValues = response.GetStorageConfigFieldsToValues();

        UNIT_ASSERT_VALUES_EQUAL(
            storageValues.at("SSDBoostTime"),
            "Default");
        UNIT_ASSERT_VALUES_EQUAL(
            storageValues.at("Unknown"),
            "Not found");
        UNIT_ASSERT_VALUES_EQUAL(
            storageValues.at("CompactionThreshold"),
            "1000");
    }

    void CheckStorageConfigValues(
        TVector<TString> names,
        THashMap<TString, TString> answer,
        TServiceClient& service)
    {

        NProtoPrivate::TGetStorageConfigFieldsRequest request;
        request.SetFileSystemId("test");
        for (const auto& name: names) {
            request.AddStorageConfigFields(name);
        }

        TString buf;
        google::protobuf::util::MessageToJsonString(request, &buf);
        auto jsonResponse = service.ExecuteAction("getstorageconfigfields", buf);
        NProtoPrivate::TGetStorageConfigFieldsResponse response;
        UNIT_ASSERT(google::protobuf::util::JsonStringToMessage(
            jsonResponse->Record.GetOutput(), &response).ok());

        auto storageValues = response.GetStorageConfigFieldsToValues();

        for (const auto& [name, value] : answer) {
            UNIT_ASSERT_VALUES_EQUAL(storageValues[name], value);
        }
    }

    Y_UNIT_TEST(ShouldChangeStorageConfig)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1'000);

        CheckStorageConfigValues(
            {"CleanupThresholdForBackpressure"},
            {{"CleanupThresholdForBackpressure", "Default"}},
            service);

        {
            // Check that new config was set
            NProto::TStorageConfig newConfig;
            newConfig.SetCleanupThresholdForBackpressure(5);
            const auto response = ExecuteChangeStorageConfig(
                std::move(newConfig), service);
            UNIT_ASSERT_VALUES_EQUAL(
                response.GetStorageConfig().GetCleanupThresholdForBackpressure(),
                5);
            TDispatchOptions options;
            env.GetRuntime().DispatchEvents(options, TDuration::Seconds(2));
        }

        CheckStorageConfigValues(
            {"CleanupThresholdForBackpressure"},
            {{"CleanupThresholdForBackpressure", "5"}},
            service);

        {
            // Check that configs are merged, when
            // MergeWithStorageConfigFromTabletDB is true
            NProto::TStorageConfig newConfig;
            newConfig.SetCompactionThresholdForBackpressure(10);
            const auto response = ExecuteChangeStorageConfig(
                std::move(newConfig), service, true);
            UNIT_ASSERT_VALUES_EQUAL(
                response.GetStorageConfig().GetCleanupThresholdForBackpressure(),
                5);
            UNIT_ASSERT_VALUES_EQUAL(
                response.GetStorageConfig().GetCompactionThresholdForBackpressure(),
                10);
            TDispatchOptions options;
            env.GetRuntime().DispatchEvents(options, TDuration::Seconds(2));
        }

        CheckStorageConfigValues(
            {"CleanupThresholdForBackpressure",
            "CompactionThresholdForBackpressure"},
            {
                {"CleanupThresholdForBackpressure", "5"},
                {"CompactionThresholdForBackpressure", "10"}
            },
            service);

        {
            // Check that configs aren't merged, when
            // MergeWithStorageConfigFromTabletDB is false
            NProto::TStorageConfig newConfig;
            const auto response = ExecuteChangeStorageConfig(
                std::move(newConfig), service, false);
            UNIT_ASSERT(
                !response.GetStorageConfig().GetCleanupThresholdForBackpressure());
            UNIT_ASSERT(
                !response.GetStorageConfig().GetCompactionThresholdForBackpressure());
            TDispatchOptions options;
            env.GetRuntime().DispatchEvents(options, TDuration::Seconds(2));
        }

        CheckStorageConfigValues(
            {"CleanupThresholdForBackpressure", "CompactionThresholdForBackpressure"},
            {
                {"CleanupThresholdForBackpressure", "Default"},
                {"CompactionThresholdForBackpressure", "Default"}
            },
            service);
    }

    Y_UNIT_TEST(ShouldChangeLazyXAttrsEnabledFlag)
    {
        // This test creates a filesystem with a default config and then changes
        // LazyXAttrsEnabled to true. In spite the change and the fact that
        // there are no XAttrs in the file system, TFileStoreFeatures::HasXAttrs
        // should be true.

        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        TServiceClient service(env.GetRuntime(), nodeIdx);

        const char* fsId = "test";
        const char* clientId = "client";
        service.CreateFileStore(fsId, 1'000);
        THeaders headers;
        auto session = service.InitSession(headers, fsId, clientId);

        CheckStorageConfigValues(
            {"LazyXAttrsEnabled"},
            {{"LazyXAttrsEnabled", "Default"}},
            service);

        UNIT_ASSERT(
            session->Record.GetFileStore().GetFeatures().GetHasXAttrs());

        NProto::TStorageConfig newConfig;
        newConfig.SetLazyXAttrsEnabled(true);
        const auto response =
            ExecuteChangeStorageConfig(std::move(newConfig), service);
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            response.GetStorageConfig().GetLazyXAttrsEnabled());

        WaitForTabletStart(service);
        session = service.InitSession(headers, fsId, clientId);

        CheckStorageConfigValues(
            {"LazyXAttrsEnabled"},
            {{"LazyXAttrsEnabled", "true"}},
            service);

        // If a filestore is created with LazyXAttrsEnabled == false
        // TFileStoreFeatures::HasXAttrs should always be true
        UNIT_ASSERT(
            session->Record.GetFileStore().GetFeatures().GetHasXAttrs());
    }

    Y_UNIT_TEST(ShouldChangeGuestPosixAclEnabledWhenThereAreNoSessions)
    {
        // Create a filesystem while GuestPosixAclEnabled is enabled in the
        // storage config. The value should be copied to the persistent
        // filesystem state during creation.
        NProto::TStorageConfig config;
        config.SetGuestPosixAclEnabled(true);
        TTestEnv env({}, config);

        const ui32 nodeIdx = env.AddDynamicNode();
        TServiceClient service(env.GetRuntime(), nodeIdx);

        const TString fsId = "test";
        service.CreateFileStore(fsId, 1'000);

        // This lambda changes the value stored in the filesystem state through
        // the unsafe tablet-state action and verifies the expected action
        // status.
        auto changeGuestPosixAclEnabled = [&](bool enabled, ui32 status) {
            NProtoPrivate::TUnsafeChangeTabletStateRequest request;
            request.SetFileSystemId(fsId);
            request.SetGuestPosixAclEnabled(enabled);

            TString input;
            google::protobuf::util::MessageToJsonString(request, &input);
            const auto response = service.SendAndRecvExecuteAction(
                "UnsafeChangeTabletState",
                input);

            UNIT_ASSERT_VALUES_EQUAL_C(
                status,
                response->GetStatus(),
                response->GetErrorReason());
        };

        // A session created immediately after the filesystem should observe
        // the value copied from the initial storage config.
        THeaders headers;
        auto session = service.InitSession(headers, fsId, "client-1");
        UNIT_ASSERT(
            session->Record.GetFileStore()
                .GetFeatures()
                .GetGuestPosixAclEnabled());
        service.DestroySession(headers);

        // Updating the tablet's storage config must not change the value in
        // the persistent filesystem state.
        NProto::TStorageConfig newConfig;
        newConfig.SetGuestPosixAclEnabled(false);
        ExecuteChangeStorageConfig(std::move(newConfig), service, true);
        WaitForTabletStart(service);

        headers = {};
        session = service.InitSession(headers, fsId, "client-2");
        UNIT_ASSERT(
            session->Record.GetFileStore()
                .GetFeatures()
                .GetGuestPosixAclEnabled());
        service.DestroySession(headers);

        // With no sessions on the tablet, the unsafe action may disable the
        // setting.
        changeGuestPosixAclEnabled(false, S_OK);

        // A new session should observe the value written by the unsafe action.
        headers = {};
        session = service.InitSession(headers, fsId, "client-3");
        UNIT_ASSERT(
            !session->Record.GetFileStore()
                .GetFeatures()
                .GetGuestPosixAclEnabled());

        // Changing the value while a session exists must be rejected.
        changeGuestPosixAclEnabled(true, E_PRECONDITION_FAILED);

        // Once the last session is destroyed, changing the value is allowed.
        service.DestroySession(headers);
        changeGuestPosixAclEnabled(true, S_OK);

        // Finally, verify that subsequent sessions observe the new value.
        headers = {};
        session = service.InitSession(headers, fsId, "client-4");
        UNIT_ASSERT(
            session->Record.GetFileStore()
                .GetFeatures()
                .GetGuestPosixAclEnabled());
        service.DestroySession(headers);
    }

    Y_UNIT_TEST(ShouldInitializeGuestPosixAclEnabledInCreateRequests)
    {
        NProto::TStorageConfig config;
        config.SetGuestPosixAclEnabled(true);
        TTestEnv env({}, config);

        const ui32 nodeIdx = env.AddDynamicNode();
        TServiceClient service(env.GetRuntime(), nodeIdx);

        const TString fsId = "test";
        service.CreateFileStore(fsId, 1'000);
        const auto headers = service.InitSession(fsId, "client");

        bool createNodeRequestObserved = false;
        bool createHandleRequestObserved = false;
        env.GetRuntime().SetEventFilter(
            [&](auto&, TAutoPtr<IEventHandle>& event)
            {
                if (event->Recipient != MakeIndexTabletProxyServiceId()) {
                    return false;
                }

                if (event->GetTypeRewrite() ==
                    TEvService::EvCreateNodeRequest)
                {
                    const auto* request =
                        event->Get<TEvService::TEvCreateNodeRequest>();
                    UNIT_ASSERT(
                        request->Record.GetHeaders().GetGuestPosixAclEnabled());
                    createNodeRequestObserved = true;
                } else if (event->GetTypeRewrite() ==
                           TEvService::EvCreateHandleRequest)
                {
                    const auto* request =
                        event->Get<TEvService::TEvCreateHandleRequest>();
                    UNIT_ASSERT(
                        request->Record.GetHeaders().GetGuestPosixAclEnabled());
                    createHandleRequestObserved = true;
                }

                return false;
            });

        const ui64 nodeId = service
            .CreateNode(
                headers,
                TCreateNodeArgs::File(RootNodeId, "file"))
            ->Record.GetNode().GetId();
        service.CreateHandle(
            headers,
            fsId,
            nodeId,
            "",
            TCreateHandleArgs::RDWR);

        UNIT_ASSERT(createNodeRequestObserved);
        UNIT_ASSERT(createHandleRequestObserved);
        service.DestroySession(headers);
    }

    Y_UNIT_TEST(ShouldSetHasXAttrs)
    {
        // This test create a filestore with LazyXAttraEnabled == true,
        // then fires "sethasxattrs" action and checks that HasXAttrs == true

        NProto::TStorageConfig config;
        config.SetLazyXAttrsEnabled(true);
        TTestEnv env({}, config);
        const ui32 nodeIdx = env.AddDynamicNode();
        const TString fsId = "test";
        const TString clientId = "client";

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore(fsId, 1'000);

        THeaders headers;
        auto session = service.InitSession(headers, fsId, clientId);

        UNIT_ASSERT(
            !session->Record.GetFileStore().GetFeatures().GetHasXAttrs());

        ExecuteSetHasXAttrs(service, true);

        WaitForTabletStart(service);

        session = service.InitSession(headers, fsId, clientId);

        UNIT_ASSERT(
            session->Record.GetFileStore().GetFeatures().GetHasXAttrs());
    }

    Y_UNIT_TEST(ShouldDescribeSessions)
    {
        NProto::TStorageConfig config;
        config.SetCompactionThreshold(1000);
        TTestEnv env({}, config);

        ui32 nodeIdx = env.AddDynamicNode();

        // delaying pipe creation response
        ui64 tabletId = -1;
        env.GetRuntime().SetEventFilter(
            [&] (TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvSSProxy::EvDescribeFileStoreResponse: {
                        using TResponse =
                            TEvSSProxy::TEvDescribeFileStoreResponse;
                        const auto* msg = event->Get<TResponse>();
                        const auto& desc =
                            msg->PathDescription.GetFileStoreDescription();
                        tabletId = desc.GetIndexTabletId();
                        break;
                    }
                }

                return false;
            });

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1'000);

        THeaders headers1 = {"test", "client", "session", 3};
        service.CreateSession(
            headers1,
            "", // checkpointId
            false, // restoreClientSession
            headers1.SessionSeqNo);
        service.ResetSession(headers1, "some_state");

        THeaders headers2 = {"test", "client2", "session2", 4};
        service.CreateSession(
            headers2,
            "", // checkpointId
            false, // restoreClientSession
            headers2.SessionSeqNo);
        service.ResetSession(headers2, "some_state2");

        NProtoPrivate::TDescribeSessionsRequest request;
        request.SetFileSystemId("test");

        {
            TString buf;
            google::protobuf::util::MessageToJsonString(request, &buf);
            auto jsonResponse = service.ExecuteAction("describesessions", buf);
            NProtoPrivate::TDescribeSessionsResponse response;
            UNIT_ASSERT(google::protobuf::util::JsonStringToMessage(
                jsonResponse->Record.GetOutput(), &response).ok());

            const auto& sessions = response.GetSessions();
            UNIT_ASSERT_VALUES_EQUAL(2, sessions.size());

            UNIT_ASSERT_VALUES_EQUAL("session", sessions[0].GetSessionId());
            UNIT_ASSERT_VALUES_EQUAL("client", sessions[0].GetClientId());
            UNIT_ASSERT_VALUES_EQUAL(
                "some_state",
                sessions[0].GetSessionState());
            UNIT_ASSERT_VALUES_EQUAL(3, sessions[0].GetMaxSeqNo());
            UNIT_ASSERT_VALUES_EQUAL(3, sessions[0].GetMaxRwSeqNo());
            UNIT_ASSERT(!sessions[0].GetIsOrphan());

            UNIT_ASSERT_VALUES_EQUAL("session2", sessions[1].GetSessionId());
            UNIT_ASSERT_VALUES_EQUAL("client2", sessions[1].GetClientId());
            UNIT_ASSERT_VALUES_EQUAL(
                "some_state2",
                sessions[1].GetSessionState());
            UNIT_ASSERT_VALUES_EQUAL(4, sessions[1].GetMaxSeqNo());
            UNIT_ASSERT_VALUES_EQUAL(4, sessions[1].GetMaxRwSeqNo());
            UNIT_ASSERT(!sessions[1].GetIsOrphan());
        }

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        // rebooting tablet to destroy the pipe
        tablet.RebootTablet();

        {
            TString buf;
            google::protobuf::util::MessageToJsonString(request, &buf);
            auto jsonResponse = service.ExecuteAction("describesessions", buf);
            NProtoPrivate::TDescribeSessionsResponse response;
            UNIT_ASSERT(google::protobuf::util::JsonStringToMessage(
                jsonResponse->Record.GetOutput(), &response).ok());

            const auto& sessions = response.GetSessions();
            UNIT_ASSERT_VALUES_EQUAL(2, sessions.size());

            UNIT_ASSERT_VALUES_EQUAL("session", sessions[0].GetSessionId());
            UNIT_ASSERT_VALUES_EQUAL("client", sessions[0].GetClientId());
            UNIT_ASSERT_VALUES_EQUAL(
                "some_state",
                sessions[0].GetSessionState());
            UNIT_ASSERT_VALUES_EQUAL(3, sessions[0].GetMaxSeqNo());
            UNIT_ASSERT_VALUES_EQUAL(3, sessions[0].GetMaxRwSeqNo());
            UNIT_ASSERT(sessions[0].GetIsOrphan());

            UNIT_ASSERT_VALUES_EQUAL("session2", sessions[1].GetSessionId());
            UNIT_ASSERT_VALUES_EQUAL("client2", sessions[1].GetClientId());
            UNIT_ASSERT_VALUES_EQUAL(
                "some_state2",
                sessions[1].GetSessionState());
            UNIT_ASSERT_VALUES_EQUAL(4, sessions[1].GetMaxSeqNo());
            UNIT_ASSERT_VALUES_EQUAL(4, sessions[1].GetMaxRwSeqNo());
            UNIT_ASSERT(sessions[1].GetIsOrphan());
        }

        {
            auto response = service.DestroySession(headers1);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
        }

        {
            auto response = service.DestroySession(headers1);
            UNIT_ASSERT_VALUES_EQUAL_C(
                // this request should still reach index tablet which responds
                // with S_OK
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
        }

        {
            auto response = service.DestroySession(headers2);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
        }

        {
            auto response = service.DestroySession(headers2);
            UNIT_ASSERT_VALUES_EQUAL_C(
                // this request should still reach index tablet which responds
                // with S_OK
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
        }
    }

    Y_UNIT_TEST(ShouldValidateBlockSize)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const ui32 blocks = 1024 * 1024;

        service.SendCreateFileStoreRequest("fs", blocks, 0_KB);

        auto response = service.RecvCreateFileStoreResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_ARGUMENT,
            response->GetStatus(),
            response->GetErrorReason());

        service.SendCreateFileStoreRequest("fs", blocks, 2_KB);

        response = service.RecvCreateFileStoreResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_ARGUMENT,
            response->GetStatus(),
            response->GetErrorReason());

        service.SendCreateFileStoreRequest("fs", blocks, 256_KB);

        response = service.RecvCreateFileStoreResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_ARGUMENT,
            response->GetStatus(),
            response->GetErrorReason());

        service.SendCreateFileStoreRequest("fs", blocks, 132_KB);

        response = service.RecvCreateFileStoreResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_ARGUMENT,
            response->GetStatus(),
            response->GetErrorReason());

        service.SendCreateFileStoreRequest("fs", blocks, 12_KB);

        response = service.RecvCreateFileStoreResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_ARGUMENT,
            response->GetStatus(),
            response->GetErrorReason());

        service.SendCreateFileStoreRequest("fs", blocks, 128_KB);

        response = service.RecvCreateFileStoreResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            response->GetErrorReason());
    }

    Y_UNIT_TEST(ShouldProperlyProcessSlowPipeCreation)
    {
        NProto::TStorageConfig config;
        config.SetIdleSessionTimeout(5'000); // 5s
        TTestEnv env({}, config);

        ui32 nodeIdx = env.AddDynamicNode();

        auto& runtime = env.GetRuntime();

        // enabling scheduling for all actors
        runtime.SetRegistrationObserverFunc(
            [] (auto& runtime, const auto& parentId, const auto& actorId) {
                Y_UNUSED(parentId);
                runtime.EnableScheduleForActor(actorId);
            });

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1000);

        THeaders headers = {"test", "client", "", 0};

        // delaying pipe creation response
        ui64 tabletId = -1;
        bool caughtClientConnected = false;
        runtime.SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) mutable {
            switch (event->GetTypeRewrite()) {
                case TEvSSProxy::EvDescribeFileStoreResponse: {
                    const auto* msg = event->Get<TEvSSProxy::TEvDescribeFileStoreResponse>();
                    const auto& desc = msg->PathDescription.GetFileStoreDescription();
                    tabletId = desc.GetIndexTabletId();

                    return TTestActorRuntime::EEventAction::PROCESS;
                }
                case TEvTabletPipe::EvClientConnected: {
                    const auto* msg = event->Get<TEvTabletPipe::TEvClientConnected>();
                    if (msg->TabletId == tabletId) {
                        if (!caughtClientConnected) {
                            runtime.Schedule(event, TDuration::Seconds(10), nodeIdx);
                            caughtClientConnected = true;
                            return TTestActorRuntime::EEventAction::DROP;
                        }
                    }

                    break;
                }
            }

            return TTestActorRuntime::DefaultObserverFunc(event);
        });

        // creating session
        service.SendCreateSessionRequest(headers);
        auto response = service.RecvCreateSessionResponse();
        headers.SessionId = response->Record.GetSession().GetSessionId();
        // immediately pinging session to signal that it's not idle
        service.PingSession(headers);

        // just checking that we observed the events that we are expecting
        UNIT_ASSERT_VALUES_UNEQUAL(-1llu, tabletId);
        UNIT_ASSERT(caughtClientConnected);

        // no need to intercept those events anymore
        runtime.SetObserverFunc(TTestActorRuntime::DefaultObserverFunc);

        bool pipeRestored = false;
        runtime.SetEventFilter(
            [&] (TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvTabletPipe::EvClientConnected: {
                        const auto* msg =
                            event->Get<TEvTabletPipe::TEvClientConnected>();
                        if (msg->TabletId == tabletId) {
                            pipeRestored = true;
                        }

                        break;
                    }
                }

                return false;
            });

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId);
        // rebooting tablet to destroy the pipe
        tablet.RebootTablet();

        // checking that pipe was reestablished successfully
        UNIT_ASSERT(pipeRestored);

        service.DestroySession(headers);
    }

    Y_UNIT_TEST(ShouldProperlyProcessSlowSessionCreation)
    {
        NProto::TStorageConfig config;
        config.SetIdleSessionTimeout(5'000); // 5s
        TTestEnv env({}, config);

        ui32 nodeIdx = env.AddDynamicNode();

        auto& runtime = env.GetRuntime();

        // enabling scheduling for all actors
        runtime.SetRegistrationObserverFunc(
            [] (auto& runtime, const auto& parentId, const auto& actorId) {
                Y_UNUSED(parentId);
                runtime.EnableScheduleForActor(actorId);
            });

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1000);

        THeaders headers = {"test", "client", "", 0};

        // delaying session creation response
        bool rescheduled = false;
        ui32 createSessionResponses = 0;
        TActorId createSessionActor;

        runtime.SetEventFilter(
            [&] (TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvSSProxy::EvDescribeFileStoreResponse: {
                        createSessionActor = event->Recipient;

                        break;
                    }
                    case TEvIndexTablet::EvCreateSessionInternalResponse: {
                        ++createSessionResponses;

                        if (!rescheduled) {
                            runtime.Schedule(event, TDuration::Seconds(10), nodeIdx);
                            rescheduled = true;
                            return true;
                        }

                        break;
                    }
                }

                return false;
            });

        // creating session
        service.SendCreateSessionRequest(headers);
        auto response = service.RecvCreateSessionResponse();
        headers.SessionId = response->Record.GetSession().GetSessionId();
        // immediately pinging session to signal that it's not idle
        service.PingSession(headers);

        // just checking that we observed the events that we are expecting
        UNIT_ASSERT(rescheduled);
        UNIT_ASSERT_VALUES_EQUAL(1, createSessionResponses);

        // can't call RebootTablet here because it resets our registration
        // observer and thus disables wakeup event scheduling
        auto msg = std::make_unique<TEvTabletPipe::TEvClientDestroyed>(
            static_cast<ui64>(0),
            TActorId(),
            TActorId());

        runtime.Send(
            new IEventHandle(
                createSessionActor,
                runtime.AllocateEdgeActor(nodeIdx),
                msg.release(),
                0, // flags
                0),
            nodeIdx);

        runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));

        // checking that session was recreated
        UNIT_ASSERT_VALUES_EQUAL(2, createSessionResponses);

        service.DestroySession(headers);
    }

    Y_UNIT_TEST(UnsuccessfulSessionActorShouldStopWorking)
    {
        NProto::TStorageConfig config;
        config.SetIdleSessionTimeout(5'000); // 5s
        TTestEnv env({}, config);

        ui32 nodeIdx = env.AddDynamicNode();

        auto& runtime = env.GetRuntime();

        // enabling scheduling for all actors
        runtime.SetRegistrationObserverFunc(
            [] (auto& runtime, const auto& parentId, const auto& actorId) {
                Y_UNUSED(parentId);
                runtime.EnableScheduleForActor(actorId);
            });

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1000);

        THeaders headers = {"test", "client", "", 0};

        ui32 sessionCreated = 0;
        bool rescheduled = false;

        runtime.SetEventFilter(
            [&] (TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) {
            switch (event->GetTypeRewrite()) {
                case TEvIndexTablet::EvCreateSessionInternalResponse: {
                    if (!rescheduled) {
                        auto* msg = event->Get<
                            TEvIndexTablet::TEvCreateSessionInternalResponse>();
                        *msg->Record.MutableError() = MakeError(E_TIMEOUT, "timeout");

                        runtime.Schedule(event, TDuration::Seconds(10), nodeIdx);
                        rescheduled = true;
                        return true;
                    }

                    break;
                }

                case TEvServicePrivate::EvSessionCreated: {
                    ++sessionCreated;

                    break;
                }
            }

            return false;
        });

        // creating session
        service.SendCreateSessionRequest(headers);
        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));
        UNIT_ASSERT(rescheduled);
        runtime.AdvanceCurrentTime(TDuration::Seconds(5));
        auto response = service.RecvCreateSessionResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_TIMEOUT,
            response->GetStatus(),
            response->GetErrorReason());

        runtime.AdvanceCurrentTime(TDuration::Seconds(5));
        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));

        // we should have observed exactly 1 CreateSessionResponse
        // if we observe more than 1 it means that our CreateSessionActor
        // remained active after the first failure
        UNIT_ASSERT_VALUES_EQUAL(1, sessionCreated);

        // this time session creation should be successful
        service.SendCreateSessionRequest(headers);
        response = service.RecvCreateSessionResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            response->GetErrorReason());

        UNIT_ASSERT_VALUES_EQUAL(2, sessionCreated);
    }

    Y_UNIT_TEST(ShouldFillOriginFqdnWhenCreatingSession)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1000);

        auto& runtime = env.GetRuntime();
        runtime.SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) mutable {
            switch (event->GetTypeRewrite()) {
                case TEvIndexTablet::EvCreateSessionInternalRequest: {
                    const auto* msg = event->Get<
                        TEvIndexTablet::TEvCreateSessionInternalRequest>();
                    UNIT_ASSERT_VALUES_UNEQUAL("", GetOriginFqdn(msg->Record));
                    break;
                }
            }

            return TTestActorRuntime::DefaultObserverFunc(event);
        });

        THeaders headers = {"test", "client", "", 0};
        service.CreateSession(headers);
    }

    void CheckTwoStageReads(
        NProto::EStorageMediaKind mediaKind,
        bool disableForHdd,
        const NProto::TStorageConfig& storageConfig)
    {
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(fs, 1000, DefaultBlockSize, mediaKind);

        {
            NProto::TStorageConfig newConfig;
            newConfig.SetTwoStageReadEnabled(true);
            newConfig.SetTwoStageReadDisabledForHDD(disableForHdd);
            const auto response =
                ExecuteChangeStorageConfig(std::move(newConfig), service);
            UNIT_ASSERT_VALUES_EQUAL(
                true,
                response.GetStorageConfig().GetTwoStageReadEnabled());
            UNIT_ASSERT_VALUES_EQUAL(
                disableForHdd,
                response.GetStorageConfig().GetTwoStageReadDisabledForHDD());

            TDispatchOptions options;
            env.GetRuntime().DispatchEvents(options, TDuration::Seconds(1));
        }

        auto headers = service.InitSession(fs, "client");

        ui64 nodeId =
            service
                .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
                ->Record.GetNode()
                .GetId();

        ui64 handle =
            service
                .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
                ->Record.GetHandle();

        // fresh bytes
        auto data = TString(100, 'x') + TString(200, 'y') + TString(300, 'z');
        service.WriteData(headers, fs, nodeId, handle, 0, data);
        auto readDataResult =
            service.ReadData(headers, fs, nodeId, handle, 0, data.size());
        UNIT_ASSERT_VALUES_EQUAL(data, readDataResult->Record.GetBuffer());

        // fresh blocks - adding multiple adjacent blocks is important here to
        // catch some subtle bugs
        data = TString(8_KB, 'a');
        service.WriteData(headers, fs, nodeId, handle, 0, data);
        readDataResult =
            service.ReadData(headers, fs, nodeId, handle, 0, data.size());
        UNIT_ASSERT_VALUES_EQUAL(data, readDataResult->Record.GetBuffer());

        // blobs
        data = TString(1_MB, 'b');
        service.WriteData(headers, fs, nodeId, handle, 0, data);
        readDataResult =
            service.ReadData(headers, fs, nodeId, handle, 0, data.size());
        UNIT_ASSERT_VALUES_EQUAL(data, readDataResult->Record.GetBuffer());

        readDataResult = service.ReadData(
            headers,
            fs,
            nodeId,
            handle,
            DefaultBlockSize,
            data.size() - DefaultBlockSize);
        UNIT_ASSERT_VALUES_EQUAL(
            data.substr(DefaultBlockSize),
            readDataResult->Record.GetBuffer());

        // mix
        auto patch = TString(4_KB, 'c');
        const ui32 patchOffset = 20_KB;
        service.WriteData(headers, fs, nodeId, handle, patchOffset, patch);
        readDataResult =
            service.ReadData(headers, fs, nodeId, handle, 0, data.size());
        memcpy(data.begin() + patchOffset, patch.data(), patch.size());
        UNIT_ASSERT_VALUES_EQUAL(data, readDataResult->Record.GetBuffer());

        auto counters = env.GetCounters()
            ->FindSubgroup("component", "service_fs")
            ->FindSubgroup("host", "cluster")
            ->FindSubgroup("filesystem", fs)
            ->FindSubgroup("client", "client")
            ->FindSubgroup("cloud", "test_cloud")
            ->FindSubgroup("folder", "test_folder");
        {
            auto subgroup = counters->FindSubgroup("request", "DescribeData");
            UNIT_ASSERT(subgroup);
            UNIT_ASSERT_VALUES_EQUAL(
                5,
                subgroup->GetCounter("Count")->GetAtomic());
        }
        {
            auto subgroup = counters->FindSubgroup("request", "ReadData");
            UNIT_ASSERT(subgroup);
            UNIT_ASSERT_VALUES_EQUAL(
                5,
                subgroup->GetCounter("Count")->GetAtomic());
        }
        {
            auto subgroup = counters->FindSubgroup("request", "ReadBlob");
            UNIT_ASSERT(subgroup);
            // Read is performed thrice
            UNIT_ASSERT_VALUES_EQUAL(
                3,
                subgroup->GetCounter("Count")->GetAtomic());
        }
    }

    PARAMETRIZED_TEST(ShouldPerformTwoStageReadsHdd)
    {
        CheckTwoStageReads(
            NProto::STORAGE_MEDIA_HDD,
            false /* disableForHdd */,
            storageConfig);
    }

    PARAMETRIZED_TEST(ShouldPerformTwoStageReadsHybrid)
    {
        CheckTwoStageReads(
            NProto::STORAGE_MEDIA_HYBRID,
            false /* disableForHdd */,
            storageConfig);
    }

    PARAMETRIZED_TEST(ShouldPerformTwoStageReadsSsd)
    {
        CheckTwoStageReads(
            NProto::STORAGE_MEDIA_SSD,
            false /* disableForHdd */,
            storageConfig);
    }

    void DoTestShouldUseTwoStageReadThreshold(bool setUpForTablet)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1); // disabling fresh blocks
        if (!setUpForTablet) {
            storageConfig.SetTwoStageReadEnabled(true);
            storageConfig.SetTwoStageReadThreshold(8_KB);
        }

        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(
            fs,
            1000,
            DefaultBlockSize,
            NProto::STORAGE_MEDIA_SSD);

        if (setUpForTablet) {
            NProto::TStorageConfig newConfig;
            newConfig.SetTwoStageReadEnabled(true);
            newConfig.SetTwoStageReadThreshold(8_KB);
            const auto response =
                ExecuteChangeStorageConfig(std::move(newConfig), service);
            UNIT_ASSERT_VALUES_EQUAL(
                true,
                response.GetStorageConfig().GetTwoStageReadEnabled());
            UNIT_ASSERT_VALUES_EQUAL(
                8_KB,
                response.GetStorageConfig().GetTwoStageReadThreshold());

            TDispatchOptions options;
            env.GetRuntime().DispatchEvents(options, TDuration::Seconds(1));
        }

        auto headers = service.InitSession(fs, "client");

        ui64 nodeId =
            service
                .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
                ->Record.GetNode()
                .GetId();

        ui64 handle =
            service
                .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
                ->Record.GetHandle();

        // small write
        auto data = TString(4_KB, 'a');
        service.WriteData(headers, fs, nodeId, handle, 0, data);
        auto readDataResult =
            service.ReadData(headers, fs, nodeId, handle, 0, data.size());
        UNIT_ASSERT_VALUES_EQUAL(data, readDataResult->Record.GetBuffer());

        // larger write
        data = TString(8_KB, 'b');
        service.WriteData(headers, fs, nodeId, handle, 0, data);
        readDataResult =
            service.ReadData(headers, fs, nodeId, handle, 0, data.size());
        UNIT_ASSERT_VALUES_EQUAL(data, readDataResult->Record.GetBuffer());

        auto counters = env.GetCounters()
            ->FindSubgroup("component", "service_fs")
            ->FindSubgroup("host", "cluster")
            ->FindSubgroup("filesystem", fs)
            ->FindSubgroup("client", "client")
            ->FindSubgroup("cloud", "test_cloud")
            ->FindSubgroup("folder", "test_folder");
        {
            auto subgroup = counters->FindSubgroup("request", "DescribeData");
            UNIT_ASSERT(subgroup);
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                subgroup->GetCounter("Count")->GetAtomic());
        }
        {
            auto subgroup = counters->FindSubgroup("request", "ReadData");
            UNIT_ASSERT(subgroup);
            UNIT_ASSERT_VALUES_EQUAL(
                2,
                subgroup->GetCounter("Count")->GetAtomic());
        }
        {
            auto subgroup = counters->FindSubgroup("request", "ReadBlob");
            UNIT_ASSERT(subgroup);
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                subgroup->GetCounter("Count")->GetAtomic());
        }
    }

    Y_UNIT_TEST(ShouldUseGlobalTwoStageReadThreshold)
    {
        DoTestShouldUseTwoStageReadThreshold(false /* setUpForTablet */);
    }

    Y_UNIT_TEST(ShouldUseTabletLevelTwoStageReadThreshold)
    {
        DoTestShouldUseTwoStageReadThreshold(true /* setUpForTablet */);
    }

    Y_UNIT_TEST(ShouldUseTwoStageReadForSmallRequestsIfTabletIsOverloaded)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1); // disabling fresh blocks
        storageConfig.SetTwoStageReadEnabled(true);
        storageConfig.SetTwoStageReadThreshold(8_KB);
        storageConfig.SetCpuLackOverloadThreshold(50);

        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();

        auto systemCounters = env.GetSystemCounters();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(
            fs,
            1000,
            DefaultBlockSize,
            NProto::STORAGE_MEDIA_SSD);

        auto headers = service.InitSession(fs, "client");

        ui64 nodeId =
            service
                .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
                ->Record.GetNode()
                .GetId();

        ui64 handle =
            service
                .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
                ->Record.GetHandle();

        auto data = TString(4_KB, 'a');
        service.WriteData(headers, fs, nodeId, handle, 0, data);

        //
        // Small read => no two-stage-read.
        //

        auto readDataResult =
            service.ReadData(headers, fs, nodeId, handle, 0, data.size());
        UNIT_ASSERT_VALUES_EQUAL(data, readDataResult->Record.GetBuffer());

        auto counters = env.GetCounters()
            ->FindSubgroup("component", "service_fs")
            ->FindSubgroup("host", "cluster")
            ->FindSubgroup("filesystem", fs)
            ->FindSubgroup("client", "client")
            ->FindSubgroup("cloud", "test_cloud")
            ->FindSubgroup("folder", "test_folder");
        {
            auto subgroup = counters->FindSubgroup("request", "DescribeData");
            UNIT_ASSERT(subgroup);
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                subgroup->GetCounter("Count")->GetAtomic());
        }
        {
            auto subgroup = counters->FindSubgroup("request", "ReadData");
            UNIT_ASSERT(subgroup);
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                subgroup->GetCounter("Count")->GetAtomic());
        }
        {
            auto subgroup = counters->FindSubgroup("request", "ReadBlob");
            UNIT_ASSERT(subgroup);
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                subgroup->GetCounter("Count")->GetAtomic());
        }

        //
        // Small read but tablet is overloaded => the first request will still
        // use direct read, but the next ones will use two-stage-read.
        //

        systemCounters->CpuLack.store(60);

        const ui32 requestCount = 5;
        for (ui32 i = 0; i < requestCount - 1; ++i) {
            readDataResult =
                service.ReadData(headers, fs, nodeId, handle, 0, data.size());
            UNIT_ASSERT_VALUES_EQUAL(data, readDataResult->Record.GetBuffer());
        }

        {
            auto subgroup = counters->FindSubgroup("request", "DescribeData");
            UNIT_ASSERT(subgroup);
            UNIT_ASSERT_VALUES_EQUAL(
                requestCount - 2,
                subgroup->GetCounter("Count")->GetAtomic());
        }
        {
            auto subgroup = counters->FindSubgroup("request", "ReadData");
            UNIT_ASSERT(subgroup);
            UNIT_ASSERT_VALUES_EQUAL(
                requestCount,
                subgroup->GetCounter("Count")->GetAtomic());
        }
        {
            auto subgroup = counters->FindSubgroup("request", "ReadBlob");
            UNIT_ASSERT(subgroup);
            UNIT_ASSERT_VALUES_EQUAL(
                requestCount - 2,
                subgroup->GetCounter("Count")->GetAtomic());
        }
    }

    PARAMETRIZED_TEST(ShouldReturnDescribeDataError)
    {
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(fs, 1000);

        NProto::TError error;
        error.SetCode(E_REJECTED);
        ui32 describeDataResponses = 0;
        ui32 readDataResponses = 0;

        env.GetRuntime().SetEventFilter([&] (auto& runtime, auto& event) {
            Y_UNUSED(runtime);

            switch (event->GetTypeRewrite()) {
                case TEvIndexTablet::EvDescribeDataResponse: {
                    using TResponse = TEvIndexTablet::TEvDescribeDataResponse;
                    auto* msg = event->template Get<TResponse>();
                    msg->Record.MutableError()->CopyFrom(error);
                    ++describeDataResponses;
                    return false;
                }

                case TEvService::EvReadDataResponse: {
                    ++readDataResponses;
                    return false;
                }
            }

            return false;
        });

        {
            NProto::TStorageConfig newConfig;
            newConfig.SetTwoStageReadEnabled(true);
            const auto response =
                ExecuteChangeStorageConfig(std::move(newConfig), service);
            UNIT_ASSERT_VALUES_EQUAL(
                response.GetStorageConfig().GetTwoStageReadEnabled(),
                true);
            TDispatchOptions options;
            env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));
        }

        auto headers = service.InitSession(fs, "client");

        ui64 nodeId =
            service
                .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
                ->Record.GetNode()
                .GetId();

        ui64 handle =
            service
                .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
                ->Record.GetHandle();

        TString data(4_KB, 'A');
        service.WriteData(headers, fs, nodeId, handle, 0, data);
        auto readDataResult = service.SendAndRecvReadData(
            headers,
            fs,
            nodeId,
            handle,
            0,
            data.size());
        UNIT_ASSERT_VALUES_EQUAL(
            error.GetCode(),
            readDataResult->GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(2, describeDataResponses);
        UNIT_ASSERT_VALUES_EQUAL(1, readDataResponses);
    }

    PARAMETRIZED_TEST(ShouldFallbackToReadDataIfEvGetFails)
    {
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(fs, 1000);

        ui32 evGets = 0;
        ui32 describeDataResponses = 0;
        ui32 readDataResponses = 0;

        env.GetRuntime().SetEventFilter([&] (auto& runtime, auto& event) {
            Y_UNUSED(runtime);

            switch (event->GetTypeRewrite()) {
                case TEvBlobStorage::EvGetResult: {
                    using TResponse = TEvBlobStorage::TEvGetResult;
                    auto* msg = event->template Get<TResponse>();
                    ui32 bytes = 0;
                    for (size_t i = 0; i < msg->ResponseSz; ++i) {
                        const auto& response = msg->Responses[i];
                        bytes += response.Buffer.GetSize();
                    }
                    if (bytes == 256_KB) {
                        if (evGets == 0) {
                            msg->Status = NKikimrProto::ERROR;
                        }
                        ++evGets;
                    }
                    return false;
                }

                case TEvIndexTablet::EvDescribeDataResponse: {
                    ++describeDataResponses;
                    return false;
                }

                case TEvService::EvReadDataResponse: {
                    ++readDataResponses;
                    return false;
                }
            }

            return false;
        });

        {
            NProto::TStorageConfig newConfig;
            newConfig.SetTwoStageReadEnabled(true);
            const auto response =
                ExecuteChangeStorageConfig(std::move(newConfig), service);
            UNIT_ASSERT_VALUES_EQUAL(
                response.GetStorageConfig().GetTwoStageReadEnabled(),
                true);
            TDispatchOptions options;
            env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));
        }

        auto headers = service.InitSession(fs, "client");

        ui64 nodeId =
            service
                .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
                ->Record.GetNode()
                .GetId();

        ui64 handle =
            service
                .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
                ->Record.GetHandle();

        TString data(1_MB, 'A');
        service.WriteData(headers, fs, nodeId, handle, 0, data);
        auto readDataResult =
            service.ReadData(headers, fs, nodeId, handle, 0, data.size());
        UNIT_ASSERT_VALUES_EQUAL(readDataResult->Record.GetBuffer(), data);
        UNIT_ASSERT_VALUES_EQUAL(2, describeDataResponses);
        UNIT_ASSERT_VALUES_EQUAL(8, evGets);

        // 3 responses:
        // 1. TIndexTabletActor -> TIndexTabletProxyActor
        // 2. TIndexTabletProxyActor -> TReadDataActor
        // 3. TReadDataActor -> TServiceClient
        UNIT_ASSERT_VALUES_EQUAL(3, readDataResponses);

        auto counters = env.GetCounters()
                            ->FindSubgroup("component", "service_fs")
                            ->FindSubgroup("host", "cluster")
                            ->FindSubgroup("filesystem", fs)
                            ->FindSubgroup("client", "client")
                            ->FindSubgroup("cloud", "test_cloud")
                            ->FindSubgroup("folder", "test_folder")
                            ->FindSubgroup("request", "ReadBlob");
        UNIT_ASSERT(counters);
        UNIT_ASSERT_VALUES_EQUAL(0, counters->GetCounter("InProgress")->GetAtomic());
    }

    Y_UNIT_TEST(ShouldReassignTablet)
    {
        NProto::TStorageConfig config;
        config.SetCompactionThreshold(1000);
        // At least three groups are required, because in the worst case two
        // different channels may use two different groups
        TTestEnv env({.Groups = 3}, config);

        auto& runtime = env.GetRuntime();

        ui32 nodeIdx = env.AddDynamicNode();

        ui64 tabletId = 0;
        runtime.SetEventFilter(
            [&] (TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) {
            switch (event->GetTypeRewrite()) {
                case TEvSSProxy::EvDescribeFileStoreResponse: {
                    const auto* msg =
                        event->Get<TEvSSProxy::TEvDescribeFileStoreResponse>();
                    const auto& desc =
                        msg->PathDescription.GetFileStoreDescription();
                    tabletId = desc.GetIndexTabletId();
                    break;
                }
            }

            return false;
        });

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1000);

        auto headers = service.InitSession("test", "client");
        UNIT_ASSERT(headers.SessionId);
        UNIT_ASSERT(tabletId);

        // The first part of the test: select groups for reassignment,
        // emulating a high occupancy scenario - since Hive only allows
        // reassignment to less occupied groups

        TVector<ui32> channelsToReassign = {1, 4};
        TVector<ui32> groupsToReassign;

        auto storageInfo = GetTabletStorageInfo(runtime, tabletId, nodeIdx);
        UNIT_ASSERT(storageInfo->Channels.size() > channelsToReassign.size());

        // Find which groups correspond to the channels being reassigned
        for (size_t idx = 0; idx < storageInfo->Channels.size(); idx++) {
            const auto& channel = storageInfo->Channels[idx];

            auto it = Find(channelsToReassign, idx);
            if (it != channelsToReassign.end()) {
                UNIT_ASSERT_VALUES_EQUAL(1, channel.History.size());
                const auto groupId = channel.History.back().GroupID;
                groupsToReassign.push_back(groupId);
            }
        }

        ui32 selectGroupsHappened = 0;
        ui64 reassignedTabletId = 0;
        TVector<ui32> reassignedChannels;

        runtime.SetEventFilter([&] (auto&, TAutoPtr<IEventHandle>& event) {
            switch (event->GetTypeRewrite()) {
                case TEvBlobStorage::EvControllerSelectGroupsResult: {
                    selectGroupsHappened++;

                    auto* msg = event->Get<
                        TEvBlobStorage::TEvControllerSelectGroupsResult>();
                    auto& record = msg->Record;
                    for (auto& matchingGroups: *record.MutableMatchingGroups()) {
                        for (auto& group: *matchingGroups.MutableGroups()) {
                            auto it = FindIf(
                                groupsToReassign,
                                [=](ui32 groupId) {
                                    return groupId == group.GetGroupID();
                                });
                            if (it != groupsToReassign.end()) {
                                // Set a large occupancy to make reassignment from
                                // this group possible
                                group.MutableCurrentResources()->SetOccupancy(
                                    0.7);
                            }
                        }
                    }
                    break;
                }

                case TEvHive::EvReassignTablet: {
                    const auto* msg =
                        event->Get<NKikimr::TEvHive::TEvReassignTablet>();
                    reassignedTabletId = msg->Record.GetTabletID();
                    reassignedChannels = {
                        msg->Record.GetChannels().begin(),
                        msg->Record.GetChannels().end()};
                    break;
                }
            }

            return false;
        });

        env.RebootHive();
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(1, selectGroupsHappened);

        {
            NProtoPrivate::TReassignTabletRequest request;
            request.SetTabletId(tabletId);
            for (auto channel: channelsToReassign) {
                request.AddChannels(channel);
            }

            TString buf;
            google::protobuf::util::MessageToJsonString(request, &buf);
            auto jsonResponse = service.ExecuteAction("reassigntablet", buf);
            NProtoPrivate::TReassignTabletResponse response;
            UNIT_ASSERT(google::protobuf::util::JsonStringToMessage(
                jsonResponse->Record.GetOutput(), &response).ok());
        }

        UNIT_ASSERT_VALUES_EQUAL(tabletId, reassignedTabletId);
        UNIT_ASSERT_VALUES_EQUAL(channelsToReassign, reassignedChannels);

        ui32 reassignedToGroupId = 0;

        storageInfo = GetTabletStorageInfo(runtime, tabletId, nodeIdx);
        UNIT_ASSERT(storageInfo->Channels.size() > reassignedChannels.size());

        // Ensure that the reassign did happen
        for (size_t idx = 0; idx < reassignedChannels.size(); idx++) {
            const auto& channel = storageInfo->Channels[reassignedChannels[idx]];
            UNIT_ASSERT_VALUES_EQUAL(2, channel.History.size());
            reassignedToGroupId = channel.History.back().GroupID;

            // Validate that the reassigned group is not selected as the target
            // for reassignment
            const auto groupIt = Find(groupsToReassign, reassignedToGroupId);
            UNIT_ASSERT(groupIt == groupsToReassign.end());
        }

        UNIT_ASSERT_VALUES_UNEQUAL(0, reassignedToGroupId);

        // The second part of the test: attempt to reassign a previously
        // reassigned channel and verify that no reassignment occurs

        ui32 reassignedToChannel = reassignedChannels.back();

        {
            NProtoPrivate::TReassignTabletRequest request;
            request.SetTabletId(tabletId);
            request.AddChannels(reassignedToChannel);

            TString buf;
            google::protobuf::util::MessageToJsonString(request, &buf);
            service.SendExecuteActionRequest("reassigntablet", buf);

            TAutoPtr<IEventHandle> handle;
            auto* event =
                runtime.GrabEdgeEvent<TEvService::TEvExecuteActionResponse>(
                    handle,
                    TDuration::Seconds(5));
            // Expect that the reassignment response did not occur
            UNIT_ASSERT(event == nullptr);
        }

        storageInfo = GetTabletStorageInfo(runtime, tabletId, nodeIdx);
        UNIT_ASSERT(storageInfo->Channels.size() > reassignedChannels.size());
        {
            auto channel = storageInfo->Channels[reassignedToChannel];
            // Expect that the group was not reassigned
            UNIT_ASSERT_VALUES_EQUAL(
                reassignedToGroupId,
                channel.History.back().GroupID);
        }
    }

    void CheckThreeStageWrites(
        NProto::EStorageMediaKind kind,
        bool disableForHdd,
        const NProto::TStorageConfig& storageConfig)
    {
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(fs, 1000, DefaultBlockSize, kind);

        {
            NProto::TStorageConfig newConfig;
            newConfig.SetThreeStageWriteEnabled(true);
            newConfig.SetThreeStageWriteThreshold(1);
            newConfig.SetThreeStageWriteDisabledForHDD(disableForHdd);
            const auto response =
                ExecuteChangeStorageConfig(std::move(newConfig), service);
            UNIT_ASSERT_VALUES_EQUAL(
                true,
                response.GetStorageConfig().GetThreeStageWriteEnabled());
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                response.GetStorageConfig().GetThreeStageWriteThreshold());
            UNIT_ASSERT_VALUES_EQUAL(
                disableForHdd,
                response.GetStorageConfig().GetThreeStageWriteDisabledForHDD());

            TDispatchOptions options;
            env.GetRuntime().DispatchEvents(options, TDuration::Seconds(1));
        }

        auto headers = service.InitSession(fs, "client");
        ui64 nodeId = service
            .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
            ->Record.GetNode()
            .GetId();
        ui64 handle = service
            .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
            ->Record.GetHandle();

        ui32 putRequestCount = 0;
        TActorId worker;
        env.GetRuntime().SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);
                switch (event->GetTypeRewrite()) {
                    case TEvIndexTablet::EvGenerateBlobIdsRequest: {
                        if (!worker) {
                            worker = event->Sender;
                        }
                        break;
                    }
                    case TEvBlobStorage::EvPut: {
                        if (event->Sender == worker &&
                            event->Recipient.IsService() &&
                            event->Recipient.ServiceId().StartsWith("bsproxy"))
                        {
                            auto* msg =
                                event->template Get<TEvBlobStorage::TEvPut>();
                            UNIT_ASSERT_VALUES_EQUAL(
                                NKikimrBlobStorage::UserData,
                                msg->HandleClass);
                            ++putRequestCount;
                        }
                        break;
                    }
                }
                return false;
            });

        auto& runtime = env.GetRuntime();

        auto validateWriteData =
            [&](ui64 offset, ui64 size, ui32 expectedPutCount)
        {
            auto data = GenerateValidateData(size);

            service.WriteData(headers, fs, nodeId, handle, offset, data);
            auto readDataResult =
                service
                    .ReadData(headers, fs, nodeId, handle, offset, data.size());
            // clang-format off
            UNIT_ASSERT_VALUES_EQUAL(data, readDataResult->Record.GetBuffer());
            UNIT_ASSERT_VALUES_EQUAL(2, runtime.GetCounter(TEvIndexTablet::EvGenerateBlobIdsRequest));
            UNIT_ASSERT_VALUES_EQUAL(2, runtime.GetCounter(TEvIndexTablet::EvAddDataRequest));
            UNIT_ASSERT_VALUES_EQUAL(1, runtime.GetCounter(TEvIndexTabletPrivate::EvAddBlobRequest));
            UNIT_ASSERT_VALUES_EQUAL(0, runtime.GetCounter(TEvIndexTabletPrivate::EvWriteBlobRequest));
            UNIT_ASSERT_VALUES_EQUAL(0, runtime.GetCounter(TEvService::EvWriteDataResponse));
            UNIT_ASSERT_VALUES_EQUAL(expectedPutCount, putRequestCount);
            // clang-format on
            runtime.ClearCounters();
            putRequestCount = 0;
            worker = TActorId();
        };

        validateWriteData(0, DefaultBlockSize, 1);
        validateWriteData(DefaultBlockSize, DefaultBlockSize, 1);
        validateWriteData(0, DefaultBlockSize * BlockGroupSize, 1);
        validateWriteData(0, DefaultBlockSize * BlockGroupSize * 2, 2);
        validateWriteData(
            DefaultBlockSize,
            DefaultBlockSize * BlockGroupSize * 10,
            11);
        validateWriteData(0, DefaultBlockSize * BlockGroupSize * 3, 3);
        // Currently the data is written from 0th to (1 + BlockGroupSize * 10) = 641th block
        // Therefore, the next write should fail
        auto stat =
            service.GetNodeAttr(headers, fs, RootNodeId, "file")->Record.GetNode();
        UNIT_ASSERT_VALUES_EQUAL(641 * DefaultBlockSize, stat.GetSize());

        auto data =
            GenerateValidateData(DefaultBlockSize * 360);

        auto response =
            service.AssertWriteDataFailed(headers, fs, nodeId, handle, DefaultBlockSize * 641, data);
        auto error = STATUS_FROM_CODE(response->GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL((ui32)NProto::E_FS_NOSPC, error);

        auto counters = env.GetCounters()
            ->FindSubgroup("component", "service_fs")
            ->FindSubgroup("host", "cluster")
            ->FindSubgroup("filesystem", fs)
            ->FindSubgroup("client", "client")
            ->FindSubgroup("cloud", "test_cloud")
            ->FindSubgroup("folder", "test_folder");
        {
            auto subgroup = counters->FindSubgroup("request", "GenerateBlobIds");
            UNIT_ASSERT(subgroup);
            UNIT_ASSERT_VALUES_EQUAL(
                7,
                subgroup->GetCounter("Count")->GetAtomic());
        }
        {
            auto subgroup = counters->FindSubgroup("request", "AddData");
            UNIT_ASSERT(subgroup);
            // Out of 7 writes, only the last one must have failed
            UNIT_ASSERT_VALUES_EQUAL(
                6,
                subgroup->GetCounter("Count")->GetAtomic());
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                subgroup->GetCounter("Errors")->GetAtomic());
        }
        {
            auto subgroup = counters->FindSubgroup("request", "WriteData");
            UNIT_ASSERT(subgroup);
            UNIT_ASSERT_VALUES_EQUAL(
                7,
                subgroup->GetCounter("Count")->GetAtomic());
        }
        {
            auto subgroup = counters->FindSubgroup("request", "WriteBlob");
            UNIT_ASSERT(subgroup);
            // Total number of put requests should have been 1 + 1 + 1 + 2 + 11
            // + 3 + ceil(360 / 64) = 25
            UNIT_ASSERT_VALUES_EQUAL(
                25,
                subgroup->GetCounter("Count")->GetAtomic());
        }
    }

    PARAMETRIZED_TEST(ShouldUpdateTimestampsUponThreeStageWrite)
    {
        storageConfig.SetThreeStageWriteEnabled(true);
        storageConfig.SetThreeStageWriteThreshold(1);
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(fs, 1000);

        auto headers = service.InitSession(fs, "client");
        ui64 nodeId = service
            .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
            ->Record.GetNode()
            .GetId();
        ui64 handle = service
            .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
            ->Record.GetHandle();

        const ui64 size = DefaultBlockSize * BlockGroupSize;
        const ui64 oldTime = 1;
        const auto resetTimes = TSetNodeAttrArgs(nodeId)
            .SetMTime(oldTime)
            .SetCTime(oldTime);
        const auto data = GenerateValidateData(size);

        auto getAttrs = [&]
        {
            return service.GetNodeAttr(headers, fs, RootNodeId, "file")
                ->Record.GetNode();
        };

        // in-place overwrite: both mtime and ctime change
        service.SetNodeAttr(headers, fs, nodeId, size);
        service.SetNodeAttr(headers, fs, resetTimes);
        service.WriteData(headers, fs, nodeId, handle, 0, data);

        auto& runtime = env.GetRuntime();
        UNIT_ASSERT(runtime.GetCounter(TEvIndexTablet::EvAddDataRequest));

        auto attrs = getAttrs();
        UNIT_ASSERT_VALUES_EQUAL(size, attrs.GetSize());
        UNIT_ASSERT_GT(attrs.GetMTime(), oldTime);
        UNIT_ASSERT_GT(attrs.GetCTime(), oldTime);

        // the file grows: both mtime and ctime change
        service.SetNodeAttr(headers, fs, resetTimes);
        service.WriteData(headers, fs, nodeId, handle, size, data);

        attrs = getAttrs();
        UNIT_ASSERT_VALUES_EQUAL(2 * size, attrs.GetSize());
        UNIT_ASSERT_GT(attrs.GetMTime(), oldTime);
        UNIT_ASSERT_GT(attrs.GetCTime(), oldTime);
    }

    PARAMETRIZED_TEST(ShouldPerformThreeStageWritesHdd)
    {
        CheckThreeStageWrites(
            NProto::STORAGE_MEDIA_HDD,
            false,
            storageConfig);
    }

    PARAMETRIZED_TEST(ShouldPerformThreeStageWritesSsd)
    {
        CheckThreeStageWrites(
            NProto::STORAGE_MEDIA_SSD,
            false,
            storageConfig);
    }

    PARAMETRIZED_TEST(ShouldPerformThreeStageWritesHybrid)
    {
        CheckThreeStageWrites(
            NProto::STORAGE_MEDIA_HYBRID,
            false,
            storageConfig);
    }

    PARAMETRIZED_TEST(ShouldNotUseThreeStageWriteForSmallOrUnalignedRequests)
    {
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(fs, 1000);

        {
            NProto::TStorageConfig newConfig;
            newConfig.SetThreeStageWriteEnabled(true);
            const auto response =
                ExecuteChangeStorageConfig(std::move(newConfig), service);
            UNIT_ASSERT_VALUES_EQUAL(
                response.GetStorageConfig().GetThreeStageWriteEnabled(),
                true);
            TDispatchOptions options;
            env.GetRuntime().DispatchEvents(options, TDuration::Seconds(1));
        }

        auto headers = service.InitSession(fs, "client");
        ui64 nodeId = service
            .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
            ->Record.GetNode()
            .GetId();
        ui64 handle = service
            .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
            ->Record.GetHandle();

        auto& runtime = env.GetRuntime();

        auto validateWriteData =
            [&](ui64 offset, ui64 size, ui64 expectedFilesize)
        {
            auto data = GenerateValidateData(size);

            service.WriteData(headers, fs, nodeId, handle, offset, data);
            auto readDataResult =
                service
                    .ReadData(headers, fs, nodeId, handle, offset, data.size());
            // clang-format off
            UNIT_ASSERT_VALUES_EQUAL(readDataResult->Record.GetBuffer(), data);
            UNIT_ASSERT_VALUES_EQUAL(0, runtime.GetCounter(TEvIndexTablet::EvGenerateBlobIdsRequest));
            UNIT_ASSERT_VALUES_EQUAL(0, runtime.GetCounter(TEvIndexTablet::EvAddDataRequest));
            UNIT_ASSERT_VALUES_EQUAL(3, runtime.GetCounter(TEvService::EvWriteDataRequest));
            // clang-format on
            runtime.ClearCounters();

            auto stat =
                service.GetNodeAttr(headers, fs, RootNodeId, "file")->Record.GetNode();
            UNIT_ASSERT_VALUES_EQUAL(expectedFilesize, stat.GetSize());
        };

        validateWriteData(0, 4_KB, 4_KB);
        validateWriteData(4_KB, 4_KB, 8_KB);
        validateWriteData(1, 128_KB, 1 + 128_KB);
    }

    PARAMETRIZED_TEST(ShouldUseThreeStageWriteForLargeUnalignedRequestsIfEnabled)
    {
        storageConfig.SetThreeStageWriteEnabled(true);
        storageConfig.SetThreeStageWriteThreshold(4_KB);
        storageConfig.SetUnalignedThreeStageWriteEnabled(true);
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(fs, 1000);

        auto headers = service.InitSession(fs, "client");
        ui64 nodeId = service
            .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
            ->Record.GetNode()
            .GetId();
        ui64 handle = service
            .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
            ->Record.GetHandle();

        NProtoPrivate::TAddDataRequest addData;
        env.GetRuntime().SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);

                switch (event->GetTypeRewrite()) {
                    case TEvIndexTablet::EvAddDataRequest: {
                        addData = event->template Get<
                            TEvIndexTablet::TEvAddDataRequest>()->Record;
                        break;
                    }
                }
                return false;
            });

        auto data = GenerateValidateData(7_KB);
        auto offset = 3_KB;

        service.WriteData(headers, fs, nodeId, handle, offset, data);
        auto readData = service.ReadData(
            headers,
            fs,
            nodeId,
            handle,
            offset,
            data.size())->Record.GetBuffer();
        UNIT_ASSERT_VALUES_EQUAL(data, readData);
        UNIT_ASSERT_VALUES_EQUAL(2, addData.UnalignedDataRangesSize());
        UNIT_ASSERT_VALUES_EQUAL(
            TStringBuf(data).Head(1_KB),
            addData.GetUnalignedDataRanges(0).GetContent());
        UNIT_ASSERT_VALUES_EQUAL(
            TStringBuf(data).Tail(5_KB),
            addData.GetUnalignedDataRanges(1).GetContent());

        auto stat = service.GetNodeAttr(
            headers,
            fs,
            RootNodeId,
            "file")->Record.GetNode();
        UNIT_ASSERT_VALUES_EQUAL(data.size() + offset, stat.GetSize());
    }

    PARAMETRIZED_TEST(ShouldFallbackToWriteIfNoAlignedForAtLeastOneBlock)
    {
        storageConfig.SetThreeStageWriteEnabled(true);
        storageConfig.SetThreeStageWriteThreshold(64_KB);
        storageConfig.SetUnalignedThreeStageWriteEnabled(true);
        const auto profileLog = std::make_shared<TTestProfileLog>();

        TTestEnv env({}, storageConfig, {}, profileLog);

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";

        const ui32 blockSize = 128_KB;
        const ui64 blocksCount = 12;
        service.CreateFileStore(fs, blocksCount, blockSize);

        auto headers = service.InitSession(fs, "client");
        ui64 nodeId =
            service
                .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
                ->Record.GetNode()
                .GetId();
        ui64 handle =
            service
                .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
                ->Record.GetHandle();

        auto& runtime = env.GetRuntime();

        const ui64 offset = 64_KB;

        auto data = GenerateValidateData(blockSize);

        service.WriteData(headers, fs, nodeId, handle, offset, data);
        auto readDataResult =
            service.ReadData(headers, fs, nodeId, handle, offset, data.size());

        UNIT_ASSERT_VALUES_EQUAL(data, readDataResult->Record.GetBuffer());

        UNIT_ASSERT_VALUES_EQUAL(
            2, // 1 from service, 1 from tablet
            profileLog
                ->Requests[static_cast<ui32>(EFileStoreRequest::WriteData)]
                .size());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            profileLog
                ->Requests[static_cast<ui32>(
                    EFileStoreRequest::GenerateBlobIds)]
                .size());

        UNIT_ASSERT_VALUES_EQUAL(
            0,
            runtime.GetCounter(TEvIndexTablet::EvGenerateBlobIdsRequest));
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            runtime.GetCounter(TEvIndexTablet::EvAddDataRequest));
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            runtime.GetCounter(TEvService::EvWriteDataRequest));
        runtime.ClearCounters();
    }

    void CheckGenerateBlobIdsError(
        ui32 errorCode,
        const NProto::TStorageConfig& storageConfig)
    {
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(fs, 1000);

        NProto::TError error;
        error.SetCode(errorCode);

        env.GetRuntime().SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);

                switch (event->GetTypeRewrite()) {
                    case TEvIndexTablet::EvGenerateBlobIdsResponse: {
                        auto* msg = event->template Get<
                            TEvIndexTablet::TEvGenerateBlobIdsResponse>();
                        msg->Record.MutableError()->CopyFrom(error);
                        break;
                    }
                }
                return false;
            });

        {
            NProto::TStorageConfig newConfig;
            newConfig.SetThreeStageWriteEnabled(true);
            const auto response =
                ExecuteChangeStorageConfig(std::move(newConfig), service);
            UNIT_ASSERT_VALUES_EQUAL(
                response.GetStorageConfig().GetThreeStageWriteEnabled(),
                true);
            env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));
        }

        auto headers = service.InitSession(fs, "client");
        ui64 nodeId = service
            .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
            ->Record.GetNode()
            .GetId();
        ui64 handle = service
            .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
            ->Record.GetHandle();

        TString data = GenerateValidateData(256_KB);
        auto writeDataResult = service.SendAndRecvWriteData(
            headers,
            fs,
            nodeId,
            handle,
            0,
            data);
        UNIT_ASSERT_VALUES_EQUAL(
            error.GetCode(),
            writeDataResult->GetError().GetCode());
        auto& runtime = env.GetRuntime();
        // clang-format off
        UNIT_ASSERT_VALUES_EQUAL(2, runtime.GetCounter(TEvIndexTablet::EvGenerateBlobIdsResponse));
        UNIT_ASSERT_VALUES_EQUAL(0, runtime.GetCounter(TEvService::EvWriteDataResponse));
        // clang-format on
        runtime.ClearCounters();
    }

    PARAMETRIZED_TEST(ShouldReturnGenerateBlobIdsError)
    {
        CheckGenerateBlobIdsError(E_REJECTED, storageConfig);
    }

    PARAMETRIZED_TEST(ShouldReturnGenerateBlobIdsOutOfSpaceError)
    {
        CheckGenerateBlobIdsError(E_FS_OUT_OF_SPACE, storageConfig);
    }

    PARAMETRIZED_TEST(ShouldFallbackThreeStageWriteToSimpleWrite)
    {
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(fs, 1000);

        NProto::TError error;
        error.SetCode(E_REJECTED);

        {
            NProto::TStorageConfig newConfig;
            newConfig.SetThreeStageWriteEnabled(true);
            const auto response =
                ExecuteChangeStorageConfig(std::move(newConfig), service);
            UNIT_ASSERT_VALUES_EQUAL(
                response.GetStorageConfig().GetThreeStageWriteEnabled(),
                true);
            env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));
        }

        auto headers = service.InitSession(fs, "client");
        ui64 nodeId = service
            .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
            ->Record.GetNode()
            .GetId();
        ui64 handle = service
            .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
            ->Record.GetHandle();

        auto& runtime = env.GetRuntime();

        // AddDataResponse fails
        env.GetRuntime().SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);

                switch (event->GetTypeRewrite()) {
                    case TEvIndexTablet::EvAddDataResponse: {
                        auto* msg = event->template Get<
                            TEvIndexTablet::TEvAddDataResponse>();
                        msg->Record.MutableError()->CopyFrom(error);
                        break;
                    }
                }
                return false;
            });
        auto data = GenerateValidateData(256_KB);
        service.WriteData(headers, fs, nodeId, handle, 0, data);
        auto readDataResult =
            service.ReadData(headers, fs, nodeId, handle, 0, data.size());
        UNIT_ASSERT_VALUES_EQUAL(readDataResult->Record.GetBuffer(), data);
        // clang-format off
        UNIT_ASSERT_VALUES_EQUAL(2, runtime.GetCounter(TEvIndexTablet::EvAddDataResponse));
        UNIT_ASSERT_VALUES_EQUAL(2, runtime.GetCounter(TEvIndexTablet::EvGenerateBlobIdsResponse));
        UNIT_ASSERT_VALUES_EQUAL(2, runtime.GetCounter(TEvService::EvWriteDataResponse));
        // clang-format on

        // TEvGet fails

        runtime.ClearCounters();

        TActorId worker;
        ui32 evPuts = 0;
        env.GetRuntime().SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);

                switch (event->GetTypeRewrite()) {
                    case TEvIndexTablet::EvGenerateBlobIdsRequest: {
                        if (!worker) {
                            worker = event->Sender;
                        }
                        break;
                    }
                    case TEvBlobStorage::EvPutResult: {
                        auto* msg =
                            event->template Get<TEvBlobStorage::TEvPutResult>();
                        if (event->Recipient == worker) {
                            if (evPuts == 0) {
                                msg->Status = NKikimrProto::ERROR;
                            }
                            ++evPuts;
                        }
                        break;
                    }
                }

                return false;
            });

        data = GenerateValidateData(256_KB);
        service.WriteData(headers, fs, nodeId, handle, 0, data);
        readDataResult =
            service.ReadData(headers, fs, nodeId, handle, 0, data.size());
        UNIT_ASSERT_VALUES_EQUAL(readDataResult->Record.GetBuffer(), data);

        // clang-format off
        UNIT_ASSERT_VALUES_EQUAL(0, runtime.GetCounter(TEvIndexTablet::EvAddDataResponse));
        UNIT_ASSERT_VALUES_EQUAL(2, runtime.GetCounter(TEvIndexTablet::EvGenerateBlobIdsResponse));
        UNIT_ASSERT_VALUES_EQUAL(2, runtime.GetCounter(TEvService::EvWriteDataResponse));
        UNIT_ASSERT_VALUES_EQUAL(1, evPuts);
        // clang-format on

        auto counters = env.GetCounters()
                            ->FindSubgroup("component", "service_fs")
                            ->FindSubgroup("host", "cluster")
                            ->FindSubgroup("filesystem", fs)
                            ->FindSubgroup("client", "client")
                            ->FindSubgroup("cloud", "test_cloud")
                            ->FindSubgroup("folder", "test_folder")
                            ->FindSubgroup("request", "WriteBlob");
        UNIT_ASSERT(counters);
        UNIT_ASSERT_VALUES_EQUAL(0, counters->GetCounter("InProgress")->GetAtomic());
    }

    PARAMETRIZED_TEST(ShouldWriteDataWhenWriteBlobDisabled)
    {
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        const auto kind = NProto::STORAGE_MEDIA_SSD;
        service.CreateFileStore(fs, 1000, DefaultBlockSize, kind);

        {
            NProto::TStorageConfig newConfig;
            newConfig.SetThreeStageWriteEnabled(true);
            newConfig.SetThreeStageWriteThreshold(1);
            newConfig.SetWriteBlobDisabled(true);
            const auto response =
                ExecuteChangeStorageConfig(std::move(newConfig), service);
            UNIT_ASSERT(
                response.GetStorageConfig().GetThreeStageWriteEnabled());
            UNIT_ASSERT(
                response.GetStorageConfig().GetWriteBlobDisabled());

            TDispatchOptions options;
            env.GetRuntime().DispatchEvents(options, TDuration::Seconds(1));
        }

        auto headers = service.InitSession(fs, "client");
        ui64 nodeId = service
            .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
            ->Record.GetNode()
            .GetId();
        ui64 handle = service
            .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
            ->Record.GetHandle();

        TString data = GenerateValidateData(256_KB);
        service.WriteData(headers, fs, nodeId, handle, 0, data);

        auto counters = env.GetCounters()
            ->FindSubgroup("component", "service_fs")
            ->FindSubgroup("host", "cluster")
            ->FindSubgroup("filesystem", fs)
            ->FindSubgroup("client", "client")
            ->FindSubgroup("cloud", "test_cloud")
            ->FindSubgroup("folder", "test_folder");
        {
            auto subgroup = counters->FindSubgroup("request", "AddData");
            UNIT_ASSERT(subgroup);
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                subgroup->GetCounter("Count")->GetAtomic());
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                subgroup->GetCounter("Errors")->GetAtomic());
        }
        {
            auto subgroup = counters->FindSubgroup("request", "WriteData");
            UNIT_ASSERT(subgroup);
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                subgroup->GetCounter("Count")->GetAtomic());
        }
        {
            auto subgroup = counters->FindSubgroup("request", "WriteBlob");
            UNIT_ASSERT(subgroup);
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                subgroup->GetCounter("Count")->GetAtomic());
        }
    }

    PARAMETRIZED_TEST(ShouldCalculateChecksumsForThreeStageAndFallbackWrites)
    {
        storageConfig.SetThreeStageWriteEnabled(true);
        storageConfig.SetThreeStageWriteThreshold(1);
        storageConfig.SetBlockChecksumsInProfileLogEnabled(true);

        const auto profileLog = std::make_shared<TTestProfileLog>();
        TTestEnv env({}, storageConfig, {}, profileLog);

        const ui32 nodeIdx = env.AddDynamicNode();
        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(
            fs,
            1'000,
            DefaultBlockSize,
            NProto::STORAGE_MEDIA_SSD);

        auto headers = service.InitSession(fs, "client");
        const ui64 nodeId =
            service
                .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
                ->Record.GetNode()
                .GetId();
        const ui64 handle =
            service
                .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
                ->Record.GetHandle();

        const auto requestType =
            static_cast<ui32>(EFileStoreRequest::WriteData);
        const auto assertChecksummedWriteRecords = [&](size_t begin)
        {
            const auto& records = profileLog->Requests[requestType];
            for (size_t i = begin; i < records.size(); ++i) {
                const auto& request = records[i].Request;
                UNIT_ASSERT_VALUES_EQUAL(1, request.RangesSize());
                UNIT_ASSERT_VALUES_EQUAL(
                    1,
                    request.GetRanges(0).BlockChecksumsSize());
            }
        };

        // Three-stage path: GenerateBlobIds -> BlobStorage -> AddData.
        const auto data = GenerateValidateData(DefaultBlockSize);
        service.WriteData(headers, fs, nodeId, handle, 0, data);
        auto readDataResult =
            service.ReadData(headers, fs, nodeId, handle, 0, data.size());
        UNIT_ASSERT_VALUES_EQUAL(data, readDataResult->Record.GetBuffer());

        const auto threeStageWriteRecords =
            profileLog->Requests[requestType].size();
        UNIT_ASSERT_VALUES_EQUAL(1, threeStageWriteRecords);
        assertChecksummedWriteRecords(0);

        NProto::TError error;
        error.SetCode(E_REJECTED);
        env.GetRuntime().SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);
                if (event->GetTypeRewrite() ==
                    TEvIndexTablet::EvAddDataResponse)
                {
                    auto* msg = event->template Get<
                        TEvIndexTablet::TEvAddDataResponse>();
                    msg->Record.MutableError()->CopyFrom(error);
                }
                return false;
            });

        // The AddData error switches the actor to regular WriteData.
        service.WriteData(headers, fs, nodeId, handle, DefaultBlockSize, data);
        readDataResult = service.ReadData(
            headers,
            fs,
            nodeId,
            handle,
            DefaultBlockSize,
            data.size());
        UNIT_ASSERT_VALUES_EQUAL(data, readDataResult->Record.GetBuffer());

        const auto fallbackWriteRecords =
            profileLog->Requests[requestType].size();
        // One record is emitted by TWriteDataActor and one by the tablet.
        UNIT_ASSERT_VALUES_EQUAL(
            threeStageWriteRecords + 2,
            fallbackWriteRecords);
        assertChecksummedWriteRecords(threeStageWriteRecords);

        // UpdateStats obtains the value from TInFlightRequestStorage. Both
        // the successful three-stage write and the fallback must have erased
        // their main requests by this point.
        env.GetRuntime().AdvanceCurrentTime(TDuration::Seconds(15));
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));

        auto inFlightRequestCounter =
            env.GetRuntime()
                .GetAppData(nodeIdx)
                .Counters->FindSubgroup("counters", "filestore")
                ->FindSubgroup("component", "service")
                ->GetCounter("InFlightRequestCount", false);
        UNIT_ASSERT_VALUES_EQUAL(0, inFlightRequestCounter->GetAtomic());

        auto completedWithLogData =
            env.GetRuntime()
                .GetAppData(nodeIdx)
                .Counters->FindSubgroup("counters", "filestore")
                ->FindSubgroup("component", "service")
                ->GetCounter("CompletedRequestCountWithLogData", true);
        UNIT_ASSERT_GE(completedWithLogData->GetAtomic(), 2);
    }

    PARAMETRIZED_TEST(ShouldThrottleMultipleStageReadsAndWrites)
    {
        const auto maxBandwidth = 10000;
        storageConfig.SetThrottlingEnabled(true);
        storageConfig.SetThreeStageWriteEnabled(true);
        storageConfig.SetTwoStageReadEnabled(true);
        storageConfig.SetUnalignedThreeStageWriteEnabled(true);
        storageConfig.SetMultipleStageRequestThrottlingEnabled(true);

        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        {
            const auto blockCount = 1'000;
            auto request = service.CreateCreateFileStoreRequest(fs, blockCount);
            {
                auto performanceProfile =
                    request->Record.MutablePerformanceProfile();
                performanceProfile->SetThrottlingEnabled(true);
                performanceProfile->SetMaxWriteBandwidth(maxBandwidth);
                performanceProfile->SetMaxReadBandwidth(maxBandwidth);
                performanceProfile->SetMaxPostponedWeight(1);
                performanceProfile->SetMaxPostponedTime(1);
                performanceProfile->SetMaxPostponedCount(1);
                performanceProfile->SetDefaultPostponedRequestWeight(1);
            }

            service.SendAndRecvCreateFileStore(std::move(request));
        }
        auto headers = service.InitSession(fs, "client");
        ui64 nodeId =
            service
                .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
                ->Record.GetNode()
                .GetId();

        ui64 handle =
            service
                .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
                ->Record.GetHandle();

        auto& runtime = env.GetRuntime();

        size_t throttled = 0;
        auto writeReadData = [&](ui64 offset, ui64 size)
        {
            auto data = GenerateValidateData(size);
            {
                auto response = service.SendAndRecvWriteData(
                    headers,
                    fs,
                    nodeId,
                    handle,
                    offset,
                    data);
                if (response->GetError().GetCode() == E_FS_THROTTLED) {
                    ++throttled;
                }
            }
            {
                auto response = service.SendAndRecvReadData(
                    headers,
                    fs,
                    nodeId,
                    handle,
                    offset,
                    data.size());
                if (response->GetError().GetCode() == E_FS_THROTTLED) {
                    ++throttled;
                }
            }
        };
        constexpr auto size =
            128_MB + 1;   // Config.DefaultThresholds.MaxPostponedWeight
        for (auto i = 0; i < 5; ++i) {
            writeReadData(size * i, size);
        }

        UNIT_ASSERT_VALUES_EQUAL(10, throttled);

        UNIT_ASSERT_VALUES_EQUAL(
            5,
            runtime.GetCounter(TEvService::EvWriteDataRequest));
        UNIT_ASSERT_VALUES_EQUAL(
            10,
            runtime.GetCounter(TEvIndexTablet::EvGenerateBlobIdsRequest));
        UNIT_ASSERT_VALUES_EQUAL(
            5,
            runtime.GetCounter(TEvService::EvReadDataRequest));
        UNIT_ASSERT_VALUES_EQUAL(
            10,
            runtime.GetCounter(TEvIndexTablet::EvDescribeDataRequest));
    }

    PARAMETRIZED_TEST(ShouldSendBSGroupFlagsToTabletViaAddDataRequests)
    {
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(fs, 1000);
        ui64 tabletId = service.GetFileStoreInfo(fs)
            ->Record.GetFileStore()
            .GetMainTabletId();

        {
            NProto::TStorageConfig newConfig;
            newConfig.SetThreeStageWriteEnabled(true);
            const auto response =
                ExecuteChangeStorageConfig(std::move(newConfig), service);
            env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));
        }

        auto headers = service.InitSession(fs, "client");
        ui64 nodeId = service
            .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
            ->Record.GetNode()
            .GetId();
        ui64 handle = service
            .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
            ->Record.GetHandle();

        const auto yellowFlag =
            NKikimrBlobStorage::EStatusFlags::StatusDiskSpaceYellowStop;

        NProtoPrivate::TAddDataRequest addData;
        using TFlags = NKikimr::TStorageStatusFlags;
        const float freeSpaceShare = 0.22;
        env.GetRuntime().SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);

                switch (event->GetTypeRewrite()) {
                    case TEvBlobStorage::EvPutResult: {
                        auto* msg =
                            event->template Get<TEvBlobStorage::TEvPutResult>();
                        if (msg->Id.TabletID() != tabletId || msg->Id.Channel() < 3) {
                            // skip if not a data channel or not fs tablet
                            break;
                        }
                        const_cast<TFlags&>(msg->StatusFlags).Raw |=
                            ui32(yellowFlag);
                        const_cast<float&>(msg->ApproximateFreeSpaceShare) =
                            freeSpaceShare;
                        break;
                    }

                    case TEvIndexTablet::EvAddDataRequest: {
                        addData = event->template Get<
                            TEvIndexTablet::TEvAddDataRequest>()->Record;
                        break;
                    }
                }
                return false;
            });

        TString data = GenerateValidateData(256_KB);
        service.WriteData(headers, fs, nodeId, handle, 0, data);
        UNIT_ASSERT_VALUES_EQUAL(1, addData.BlobIdsSize());
        UNIT_ASSERT_VALUES_EQUAL(1, addData.StorageStatusFlagsSize());
        UNIT_ASSERT(NKikimr::TStorageStatusFlags(
            addData.GetStorageStatusFlags(0)).Check(yellowFlag));
        UNIT_ASSERT_VALUES_EQUAL(1, addData.ApproximateFreeSpaceSharesSize());
        UNIT_ASSERT_VALUES_EQUAL(
            freeSpaceShare,
            addData.GetApproximateFreeSpaceShares(0));
    }

    Y_UNIT_TEST(DestroyFileStoreWithActiveSessionShouldFail)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        const TString fsId = "test";
        const auto initialBlockCount = 1'000;
        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore(fsId, initialBlockCount);

        auto headers = THeaders{fsId, "client", ""};
        auto createSessionResponse = service.CreateSession(headers);
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            createSessionResponse->GetStatus(),
            createSessionResponse->GetErrorReason());
        service.AssertDestroyFileStoreFailed(fsId);

        headers.SessionId =
            createSessionResponse->Record.GetSession().GetSessionId();
        auto destroySessionResponse = service.DestroySession(headers);
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            destroySessionResponse->GetStatus(),
            destroySessionResponse->GetErrorReason());

        auto destroyFileStoreResponse = service.DestroyFileStore(fsId);
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            destroyFileStoreResponse->GetStatus(),
            destroyFileStoreResponse->GetErrorReason());
    }

    Y_UNIT_TEST(
        ShouldDestroyFileStoreAfterTabletRestartAndOrphanSessionsCleanup)
    {
        const auto idleSessionTimeout = TDuration::Hours(1);
        const auto restartTabletUptimeThresholdDuringDestroy =
            idleSessionTimeout;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetIdleSessionTimeout(idleSessionTimeout.MilliSeconds());
        storageConfig.SetRestartTabletUptimeThresholdDuringDestroy(
            restartTabletUptimeThresholdDuringDestroy.MilliSeconds());

        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();

        const TString fsId = "test";
        const ui64 initialBlockCount = 1'000;
        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore(fsId, initialBlockCount);

        auto headers = THeaders{fsId, "client", ""};
        auto createSessionResponse = service.CreateSession(headers);
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            createSessionResponse->GetStatus(),
            createSessionResponse->GetErrorReason());

        auto describeSessions = [&]
        {
            NProtoPrivate::TDescribeSessionsRequest request;
            request.SetFileSystemId(fsId);

            TString buf;
            google::protobuf::util::MessageToJsonString(request, &buf);
            auto jsonResponse = service.ExecuteAction("describesessions", buf);

            NProtoPrivate::TDescribeSessionsResponse response;
            UNIT_ASSERT(
                google::protobuf::util::JsonStringToMessage(
                    jsonResponse->Record.GetOutput(),
                    &response)
                    .ok());
            return response;
        };

        auto& runtime = env.GetRuntime();
        ui64 tabletId = 0;
        ui32 restartTabletRequests = 0;
        ui32 getStorageStatsResponses = 0;
        bool patchedStorageStatsResponse = false;
        bool blockCreateSession = false;
        runtime.SetEventFilter(
            [&](auto&, TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvSSProxy::EvDescribeFileStoreResponse: {
                        using TResponse =
                            TEvSSProxy::TEvDescribeFileStoreResponse;
                        const auto* msg = event->Get<TResponse>();
                        if (!HasError(msg->GetError())) {
                            const auto& desc =
                                msg->PathDescription.GetFileStoreDescription();
                            tabletId = desc.GetIndexTabletId();
                        }
                        break;
                    }
                    case TEvIndexTablet::EvGetStorageStatsResponse: {
                        auto* msg = event->Get<
                            TEvIndexTablet::TEvGetStorageStatsResponse>();
                        if (++getStorageStatsResponses == 1) {
                            msg->Record.SetTabletUptimeMs(
                                (restartTabletUptimeThresholdDuringDestroy +
                                 TDuration::Minutes(1))
                                    .MilliSeconds());
                            patchedStorageStatsResponse = true;
                        }
                        break;
                    }
                    case TEvIndexTablet::EvRestartTabletRequest: {
                        if (event->Recipient ==
                            MakeIndexTabletProxyServiceId()) {
                            ++restartTabletRequests;
                        }
                        break;
                    }
                    case TEvIndexTablet::EvCreateSessionInternalRequest: {
                        if (blockCreateSession) {
                            return true;
                        }
                        break;
                    }
                }

                return false;
            });

        blockCreateSession = true;

        auto destroyFileStoreResponse =
            service.AssertDestroyFileStoreFailed(fsId);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            destroyFileStoreResponse->GetStatus(),
            destroyFileStoreResponse->GetErrorReason());

        UNIT_ASSERT(patchedStorageStatsResponse);
        UNIT_ASSERT_VALUES_EQUAL(1, restartTabletRequests);
        UNIT_ASSERT_VALUES_UNEQUAL(0, tabletId);

        runtime.DispatchEvents({}, TDuration::Seconds(1));

        {
            const auto response = describeSessions();
            const auto& sessions = response.GetSessions();
            UNIT_ASSERT_VALUES_EQUAL(1, sessions.size());
            UNIT_ASSERT_VALUES_EQUAL(
                headers.ClientId,
                sessions[0].GetClientId());
            UNIT_ASSERT(sessions[0].GetIsOrphan());
        }

        const ui32 getStorageStatsResponsesBeforeRetry =
            getStorageStatsResponses;
        destroyFileStoreResponse = service.AssertDestroyFileStoreFailed(fsId);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            destroyFileStoreResponse->GetStatus(),
            destroyFileStoreResponse->GetErrorReason());
        UNIT_ASSERT_C(
            getStorageStatsResponses > getStorageStatsResponsesBeforeRetry,
            getStorageStatsResponses);
        UNIT_ASSERT_VALUES_EQUAL(1, restartTabletRequests);

        TIndexTabletClient tablet(
            runtime,
            nodeIdx,
            tabletId,
            {} /* config */,
            false /* updateConfig */);
        tablet.AdvanceTime(idleSessionTimeout + TDuration::MilliSeconds(1));
        tablet.CleanupSessions();

        {
            const auto response = describeSessions();
            UNIT_ASSERT_VALUES_EQUAL(0, response.SessionsSize());
        }

        destroyFileStoreResponse = service.DestroyFileStore(fsId);
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            destroyFileStoreResponse->GetStatus(),
            destroyFileStoreResponse->GetErrorReason());
    }

    Y_UNIT_TEST(
        ShouldNotRestartTabletDuringDestroyIfRestartTabletUptimeThresholdDuringDestroyIsNotSet)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        const TString fsId = "test";
        const ui64 initialBlockCount = 1'000;
        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore(fsId, initialBlockCount);

        auto headers = THeaders{fsId, "client", ""};
        auto createSessionResponse = service.CreateSession(headers);
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            createSessionResponse->GetStatus(),
            createSessionResponse->GetErrorReason());

        auto& runtime = env.GetRuntime();
        ui32 restartTabletRequests = 0;
        bool patchedStorageStatsResponse = false;
        runtime.SetEventFilter(
            [&](auto&, TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvIndexTablet::EvGetStorageStatsResponse: {
                        auto* msg = event->Get<
                            TEvIndexTablet::TEvGetStorageStatsResponse>();
                        msg->Record.SetTabletUptimeMs(
                            TDuration::Hours(2).MilliSeconds());
                        patchedStorageStatsResponse = true;
                        break;
                    }
                    case TEvIndexTablet::EvRestartTabletRequest: {
                        if (event->Recipient ==
                            MakeIndexTabletProxyServiceId()) {
                            ++restartTabletRequests;
                        }
                        break;
                    }
                }

                return false;
            });

        service.AssertDestroyFileStoreFailed(fsId);

        UNIT_ASSERT(patchedStorageStatsResponse);
        UNIT_ASSERT_VALUES_EQUAL(0, restartTabletRequests);
    }

    Y_UNIT_TEST(ShouldDestroyFileStoreWithActiveSessionWithForceDestroySizeThreshold)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetForceDestroySizeThreshold(1_GB);

        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();

        const TString fsId = "test";
        // Size less than ForceDestroySizeThreshold
        const ui64 initialBlockCount = 80_MB / DefaultBlockSize;
        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore(fsId, initialBlockCount);

        auto headers = THeaders{fsId, "client", ""};
        auto createSessionResponse = service.CreateSession(headers);
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            createSessionResponse->GetStatus(),
            createSessionResponse->GetErrorReason());

        auto destroyFileStoreResponse = service.DestroyFileStore(fsId);
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            destroyFileStoreResponse->GetStatus(),
            destroyFileStoreResponse->GetErrorReason());
    }

    Y_UNIT_TEST(ShouldNotDestroyFileStoreWithActiveSessionWithForceDestroySizeThreshold)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetForceDestroySizeThreshold(1_GB);

        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();

        const TString fsId = "test";
        // Size more than ForceDestroySizeThreshold
        const auto initialBlockCount = 2_GB / DefaultBlockSize;
        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore(fsId, initialBlockCount);

        auto headers = THeaders{fsId, "client", ""};
        auto createSessionResponse = service.CreateSession(headers);
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            createSessionResponse->GetStatus(),
            createSessionResponse->GetErrorReason());
        service.AssertDestroyFileStoreFailed(fsId);

        headers.SessionId =
            createSessionResponse->Record.GetSession().GetSessionId();
        auto destroySessionResponse = service.DestroySession(headers);
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            destroySessionResponse->GetStatus(),
            destroySessionResponse->GetErrorReason());

        auto destroyFileStoreResponse = service.DestroyFileStore(fsId);
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            destroyFileStoreResponse->GetStatus(),
            destroyFileStoreResponse->GetErrorReason());
    }

    Y_UNIT_TEST(DestroyDestroyedFileStoreShouldNotFail)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        const TString fsId = "test";
        const TString fsId2 = "test2";
        const auto initialBlockCount = 1'000;
        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore(fsId, initialBlockCount);
        service.CreateFileStore(fsId2, initialBlockCount);

        {
            auto destroyFileStoreResponse = service.DestroyFileStore(fsId);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                destroyFileStoreResponse->GetStatus(),
                destroyFileStoreResponse->GetErrorReason());

            auto alreadyDestroyedFileStoreResponse =
                service.DestroyFileStore(fsId);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_FALSE,
                alreadyDestroyedFileStoreResponse->GetStatus(),
                alreadyDestroyedFileStoreResponse->GetErrorReason());
        }

        {
            auto destroyFileStoreResponse = service.DestroyFileStore(fsId2);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                destroyFileStoreResponse->GetStatus(),
                destroyFileStoreResponse->GetErrorReason());

            auto alreadyDestroyedFileStoreResponse =
                service.DestroyFileStore(fsId);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_FALSE,
                alreadyDestroyedFileStoreResponse->GetStatus(),
                alreadyDestroyedFileStoreResponse->GetErrorReason());
        }
    }

    Y_UNIT_TEST(DestroyFilestoreShouldRespectDenyList)
    {
        NProto::TStorageConfig config;
        config.MutableDestroyFilestoreDenyList()->Add("test");

        TTestEnv env({}, config);

        ui32 nodeIdx = env.AddDynamicNode();

        const TString fsId = "test";
        const auto initialBlockCount = 1'000;
        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore(fsId, initialBlockCount);

        service.SendDestroyFileStoreRequest(fsId);
        auto destroyFileStoreResponse = service.RecvDestroyFileStoreResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_FALSE,
            destroyFileStoreResponse->GetStatus(),
            destroyFileStoreResponse->GetErrorReason());

        auto listing = service.ListFileStores();
        const auto& fsIds = listing->Record.GetFileStores();
        UNIT_ASSERT_VALUES_EQUAL(1, fsIds.size());
        UNIT_ASSERT_VALUES_EQUAL(fsId, fsIds[0]);
    }

    Y_UNIT_TEST(ShouldForceDestroyWithAllowFileStoreForceDestroyFlag)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetAllowFileStoreForceDestroy(true);

        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();

        const TString fsId = "test";
        const auto initialBlockCount = 1'000;
        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore(fsId, initialBlockCount);

        auto headers = THeaders{fsId, "client", ""};
        auto createSessionResponse = service.CreateSession(headers);
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            createSessionResponse->GetStatus(),
            createSessionResponse->GetErrorReason());
        auto destroyFileStoreResponse = service.DestroyFileStore(fsId, true);
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            destroyFileStoreResponse->GetStatus(),
            destroyFileStoreResponse->GetErrorReason());
    }

    Y_UNIT_TEST(ForceDestroyWithoutAllowFileStoreForceDestroyFlagShouldFail)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        const TString fsId = "test";
        const auto initialBlockCount = 1'000;
        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore(fsId, initialBlockCount);

        auto headers = THeaders{fsId, "client", ""};
        auto createSessionResponse = service.CreateSession(headers);
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            createSessionResponse->GetStatus(),
            createSessionResponse->GetErrorReason());
        service.AssertDestroyFileStoreFailed(fsId, true);
    }

    Y_UNIT_TEST(ShouldUseAliasesForRequestsForwarding)
    {
        const TString originalFs = "test";
        const TString mirroredFs = "test-mirrored";

        NProto::TStorageConfig::TFilestoreAliasEntry entry;
        entry.SetAlias(mirroredFs);
        entry.SetFsId(originalFs);
        NProto::TStorageConfig::TFilestoreAliases aliases;
        aliases.MutableEntries()->Add(std::move(entry));

        NProto::TStorageConfig config;
        config.MutableFilestoreAliases()->Swap(&aliases);

        TTestEnv env({}, config);

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore(originalFs, 1000);
        service.CreateFileStore(mirroredFs, 1000);

        auto originalHeaders = service.InitSession(originalFs, "client");
        auto mirroredHeaders = service.InitSession(mirroredFs, "client");

        // Create file in the original fs
        service.CreateNode(originalHeaders, TCreateNodeArgs::File(RootNodeId, "testfile"));

        // Check that the file is visible in the mirrored fs
        auto listNodesResponse =
            service.ListNodes(mirroredHeaders, mirroredFs, RootNodeId)->Record;
        UNIT_ASSERT_VALUES_EQUAL(1, listNodesResponse.NamesSize());
        UNIT_ASSERT_VALUES_EQUAL(1, listNodesResponse.NodesSize());
        UNIT_ASSERT_VALUES_EQUAL("testfile", listNodesResponse.GetNames(0));

        auto nodeId = listNodesResponse.GetNodes(0).GetId();

        // write to the file in the mirrored fs
        auto mirroredHandle = service.CreateHandle(
            mirroredHeaders,
            mirroredFs,
            nodeId,
            "",
            TCreateHandleArgs::WRNLY)->Record.GetHandle();
        auto data = GenerateValidateData(256_KB);
        service.WriteData(mirroredHeaders, mirroredFs, nodeId, mirroredHandle, 0, data);

        // validate that written data can be read from the original fs
        auto originalHandle = service.CreateHandle(
            originalHeaders,
            originalFs,
            nodeId,
            "",
            TCreateHandleArgs::RDNLY)->Record.GetHandle();
        auto readData = service.ReadData(
            originalHeaders,
            originalFs,
            nodeId,
            originalHandle,
            0,
            256_KB)->Record.GetBuffer();
        UNIT_ASSERT_VALUES_EQUAL(data, readData);
    }

    Y_UNIT_TEST(ShouldWriteCompactionMap)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        ui64 tabletId = -1;
        ui32 lastCompactionMapRangeId = 0;
        env.GetRuntime().SetEventFilter(
            [&] (auto& runtime, TAutoPtr<IEventHandle>& event) {
                Y_UNUSED(runtime);
                switch (event->GetTypeRewrite()) {
                    case TEvSSProxy::EvDescribeFileStoreResponse: {
                        using TDesc = TEvSSProxy::TEvDescribeFileStoreResponse;
                        const auto* msg = event->Get<TDesc>();
                        const auto& desc =
                            msg->PathDescription.GetFileStoreDescription();
                        tabletId = desc.GetIndexTabletId();
                        break;
                    }
                    case TEvIndexTabletPrivate::
                        EvLoadCompactionMapChunkResponse: {
                        lastCompactionMapRangeId = Max(
                            event
                                ->Get<TEvIndexTabletPrivate::
                                          TEvLoadCompactionMapChunkResponse>()
                                ->LastRangeId,
                            lastCompactionMapRangeId);
                        break;
                    }
                }

                return false;
        });

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore("test", 1'000);

        NProtoPrivate::TWriteCompactionMapRequest request;
        request.SetFileSystemId("test");
        for (ui32 i = 4; i < 30; ++i) {
            NProtoPrivate::TCompactionRangeStats range;
            range.SetRangeId(i);
            range.SetBlobCount(1);
            range.SetDeletionCount(2);
            *request.AddRanges() = range;
        }

        TString buf;
        google::protobuf::util::MessageToJsonString(request, &buf);
        auto jsonResponse = service.ExecuteAction("writecompactionmap", buf);
        NProtoPrivate::TWriteCompactionMapResponse response;
        UNIT_ASSERT(google::protobuf::util::JsonStringToMessage(
            jsonResponse->Record.GetOutput(),
            &response).ok());

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.RebootTablet();

        UNIT_ASSERT_VALUES_EQUAL(lastCompactionMapRangeId, 29);
    }

    void CheckDisableMultistageReadWritesForHdd(NProto::EStorageMediaKind kind)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(fs, 1000, DefaultBlockSize, kind);

        {
            NProto::TStorageConfig newConfig;
            newConfig.SetTwoStageReadEnabled(true);
            newConfig.SetThreeStageWriteEnabled(true);
            newConfig.SetThreeStageWriteDisabledForHDD(true);
            newConfig.SetThreeStageWriteThreshold(1);
            newConfig.SetTwoStageReadDisabledForHDD(true);

            const auto response =
                ExecuteChangeStorageConfig(std::move(newConfig), service);

            UNIT_ASSERT_VALUES_EQUAL(
                true,
                response.GetStorageConfig().GetThreeStageWriteEnabled());
            UNIT_ASSERT_VALUES_EQUAL(
                true,
                response.GetStorageConfig().GetThreeStageWriteDisabledForHDD());
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                response.GetStorageConfig().GetThreeStageWriteThreshold());
            UNIT_ASSERT_VALUES_EQUAL(
                true,
                response.GetStorageConfig().GetTwoStageReadEnabled());
            UNIT_ASSERT_VALUES_EQUAL(
                true,
                response.GetStorageConfig().GetTwoStageReadDisabledForHDD());

            TDispatchOptions options;
            env.GetRuntime().DispatchEvents(options, TDuration::Seconds(1));
        }

        auto headers = service.InitSession(fs, "client");
        ui64 nodeId = service
            .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
            ->Record.GetNode()
            .GetId();
        ui64 handle = service
            .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
            ->Record.GetHandle();

        auto data = GenerateValidateData(2 * DefaultBlockSize);
        service.WriteData(headers, fs, nodeId, handle, 0, data);

        auto readDataResult =
            service
                .ReadData(headers, fs, nodeId, handle, 0, data.size());

        UNIT_ASSERT_VALUES_EQUAL(data, readDataResult->Record.GetBuffer());

        auto counters = env.GetCounters()
            ->FindSubgroup("component", "service_fs")
            ->FindSubgroup("host", "cluster")
            ->FindSubgroup("filesystem", fs)
            ->FindSubgroup("client", "client")
            ->FindSubgroup("cloud", "test_cloud")
            ->FindSubgroup("folder", "test_folder");
        {
            auto subgroup = counters->FindSubgroup("request", "GenerateBlobIds");
            UNIT_ASSERT(subgroup);
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                subgroup->GetCounter("Count")->GetAtomic());
        }
        {
            auto subgroup = counters->FindSubgroup("request", "AddData");
            UNIT_ASSERT(subgroup);
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                subgroup->GetCounter("Count")->GetAtomic());
        }
        {
            auto subgroup = counters->FindSubgroup("request", "WriteData");
            UNIT_ASSERT(subgroup);
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                subgroup->GetCounter("Count")->GetAtomic());
        }
        {
            auto subgroup = counters->FindSubgroup("request", "WriteBlob");
            UNIT_ASSERT(subgroup);
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                subgroup->GetCounter("Count")->GetAtomic());
        }
        {
            auto subgroup = counters->FindSubgroup("request", "DescribeData");
            UNIT_ASSERT(subgroup);
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                subgroup->GetCounter("Count")->GetAtomic());
        }
        {
            auto subgroup = counters->FindSubgroup("request", "ReadBlob");
            UNIT_ASSERT(subgroup);
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                subgroup->GetCounter("Count")->GetAtomic());
        }
        {
            auto subgroup = counters->FindSubgroup("request", "ReadData");
            UNIT_ASSERT(subgroup);
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                subgroup->GetCounter("Count")->GetAtomic());
        }
    }

    Y_UNIT_TEST(ShouldNotPerformThreeStageWritesAndTwoStageReadsForHddIfDisabled)
    {
        CheckDisableMultistageReadWritesForHdd(NProto::STORAGE_MEDIA_HDD);
    }

    Y_UNIT_TEST(ShouldNotPerformThreeStageWritesAndTwoStageReadsForHybridIfDisabled)
    {
        CheckDisableMultistageReadWritesForHdd(NProto::STORAGE_MEDIA_HYBRID);
    }

    Y_UNIT_TEST(ShouldNotAffectSsdReadWritesIfMultistageReadWritesAreOffForHdd)
    {
        CheckThreeStageWrites(
            NProto::STORAGE_MEDIA_SSD,
            true /* disableForHdd */,
            NProto::TStorageConfig{});
        CheckTwoStageReads(
            NProto::STORAGE_MEDIA_SSD,
            true /* disableForHdd */,
            NProto::TStorageConfig{});
    }

    Y_UNIT_TEST(ShouldUpdateFileSystemAndTabletCountersOnRegisterAndUnregister)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);

        service.RegisterLocalFileStore(
            "test",
            1, // tablet id
            1, // generation
            false, // isShard
            "test", // main filesystem id
            {});

        env.GetRuntime().AdvanceCurrentTime(TDuration::Seconds(15));
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));

        auto counters = env.GetRuntime().GetAppData(nodeIdx).Counters;

        auto fsCounter = counters
            ->FindSubgroup("counters", "filestore")
            ->FindSubgroup("component", "service")
            ->GetCounter("FileSystemCount", false);

        auto hddFsCounter = counters
            ->FindSubgroup("counters", "filestore")
            ->FindSubgroup("component", "service")
            ->FindSubgroup("type", "hdd")
            ->GetCounter("FileSystemCount", false);

        auto ssdFsCounter = counters
            ->FindSubgroup("counters", "filestore")
            ->FindSubgroup("component", "service")
            ->FindSubgroup("type", "ssd")
            ->GetCounter("FileSystemCount", false);

        auto tabletCounter = counters
            ->FindSubgroup("counters", "filestore")
            ->FindSubgroup("component", "service")
            ->GetCounter("TabletCount", false);

        auto inFlightRequestCounter = counters
            ->FindSubgroup("counters", "filestore")
            ->FindSubgroup("component", "service")
            ->GetCounter("InFlightRequestCount", false);

        auto requestCountWithLogDataCounter = counters
            ->FindSubgroup("counters", "filestore")
            ->FindSubgroup("component", "service")
            ->GetCounter("CompletedRequestCountWithLogData", true);

        auto requestCountWithErrorCounter = counters
            ->FindSubgroup("counters", "filestore")
            ->FindSubgroup("component", "service")
            ->GetCounter("CompletedRequestCountWithError", true);

        auto requestCountWithoutLogDataOrErrorCounter = counters
            ->FindSubgroup("counters", "filestore")
            ->FindSubgroup("component", "service")
            ->GetCounter("CompletedRequestCountWithoutLogDataOrError", true);

        auto hddTabletCounter = counters
            ->FindSubgroup("counters", "filestore")
            ->FindSubgroup("component", "service")
            ->FindSubgroup("type", "hdd")
            ->GetCounter("TabletCount", false);

        auto ssdTabletCounter = counters
            ->FindSubgroup("counters", "filestore")
            ->FindSubgroup("component", "service")
            ->FindSubgroup("type", "ssd")
            ->GetCounter("TabletCount", false);

        UNIT_ASSERT_VALUES_EQUAL(1, fsCounter->GetAtomic());
        UNIT_ASSERT_VALUES_EQUAL(1, tabletCounter->GetAtomic());
        UNIT_ASSERT_VALUES_EQUAL(1, hddFsCounter->GetAtomic());
        UNIT_ASSERT_VALUES_EQUAL(1, hddTabletCounter->GetAtomic());
        UNIT_ASSERT_VALUES_EQUAL(0, ssdFsCounter->GetAtomic());
        UNIT_ASSERT_VALUES_EQUAL(0, ssdTabletCounter->GetAtomic());

        // smoke
        UNIT_ASSERT_VALUES_EQUAL(0, inFlightRequestCounter->GetAtomic());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            requestCountWithLogDataCounter->GetAtomic());
        UNIT_ASSERT_VALUES_EQUAL(0, requestCountWithErrorCounter->GetAtomic());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            requestCountWithoutLogDataOrErrorCounter->GetAtomic());

        service.UnregisterLocalFileStore("test", 1);

        env.GetRuntime().AdvanceCurrentTime(TDuration::Seconds(15));
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL(0, fsCounter->GetAtomic());
        UNIT_ASSERT_VALUES_EQUAL(0, tabletCounter->GetAtomic());
        UNIT_ASSERT_VALUES_EQUAL(0, hddFsCounter->GetAtomic());
        UNIT_ASSERT_VALUES_EQUAL(0, hddTabletCounter->GetAtomic());
        UNIT_ASSERT_VALUES_EQUAL(0, ssdFsCounter->GetAtomic());
        UNIT_ASSERT_VALUES_EQUAL(0, ssdTabletCounter->GetAtomic());

        // smoke
        UNIT_ASSERT_VALUES_EQUAL(0, inFlightRequestCounter->GetAtomic());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            requestCountWithLogDataCounter->GetAtomic());
        UNIT_ASSERT_VALUES_EQUAL(0, requestCountWithErrorCounter->GetAtomic());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            requestCountWithoutLogDataOrErrorCounter->GetAtomic());
    }

    Y_UNIT_TEST(ShouldRenderLocalFileStoresOnMonPage)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);

        // Node runs main tablet with shard, and shard of filesystem whose
        // main tablet is on another node.
        service.RegisterLocalFileStore("fs", 1, 1, false, "fs", {});
        service.RegisterLocalFileStore("fs_s1", 2, 1, true, "fs", {});
        service.RegisterLocalFileStore("other_s1", 3, 1, true, "other", {});

        TTestHttpRequest httpRequest;
        TMonService2HttpRequest monRequest(
            nullptr,   // out
            &httpRequest,
            nullptr,   // monService
            nullptr,   // monPage
            "",        // pathInfo
            nullptr);  // parent
        service.SendRequest(
            MakeStorageServiceId(),
            std::make_unique<NMon::TEvHttpInfo>(monRequest));

        // Page lists every local tablet and names missing main tablet.
        auto response = service.RecvResponse<NMon::TEvHttpInfoRes>();
        UNIT_ASSERT_STRING_CONTAINS(response->Answer, "fs_s1");
        UNIT_ASSERT_STRING_CONTAINS(response->Answer, "other_s1");
        UNIT_ASSERT_STRING_CONTAINS(
            response->Answer,
            "main tablet is not local");
    }

    Y_UNIT_TEST(ShouldUseThreeStageWriteAndTwoStageReadForHandlelessIO)
    {
        NProto::TStorageConfig config;
        config.SetThreeStageWriteEnabled(true);
        config.SetTwoStageReadEnabled(true);
        config.SetAllowHandlelessIO(true);
        config.SetUnalignedThreeStageWriteEnabled(true);
        TTestEnv env({}, config);

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(fs, 1000);

        auto headers = service.InitSession(fs, "client");
        ui64 nodeId =
            service
                .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
                ->Record.GetNode()
                .GetId();

        {
            // Single aligned blob
            auto data = GenerateValidateData(256_KB);
            service.WriteData(headers, fs, nodeId, InvalidHandle, 0, data);

            UNIT_ASSERT_VALUES_EQUAL(
                data,
                service
                    .ReadData(
                        headers,
                        fs,
                        nodeId,
                        InvalidHandle,
                        0,
                        data.size())
                    ->Record.GetBuffer());
            auto& runtime = env.GetRuntime();

            UNIT_ASSERT(
                runtime.GetCounter(TEvIndexTablet::EvGenerateBlobIdsRequest));
            UNIT_ASSERT(runtime.GetCounter(TEvIndexTablet::EvAddDataRequest));
            UNIT_ASSERT(
                runtime.GetCounter(TEvIndexTablet::EvDescribeDataRequest));
            env.GetRuntime().ClearCounters();
        }
        {
            // blob + head and tail
            auto data = GenerateValidateData(256_KB + 2, 1);
            service.WriteData(
                headers,
                fs,
                nodeId,
                InvalidHandle,
                256_KB - 1,
                data);
            auto response = service.ReadData(
                headers,
                fs,
                nodeId,
                InvalidHandle,
                256_KB - 1,
                data.size());

            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(data.size(), buffer.size());
            UNIT_ASSERT_VALUES_EQUAL(0, response->Record.GetBufferOffset());
            UNIT_ASSERT_VALUES_EQUAL(data, buffer);
        }
        {
            // Small unaligned data
            auto data = GenerateValidateData(123, 2);
            auto dataOffset = 77;
            service.WriteData(headers, fs, nodeId, InvalidHandle, dataOffset, data);
            auto response = service.ReadData(
                headers,
                fs,
                nodeId,
                InvalidHandle,
                dataOffset,
                data.size());
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(data.size(), buffer.size());
            UNIT_ASSERT_VALUES_EQUAL(0, response->Record.GetBufferOffset());
            UNIT_ASSERT_EQUAL(data, buffer);
        }
        {
            // Multiple blobs
            auto data = GenerateValidateData(1_MB, 3);
            service.WriteData(headers, fs, nodeId, InvalidHandle, 0, data);
            auto response = service.ReadData(
                headers,
                fs,
                nodeId,
                InvalidHandle,
                0,
                data.size());
            UNIT_ASSERT_VALUES_EQUAL(data, response->Record.GetBuffer());
        }
        {
            // Invalid node id should be rejected
            auto invalidNodeId = nodeId + 1000;
            auto data = GenerateValidateData(1_MB);
            for (auto id: {invalidNodeId, InvalidNodeId}) {
                const auto writeResponse = service.AssertWriteDataFailed(
                    headers,
                    fs,
                    id,
                    InvalidHandle,
                    0,
                    data);
                UNIT_ASSERT_VALUES_EQUAL_C(
                    E_FS_NOENT,
                    writeResponse->GetError().GetCode(),
                    writeResponse->GetErrorReason());

                const auto readResponse = service.AssertReadDataFailed(
                    headers,
                    fs,
                    id,
                    InvalidHandle,
                    0,
                    data.size());
                UNIT_ASSERT_VALUES_EQUAL_C(
                    E_FS_NOENT,
                    readResponse->GetError().GetCode(),
                    readResponse->GetErrorReason());
            }
        }
    }

    Y_UNIT_TEST(TestReadWithZeroIntervals)
    {
        NProto::TStorageConfig config;
        config.SetTwoStageReadEnabled(true);
        TTestEnv env({}, config);

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(
            fs,
            1000,
            DefaultBlockSize,
            NProto::EStorageMediaKind::STORAGE_MEDIA_SSD);
        auto headers = service.InitSession(fs, "client");
        ui64 nodeId =
            service
                .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
                ->Record.GetNode()
                .GetId();

        ui64 handle =
            service
                .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
                ->Record.GetHandle();

        const auto& data1 = TString(1_KB, 'a');
        service.WriteData(headers, fs, nodeId, handle, 1_KB, data1);
        const auto& data2 = TString(1_KB, 'b');
        service.WriteData(headers, fs, nodeId, handle, 3_KB, data2);
        auto readDataResult =
            service.ReadData(headers, fs, nodeId, handle, 0, 4_KB);
        const auto& buffer = readDataResult->Record.GetBuffer();
        const auto& zeroBuffer = TString(1_KB, '\0');
        UNIT_ASSERT_VALUES_EQUAL(zeroBuffer, buffer.substr(0, 1_KB));
        UNIT_ASSERT_VALUES_EQUAL(data1, buffer.substr(1_KB, 1_KB));
        UNIT_ASSERT_VALUES_EQUAL(zeroBuffer, buffer.substr(2_KB, 1_KB));
        UNIT_ASSERT_VALUES_EQUAL(data2, buffer.substr(3_KB, 1_KB));
    }

    void TestZeroCopyWrite(
        const NProto::TStorageConfig& config,
        ui64 offset,
        const std::vector<ui64>& iovecSizes,
        bool expectCopiedExternalPayload = false,
        bool forceThreeStageFallback = false)
    {
        TTestEnv env({}, config);

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(
            fs,
            1000,
            DefaultBlockSize,
            NProto::EStorageMediaKind::STORAGE_MEDIA_SSD);
        auto headers = service.InitSession(fs, "client");
        ui64 nodeId =
            service
                .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
                ->Record.GetNode()
                .GetId();

        ui64 handle =
            service
                .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
                ->Record.GetHandle();

        TVector<TString> writeIovecs;
        TVector<TString> readIovecs;

        ui64 dataSize = 0;
        for (auto iovecSize: iovecSizes) {
            dataSize += iovecSize;
        }
        writeIovecs.reserve(iovecSizes.size());
        for (size_t i = 0; i < iovecSizes.size(); ++i) {
            writeIovecs.push_back(GenerateValidateData(iovecSizes[i], i));
            readIovecs.emplace_back(iovecSizes[i], '\0');
        }

        bool copiedExternalPayloadSeen = false;
        if (expectCopiedExternalPayload || forceThreeStageFallback) {
            env.GetRuntime().SetEventFilter(
                [&](auto&, auto& event)
                {
                    if (forceThreeStageFallback &&
                        event->GetTypeRewrite() ==
                            TEvIndexTablet::EvAddDataResponse)
                    {
                        auto* response = event->template Get<
                            TEvIndexTablet::TEvAddDataResponse>();
                        response->Record.MutableError()->SetCode(E_REJECTED);
                    }

                    if (expectCopiedExternalPayload &&
                        !copiedExternalPayloadSeen &&
                        event->GetTypeRewrite() ==
                            TEvService::EvWriteDataRequest)
                    {
                        auto* request = event->template Get<
                            TEvService::TEvWriteDataRequest>();
                        if (request->GetPayloadCount() == 1) {
                            auto it = request->GetPayload(0).Begin();
                            UNIT_ASSERT(it.Valid());
                            UNIT_ASSERT_VALUES_EQUAL(
                                dataSize,
                                it.ContiguousSize());
                            for (const auto& buffer: writeIovecs) {
                                if (!buffer.empty()) {
                                    UNIT_ASSERT(
                                        buffer.data() != it.ContiguousData());
                                }
                            }
                            ++it;
                            UNIT_ASSERT(!it.Valid());
                            copiedExternalPayloadSeen = true;
                        }
                    }

                    return false;
                });
        }

        service.WriteData(headers, fs, nodeId, handle, offset, writeIovecs);
        if (expectCopiedExternalPayload) {
            UNIT_ASSERT(copiedExternalPayloadSeen);
        }
        auto readDataResult = service.ReadData(
            headers,
            fs,
            nodeId,
            handle,
            offset,
            dataSize,
            readIovecs);
        UNIT_ASSERT_VALUES_EQUAL(writeIovecs, readIovecs);
    }

    PARAMETRIZED_TEST(TestAlignedZeroCopyWrite)
    {
        storageConfig.SetThreeStageWriteEnabled(true);
        storageConfig.SetUnalignedThreeStageWriteEnabled(true);
        storageConfig.SetZeroCopyWriteEnabled(true);
        storageConfig.SetUseCustomReadDataResponseParser(true);
        TestZeroCopyWrite(storageConfig, 4_KB, std::vector<ui64>(64, 4_KB));
        TestZeroCopyWrite(storageConfig, 4_KB, std::vector<ui64>(64, 8_KB));
    }

    PARAMETRIZED_TEST(TestAlignedZeroCopyWriteFallback)
    {
        storageConfig.SetThreeStageWriteEnabled(false);
        storageConfig.SetUnalignedThreeStageWriteEnabled(false);
        storageConfig.SetZeroCopyWriteEnabled(true);
        storageConfig.SetUseCustomReadDataResponseParser(true);
        TestZeroCopyWrite(storageConfig, 4_KB, std::vector<ui64>(64, 4_KB));
    }

    PARAMETRIZED_TEST(TestUnalignedZeroCopyWrite)
    {
        storageConfig.SetThreeStageWriteEnabled(true);
        storageConfig.SetUnalignedThreeStageWriteEnabled(true);
        storageConfig.SetZeroCopyWriteEnabled(true);
        storageConfig.SetUseCustomReadDataResponseParser(true);
        TestZeroCopyWrite(storageConfig, 111, std::vector<ui64>(64, 4_KB));
        TestZeroCopyWrite(storageConfig, 0, std::vector<ui64>(64, 5000));
    }

    PARAMETRIZED_TEST(TestUnalignedZeroCopyWriteFallback)
    {
        storageConfig.SetThreeStageWriteEnabled(true);
        storageConfig.SetUnalignedThreeStageWriteEnabled(false);
        storageConfig.SetZeroCopyWriteEnabled(true);
        storageConfig.SetUseCustomReadDataResponseParser(true);
        TestZeroCopyWrite(storageConfig, 111, std::vector<ui64>(64, 4_KB));
    }

    PARAMETRIZED_TEST(TestZeroCopyWriteRandomIovecSize)
    {
        ILoggingServicePtr Logging(
            CreateLoggingService("console", {TLOG_DEBUG}));
        TLog Log(Logging->CreateLog("NFS_TEST"));

        storageConfig.SetThreeStageWriteEnabled(true);
        storageConfig.SetUnalignedThreeStageWriteEnabled(true);
        storageConfig.SetZeroCopyWriteEnabled(true);
        storageConfig.SetUseCustomReadDataResponseParser(true);
        const auto seed = time(0);
        STORAGE_INFO("Seed: %lu", seed);
        srand(seed);
        size_t numIovecs = 64;
        std::vector<ui64> iovecSizes;
        iovecSizes.reserve(numIovecs);
        for (size_t i = 0; i < numIovecs; ++i) {
            const auto iovecSize = rand() % 16_KB;
            STORAGE_INFO("iovec size with index: %lu: %lu", i, iovecSize);
            iovecSizes.push_back(iovecSize);
        }

        TestZeroCopyWrite(storageConfig, 0, iovecSizes);
    }

    PARAMETRIZED_TEST(TestZeroCopyWriteFallbackRandomIovecSize)
    {
        ILoggingServicePtr Logging(
            CreateLoggingService("console", {TLOG_DEBUG}));
        TLog Log(Logging->CreateLog("NFS_TEST"));

        storageConfig.SetThreeStageWriteEnabled(false);
        storageConfig.SetUnalignedThreeStageWriteEnabled(false);
        storageConfig.SetZeroCopyWriteEnabled(true);
        storageConfig.SetUseCustomReadDataResponseParser(true);
        const auto seed = time(0);
        STORAGE_INFO("Seed: %lu", seed);
        srand(seed);
        size_t numIovecs = 64;
        std::vector<ui64> iovecSizes;
        iovecSizes.reserve(numIovecs);
        for (size_t i = 0; i < numIovecs; ++i) {
            const auto iovecSize = rand() % 16_KB;
            STORAGE_INFO("iovec size with index: %lu: %lu", i, iovecSize);
            iovecSizes.push_back(iovecSize);
        }

        TestZeroCopyWrite(storageConfig, 0, iovecSizes);
    }

    PARAMETRIZED_TEST(TestZeroCopyWriteWithPartiallyEmptyIovecs)
    {
        storageConfig.SetThreeStageWriteEnabled(true);
        storageConfig.SetUnalignedThreeStageWriteEnabled(true);
        storageConfig.SetZeroCopyWriteEnabled(true);
        storageConfig.SetUseCustomReadDataResponseParser(true);
        auto iovecSizes = std::vector<ui64>(32, 4_KB);
        iovecSizes[10] = 0;
        iovecSizes[20] = 0;
        iovecSizes[30] = 0;
        TestZeroCopyWrite(storageConfig, 0, iovecSizes);
    }

    PARAMETRIZED_TEST(TestAlignedZeroCopyWriteCopiesExternalPayload)
    {
        storageConfig.SetThreeStageWriteEnabled(false);
        storageConfig.SetUnalignedThreeStageWriteEnabled(false);
        storageConfig.SetZeroCopyWriteEnabled(true);
        storageConfig.SetExternalWriteDataPayloadEnabled(true);
        storageConfig.SetExternalReadDataPayload(true);
        TestZeroCopyWrite(
            storageConfig,
            4_KB,
            std::vector<ui64>(64, 4_KB),
            true /* expectCopiedExternalPayload */);
    }

    PARAMETRIZED_TEST(TestUnalignedZeroCopyWriteCopiesExternalPayload)
    {
        storageConfig.SetThreeStageWriteEnabled(true);
        storageConfig.SetUnalignedThreeStageWriteEnabled(false);
        storageConfig.SetZeroCopyWriteEnabled(true);
        storageConfig.SetExternalWriteDataPayloadEnabled(true);
        storageConfig.SetExternalReadDataPayload(true);
        TestZeroCopyWrite(
            storageConfig,
            111,
            std::vector<ui64>(64, 4_KB),
            true /* expectCopiedExternalPayload */);
    }

    PARAMETRIZED_TEST(TestThreeStageWriteFallbackCopiesExternalPayload)
    {
        storageConfig.SetThreeStageWriteEnabled(true);
        storageConfig.SetUnalignedThreeStageWriteEnabled(true);
        storageConfig.SetZeroCopyWriteEnabled(true);
        storageConfig.SetExternalWriteDataPayloadEnabled(true);
        storageConfig.SetExternalReadDataPayload(true);
        TestZeroCopyWrite(
            storageConfig,
            0,
            std::vector<ui64>(64, 4_KB),
            true /* expectCopiedExternalPayload */,
            true /* forceThreeStageFallback */);
    }

    PARAMETRIZED_TEST(TestZeroCopyWriteWithEmptyIovecs)
    {
        storageConfig.SetThreeStageWriteEnabled(true);
        storageConfig.SetUnalignedThreeStageWriteEnabled(true);
        storageConfig.SetZeroCopyWriteEnabled(true);
        storageConfig.SetUseCustomReadDataResponseParser(true);
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(
            fs,
            1000,
            DefaultBlockSize,
            NProto::EStorageMediaKind::STORAGE_MEDIA_SSD);
        auto headers = service.InitSession(fs, "client");
        ui64 nodeId =
            service
                .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
                ->Record.GetNode()
                .GetId();

        ui64 handle =
            service
                .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
                ->Record.GetHandle();

        TVector<TString> data(64);
        service.AssertWriteDataFailed(headers, fs, nodeId, handle, 0, data);
    }

    void TestWriteDataZeroStats(const NProto::TStorageConfig& config)
    {
        const bool enabled = config.GetWriteDataZeroBlockStatsEnabled();
        TTestEnv env({}, config);

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(
            fs,
            1000,
            DefaultBlockSize,
            NProto::EStorageMediaKind::STORAGE_MEDIA_SSD);
        auto headers = service.InitSession(fs, "client");
        ui64 nodeId =
            service
                .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
                ->Record.GetNode()
                .GetId();

        ui64 handle =
            service
                .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
                ->Record.GetHandle();

        auto serviceCounters = env.GetRuntime()
            .GetAppData(nodeIdx)
            .Counters->FindSubgroup("counters", "filestore")
            ->FindSubgroup("component", "service");
        auto checkedBytes =
            serviceCounters->GetCounter("WriteDataZeroCheckedBytes", true);
        auto zeroBlockBytes =
            serviceCounters->GetCounter("WriteDataZeroBlockBytes", true);
        auto zeroRequestBytes =
            serviceCounters->GetCounter("WriteDataZeroRequestBytes", true);

        auto checkCounters = [&](ui64 checked, ui64 zeroBlock, ui64 zeroRequest)
        {
            UNIT_ASSERT_VALUES_EQUAL(enabled ? checked : 0, checkedBytes->Val());
            UNIT_ASSERT_VALUES_EQUAL(
                enabled ? zeroBlock : 0,
                zeroBlockBytes->Val());
            UNIT_ASSERT_VALUES_EQUAL(
                enabled ? zeroRequest : 0,
                zeroRequestBytes->Val());
        };

        // only zeroes
        service.WriteData(headers, fs, nodeId, handle, 0, TString(256_KB, 0));
        checkCounters(256_KB, 256_KB, 256_KB);

        // no zeroes
        service.WriteData(
            headers,
            fs,
            nodeId,
            handle,
            256_KB,
            GenerateValidateData(256_KB));
        checkCounters(512_KB, 256_KB, 256_KB);

        // zero blocks around a data block, block bounds differ from iovec
        // bounds
        const TString mixed =
            TString(64_KB, 0) + GenerateValidateData(64_KB) + TString(128_KB, 0);
        const TVector<TString> iovecs = {
            mixed.substr(0, 1_KB),
            mixed.substr(1_KB, 127_KB),
            mixed.substr(128_KB, 128_KB)};
        service.WriteData(headers, fs, nodeId, handle, 512_KB, iovecs);
        checkCounters(768_KB, 448_KB, 256_KB);

        // unaligned zeroes: [1025_KB, 1125_KB) covers [1028_KB, 1124_KB)
        service.WriteData(
            headers,
            fs,
            nodeId,
            handle,
            1_MB + 1_KB,
            TString(100_KB, 0));
        checkCounters(868_KB, 544_KB, 356_KB);

        // failed requests are not counted
        service.AssertWriteDataFailed(
            headers,
            fs,
            nodeId,
            handle + 100500,
            0,
            TString(256_KB, 0));
        checkCounters(868_KB, 544_KB, 356_KB);

        auto readDataResult =
            service.ReadData(headers, fs, nodeId, handle, 512_KB, 256_KB);
        UNIT_ASSERT_VALUES_EQUAL(mixed, readDataResult->Record.GetBuffer());

        const auto generateBlobIdsRequests = env.GetRuntime().GetCounter(
            TEvIndexTablet::EvGenerateBlobIdsRequest);
        if (config.GetThreeStageWriteEnabled()) {
            UNIT_ASSERT(generateBlobIdsRequests > 0);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(0, generateBlobIdsRequests);
        }
    }

    Y_UNIT_TEST(ShouldReportWriteDataZeroStats)
    {
        NProto::TStorageConfig config;
        config.SetWriteDataZeroBlockStatsEnabled(true);
        TestWriteDataZeroStats(config);
    }

    Y_UNIT_TEST(ShouldReportWriteDataZeroStatsWithThreeStageWrite)
    {
        NProto::TStorageConfig config;
        config.SetWriteDataZeroBlockStatsEnabled(true);
        config.SetThreeStageWriteEnabled(true);
        config.SetUnalignedThreeStageWriteEnabled(true);
        TestWriteDataZeroStats(config);
    }

    Y_UNIT_TEST(ShouldNotReportWriteDataZeroStatsByDefault)
    {
        TestWriteDataZeroStats({});
    }

    Y_UNIT_TEST(ShouldEnableWriteDataZeroStatsPerFileSystem)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        const TString otherFs = "other";
        service.CreateFileStore(fs, 1000);
        service.CreateFileStore(otherFs, 1000);

        {
            NProto::TStorageConfig newConfig;
            newConfig.SetWriteDataZeroBlockStatsEnabled(true);
            const auto response =
                ExecuteChangeStorageConfig(std::move(newConfig), service);
            UNIT_ASSERT(response.GetStorageConfig()
                            .GetWriteDataZeroBlockStatsEnabled());
            WaitForTabletStart(service);
        }

        auto checkedBytes = env.GetRuntime()
            .GetAppData(nodeIdx)
            .Counters->FindSubgroup("counters", "filestore")
            ->FindSubgroup("component", "service")
            ->GetCounter("WriteDataZeroCheckedBytes", true);

        auto write = [&](const TString& fsId, const TString& clientId)
        {
            auto headers = service.InitSession(fsId, clientId);
            ui64 nodeId = service
                .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
                ->Record.GetNode()
                .GetId();
            ui64 handle = service
                .CreateHandle(headers, fsId, nodeId, "", TCreateHandleArgs::RDWR)
                ->Record.GetHandle();
            service.WriteData(headers, fsId, nodeId, handle, 0, TString(4_KB, 0));
        };

        write(otherFs, "client1");
        UNIT_ASSERT_VALUES_EQUAL(0, checkedBytes->Val());

        write(fs, "client2");
        UNIT_ASSERT_VALUES_EQUAL(4_KB, checkedBytes->Val());
    }

    void testReadDataRequestWithIovecs(
        NProto::TStorageConfig config,
        size_t iovecSize)
    {
        TTestEnv env({}, std::move(config));
        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";

        service.CreateFileStore(
            fs,
            1000,
            DefaultBlockSize,
            NProto::EStorageMediaKind::STORAGE_MEDIA_SSD);
        auto headers = service.InitSession(fs, "client");
        ui64 nodeId =
            service
                .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
                ->Record.GetNode()
                .GetId();

        ui64 handle =
            service
                .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
                ->Record.GetHandle();

        const auto& data = GenerateValidateData(256_KB);
        service.WriteData(headers, fs, nodeId, handle, 0, data);

        auto iovecs = CreateIovecs(data.size(), iovecSize);
        auto readDataResult =
            service
                .ReadData(headers, fs, nodeId, handle, 0, data.size(), iovecs);

        UNIT_ASSERT_VALUES_EQUAL(
            readDataResult->Record.GetLength(),
            data.size());
        UNIT_ASSERT_VALUES_EQUAL(
            GetBufferFromIovecs(iovecs, data.size()),
            data);
    }

    PARAMETRIZED_TEST(ShouldUseIovecsForReadDataRequest)
    {
        testReadDataRequestWithIovecs(std::move(storageConfig), 4_KB);
    }

    PARAMETRIZED_TEST(ShouldUseIovecsForReadDataRequestWithTwoStageRead)
    {
        storageConfig.SetTwoStageReadEnabled(true);
        testReadDataRequestWithIovecs(std::move(storageConfig), 4_KB);
    }

    PARAMETRIZED_TEST(
        ShouldUseIovecsForReadDataRequestWithTwoStageReadAndZeroCopyRead)
    {
        storageConfig.SetTwoStageReadEnabled(true);
        storageConfig.SetZeroCopyReadEnabled(true);
        testReadDataRequestWithIovecs(std::move(storageConfig), 4_KB);
    }

    PARAMETRIZED_TEST(ShouldUseIovecsForReadDataRequestWithCustomParserEnabled)
    {
        storageConfig.SetUseCustomReadDataResponseParser(true);
        storageConfig.SetTwoStageReadEnabled(false);
        testReadDataRequestWithIovecs(std::move(storageConfig), 4_KB);
    }

    PARAMETRIZED_TEST(ShouldUseExternalPayloadForReadDataRequest)
    {
        storageConfig.SetExternalReadDataPayload(true);
        for (auto iovecSize: std::vector<size_t>{124, 4_KB, 256_KB}) {
            testReadDataRequestWithIovecs(storageConfig, iovecSize);
        }
    }

    PARAMETRIZED_TEST(ShouldUseExternalPayloadWithIovecsForReadDataRequest)
    {
        storageConfig.SetExternalReadDataPayload(true);
        storageConfig.SetZeroCopyReadEnabled(true);
        for (auto iovecSize: std::vector<size_t>{124, 4_KB, 256_KB}) {
            testReadDataRequestWithIovecs(storageConfig, iovecSize);
        }
    }

    Y_UNIT_TEST(ShouldHandleToggleServiceState)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(fs, 1000);

        auto headers = service.InitSession(fs, "client");

        auto pingResponse = service.Ping();
        UNIT_ASSERT_EQUAL_C(
            NProto::EServiceState::SERVICE_STATE_RUNNING,
            pingResponse->Record.GetServiceState(),
            pingResponse->Record.ShortDebugString());

        NProtoPrivate::TToggleServiceStateRequest toggleRequest;
        toggleRequest.SetDesiredServiceState(
            NProto::EServiceState::SERVICE_STATE_STOPPING);
        TString buf;
        google::protobuf::util::MessageToJsonString(toggleRequest, &buf);
        service.ExecuteAction("toggleservicestate", buf);

        pingResponse = service.Ping();
        UNIT_ASSERT_EQUAL_C(
            NProto::EServiceState::SERVICE_STATE_STOPPING,
            pingResponse->Record.GetServiceState(),
            pingResponse->Record.ShortDebugString());
    }

    Y_UNIT_TEST(ShouldReadFakeDataWhenReadBlobDisabled)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(
            fs,
            1000,
            DefaultBlockSize,
            NProto::STORAGE_MEDIA_SSD);

        {
            NProto::TStorageConfig newConfig;
            newConfig.SetTwoStageReadEnabled(true);
            newConfig.SetReadBlobDisabled(true);
            const auto response =
                ExecuteChangeStorageConfig(std::move(newConfig), service);
            UNIT_ASSERT_VALUES_EQUAL(
                true,
                response.GetStorageConfig().GetTwoStageReadEnabled());
            TDispatchOptions options;
            env.GetRuntime().DispatchEvents(options, TDuration::Seconds(1));
        }

        auto headers = service.InitSession(fs, "client");

        ui64 nodeId =
            service
                .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
                ->Record.GetNode()
                .GetId();
        ui64 handle =
            service
                .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
                ->Record.GetHandle();

        TDynamicCountersPtr counters = new TDynamicCounters();
        InitCriticalEventsCounter(counters);
        auto fakeBlobWasRead = counters->GetCounter(
            "AppCriticalEvents/FakeBlobWasRead",
            true);
        UNIT_ASSERT_VALUES_EQUAL(0, fakeBlobWasRead->Val());

        TString data(1_MB, 'b');
        service.WriteData(headers, fs, nodeId, handle, 0, data);
        service.ReadData(headers, fs, nodeId, handle, 0, data.size());

        UNIT_ASSERT_VALUES_EQUAL(1, fakeBlobWasRead->Val());
    }

    Y_UNIT_TEST(ShouldNotZeroFillReadBufferWhenReadBlobDisabled)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(
            fs,
            1000,
            DefaultBlockSize,
            NProto::STORAGE_MEDIA_SSD);

        {
            NProto::TStorageConfig newConfig;
            newConfig.SetTwoStageReadEnabled(true);
            // Zero-copy read makes TReadDataActor work directly with our
            // buffers, which lets us see whether it touched them
            newConfig.SetZeroCopyReadEnabled(true);
            newConfig.SetReadBlobDisabled(true);
            const auto response =
                ExecuteChangeStorageConfig(std::move(newConfig), service);
            UNIT_ASSERT_VALUES_EQUAL(
                true,
                response.GetStorageConfig().GetReadBlobDisabled());
            TDispatchOptions options;
            env.GetRuntime().DispatchEvents(options, TDuration::Seconds(1));
        }

        auto headers = service.InitSession(fs, "client");

        ui64 nodeId =
            service
                .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
                ->Record.GetNode()
                .GetId();
        ui64 handle =
            service
                .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
                ->Record.GetHandle();

        TDynamicCountersPtr counters = new TDynamicCounters();
        InitCriticalEventsCounter(counters);
        auto fakeBlobWasRead =
            counters->GetCounter("AppCriticalEvents/FakeBlobWasRead", true);

        // Large aligned write goes directly to blobs => there will be no fresh
        // data in the DescribeData response
        const TString data(1_MB, 'b');
        service.WriteData(headers, fs, nodeId, handle, 0, data);

        const size_t iovecSize = 4_KB;
        TVector<TString> iovecs;
        for (size_t i = 0; i < data.size() / iovecSize; ++i) {
            iovecs.emplace_back(iovecSize, 'x');
        }

        auto response =
            service
                .ReadData(headers, fs, nodeId, handle, 0, data.size(), iovecs);

        UNIT_ASSERT_VALUES_EQUAL(1, fakeBlobWasRead->Val());
        UNIT_ASSERT_VALUES_EQUAL(data.size(), response->Record.GetLength());
        // Neither the data nor zeroes should have been written to the buffers
        const TString expected(data.size(), 'x');
        UNIT_ASSERT_C(
            expected == GetBufferFromIovecs(iovecs, data.size()),
            "read buffers were modified");
    }

    Y_UNIT_TEST(ShouldReadFakeDataWhenFakeDescribeDataEnabled)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(
            fs,
            1000,
            DefaultBlockSize,
            NProto::STORAGE_MEDIA_SSD);

        {
            NProto::TStorageConfig newConfig;
            newConfig.SetTwoStageReadEnabled(true);
            // Enabled fake DescribeData but forgot to set ReadBlobDisabled
            newConfig.SetFakeDescribeDataEnabled(true);
            const auto response =
                ExecuteChangeStorageConfig(std::move(newConfig), service);
            TDispatchOptions options;
            env.GetRuntime().DispatchEvents(options, TDuration::Seconds(1));
        }

        auto headers = service.InitSession(fs, "client");

        TDynamicCountersPtr counters = new TDynamicCounters();
        InitCriticalEventsCounter(counters);
        auto fakeBlobWasRead = counters->GetCounter(
            "AppCriticalEvents/FakeBlobWasRead",
            true);
        UNIT_ASSERT_VALUES_EQUAL(0, fakeBlobWasRead->Val());
        auto unexpectedFakeDescribeDataResponse = counters->GetCounter(
            "AppCriticalEvents/UnexpectedFakeDescribeDataResponse",
            true);
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            unexpectedFakeDescribeDataResponse->Val());

        service.SendReadDataRequest(headers, fs, 0, 0, 0, 1_MB);
        auto response = service.RecvReadDataResponse();
        // Misconfiguration: requests should hang until ReadBlobDisabled is
        // set
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            response->GetStatus(),
            response->GetErrorReason());

        UNIT_ASSERT_VALUES_EQUAL(0, fakeBlobWasRead->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, unexpectedFakeDescribeDataResponse->Val());

        {
            NProto::TStorageConfig newConfig;
            newConfig.SetTwoStageReadEnabled(true);
            newConfig.SetFakeDescribeDataEnabled(true);
            // Fix misconfiguration by setting ReadBlobDisabled
            newConfig.SetReadBlobDisabled(true);
            const auto response =
                ExecuteChangeStorageConfig(std::move(newConfig), service);
            TDispatchOptions options;
            env.GetRuntime().DispatchEvents(options, TDuration::Seconds(1));
        }

        headers = service.InitSession(fs, "client");

        // Should succeed because FakeDescribeDataEnabled and ReadBlobDisabled
        // are set
        service.ReadData(headers, fs, 0, 0, 0, 1_MB);

        UNIT_ASSERT_VALUES_EQUAL(1, fakeBlobWasRead->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, unexpectedFakeDescribeDataResponse->Val());
    }

    void DoShouldHitNodesCountLimit(bool strictFileSystemSizeEnforcementEnabled)
    {
        NProto::TStorageConfig config;

        const ui64 blockSize = 4_KB;
        const ui64 fsSize = 512;
        const ui32 sizeToNodeRatio = 64_KB;
        // Strict and non-strict filesystems enforce the allowed number of nodes
        // differently. Strict systems use the total filesystem size, while in
        // non-strict systems the limit is enforced per shard, based on the size
        // of each individual shard.
        const ui64 filesPerFs = (fsSize * blockSize) / sizeToNodeRatio;

        config.SetStrictFileSystemSizeEnforcementEnabled(
            strictFileSystemSizeEnforcementEnabled);
        config.SetSizeToNodesRatio(sizeToNodeRatio);
        config.SetDefaultNodesLimit(filesPerFs / 2);

        const TString fsId = "test";

        TTestEnv env({}, config);

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateFileStore(fsId, fsSize);

        if (strictFileSystemSizeEnforcementEnabled) {
            WaitForTabletStart(service);
        }

        THeaders headers = service.InitSession(fsId, "client");

        // Create maximum allowed number of files.
        for (ui64 i = 0; i < filesPerFs; ++i) {
            service.CreateNode(
                headers,
                TCreateNodeArgs::File(
                    RootNodeId,
                    TStringBuilder() << "file_" << i));
        }

        // Update statistics to have correct AggregateNodesCount
        if (strictFileSystemSizeEnforcementEnabled) {
            env.GetRuntime().AdvanceCurrentTime(TDuration::Seconds(15));
            NActors::TDispatchOptions options;
            options.FinalEvents.emplace_back(
                TDispatchOptions::TFinalEventCondition(
                    TEvIndexTabletPrivate::EvUpdateCounters, 2));
            env.GetRuntime().DispatchEvents(options);
        }

        service.SendCreateNodeRequest(
            headers,
            TCreateNodeArgs::File(RootNodeId, "too_many_files"));
        UNIT_ASSERT_EQUAL(
            E_FS_NOSPC,
            service.RecvCreateNodeResponse()->GetStatus());
    }

    Y_UNIT_TEST(ShouldHitNodesCountLimit)
    {
        DoShouldHitNodesCountLimit(false);
        DoShouldHitNodesCountLimit(true);
    }

    Y_UNIT_TEST(ShouldReturnEffectiveNodesCountFromStatFileStore)
    {
        constexpr ui64 sizeToNodesRatio = 64_KB;
        constexpr ui64 expectedNodesCount = 2ull * Max<ui32>();
        constexpr ui64 blocksCount =
            expectedNodesCount * sizeToNodesRatio / DefaultBlockSize;

        NProto::TStorageConfig config;
        config.SetSizeToNodesRatio(sizeToNodesRatio);

        TTestEnv env({}, config);
        const ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fsId = "test";
        service.CreateFileStore(fsId, blocksCount);
        const auto headers = service.InitSession(fsId, "client");

        const auto response = service.StatFileStore(headers, fsId);
        UNIT_ASSERT_VALUES_EQUAL(
            expectedNodesCount,
            response->Record.GetFileStore().GetNodesCount());
    }

    PARAMETRIZED_TEST(TestWriteWithExternalPayload)
    {
        storageConfig.SetExternalWriteDataPayloadEnabled(true);
        TTestEnv env({}, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(
            fs,
            1000,
            DefaultBlockSize,
            NProto::EStorageMediaKind::STORAGE_MEDIA_SSD);
        auto headers = service.InitSession(fs, "client");
        ui64 nodeId =
            service
                .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
                ->Record.GetNode()
                .GetId();

        ui64 handle =
            service
                .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
                ->Record.GetHandle();

        auto data = GenerateValidateData(64_KB);
        service.WriteData(headers, fs, nodeId, handle, 0, data);
        auto readDataResult = service.ReadData(
            headers,
            fs,
            nodeId,
            handle,
            0,
            data.size());
        UNIT_ASSERT_VALUES_EQUAL(
            data.size(),
            readDataResult->Record.GetBuffer().size());
        UNIT_ASSERT_VALUES_EQUAL(data, readDataResult->Record.GetBuffer());
    }

    PARAMETRIZED_TEST(ShouldDropThreeStageWriteToNodeRemovedMidWrite)
    {
        storageConfig.SetThreeStageWriteEnabled(true);
        storageConfig.SetThreeStageWriteThreshold(1);
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();

        TServiceClient service(env.GetRuntime(), nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(fs, 1000);

        auto headers = service.InitSession(fs, "client");
        ui64 nodeId = service
            .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
            ->Record.GetNode()
            .GetId();
        ui64 handle = service
            .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
            ->Record.GetHandle();

        // Hold the AddBlob that AddData produces: the blob is already in
        // BlobStorage, the index is not updated yet
        auto& runtime = env.GetRuntime();
        TAutoPtr<IEventHandle> heldAddBlob;
        runtime.SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);
                if (event->GetTypeRewrite() ==
                        TEvIndexTabletPrivate::EvAddBlobRequest &&
                    !heldAddBlob)
                {
                    heldAddBlob = event.Release();
                    return true;
                }
                return false;
            });

        const auto data = GenerateValidateData(DefaultBlockSize * BlockGroupSize);
        service.SendWriteDataRequest(headers, fs, nodeId, handle, 0, data);
        runtime.DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&]() { return !!heldAddBlob; }},
            TDuration::Seconds(1));
        UNIT_ASSERT(heldAddBlob);
        UNIT_ASSERT(runtime.GetCounter(TEvIndexTablet::EvAddDataRequest));

        // The file is removed while the write is in flight
        service.UnlinkNode(headers, RootNodeId, "file");
        service.DestroyHandle(headers, fs, nodeId, handle);

        runtime.SetEventFilter(TTestActorRuntimeBase::DefaultFilterFunc);
        runtime.Send(heldAddBlob.Release(), nodeIdx);

        // The write completes, the data is dropped together with the file
        auto response = service.RecvWriteDataResponse();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());

        service.SendGetNodeAttrRequest(headers, fs, RootNodeId, "file");
        auto attrs = service.RecvGetNodeAttrResponse();
        UNIT_ASSERT_VALUES_EQUAL(E_FS_NOENT, attrs->GetStatus());
    }

    Y_UNIT_TEST(ShouldGrowAndReuseReadActorPoolForParallelRequests)
    {
        NProto::TStorageConfig config;
        config.SetPermanentReadWriteDataActorsEnabled(true);
        config.SetTwoStageReadEnabled(true);
        config.SetTwoStageReadThreshold(1);
        TTestEnv env({}, config);

        const ui32 nodeIdx = env.AddDynamicNode();
        auto& runtime = env.GetRuntime();
        TServiceClient service(runtime, nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(fs, 1000);
        const auto headers = service.InitSession(fs, "client");
        const ui64 nodeId =
            service
                .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
                ->Record.GetNode()
                .GetId();
        const ui64 handle =
            service
                .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
                ->Record.GetHandle();

        auto counters = runtime.GetAppData(nodeIdx)
                            .Counters->FindSubgroup("counters", "filestore")
                            ->FindSubgroup("component", "service");
        UNIT_ASSERT(counters);
        auto poolSize = counters->FindCounter("ReadDataActorPoolSize");
        UNIT_ASSERT(poolSize);
        UNIT_ASSERT_VALUES_EQUAL(100, poolSize->GetAtomic());

        auto checkPoolSize = [&](ui32 expectedSize)
        {
            service.SendRequest(
                MakeStorageServiceId(),
                std::make_unique<TEvServicePrivate::TEvUpdateStats>());
            // Synchronize with the service after it publishes the pool size.
            service.GetNodeAttr(headers, fs, nodeId, "");
            UNIT_ASSERT_VALUES_EQUAL(expectedSize, poolSize->GetAtomic());
        };

        // Hold descriptions so every read in a batch needs its own worker.
        TVector<TAutoPtr<IEventHandle>> delayedResponses;
        bool delayResponses = true;
        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (delayResponses &&
                    event->GetTypeRewrite() ==
                        TEvIndexTablet::EvDescribeDataResponse)
                {
                    delayedResponses.emplace_back(event.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        ui32 batch = 0;
        ui32 expectedPoolSize = 100;
        for (const ui32 requestCount: {50, 200, 200, 50}) {
            ++batch;
            TString data;
            for (ui32 i = 0; i < requestCount; ++i) {
                data += TString(DefaultBlockSize, char(batch + i));
            }
            service.WriteData(headers, fs, nodeId, handle, 0, data);

            delayResponses = true;
            for (ui32 i = 0; i < requestCount; ++i) {
                service.SendRequest(
                    MakeStorageServiceId(),
                    service.CreateReadDataRequest(
                        headers,
                        fs,
                        nodeId,
                        handle,
                        ui64(i) * DefaultBlockSize,
                        DefaultBlockSize),
                    i);
            }

            runtime.DispatchEvents(
                TDispatchOptions{
                    .CustomFinalCondition =
                        [&]
                    {
                        return delayedResponses.size() == requestCount;
                    }},
                TDuration::Seconds(5));
            UNIT_ASSERT_VALUES_EQUAL(requestCount, delayedResponses.size());
            expectedPoolSize = Max(expectedPoolSize, requestCount);
            checkPoolSize(expectedPoolSize);

            delayResponses = false;
            for (auto& response: delayedResponses) {
                runtime.Send(response.Release(), nodeIdx);
            }
            delayedResponses.clear();

            // Use the cookie to check data when replies arrive out of order.
            for (ui32 i = 0; i < requestCount; ++i) {
                TAutoPtr<IEventHandle> event;
                runtime.GrabEdgeEventRethrow<TEvService::TEvReadDataResponse>(
                    event);
                UNIT_ASSERT(event->Cookie < requestCount);
                const auto* response =
                    event->Get<TEvService::TEvReadDataResponse>();
                UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
                UNIT_ASSERT_VALUES_EQUAL(
                    TString(DefaultBlockSize, char(batch + event->Cookie)),
                    response->Record.GetBuffer());
            }

            // Process worker releases before starting the next batch.
            checkPoolSize(expectedPoolSize);
        }
        runtime.SetObserverFunc(TTestActorRuntime::DefaultObserverFunc);
    }

    Y_UNIT_TEST(ShouldIgnoreLateReadBlobResponses)
    {
        NProto::TStorageConfig config;
        config.SetTwoStageReadEnabled(true);
        config.SetPermanentReadWriteDataActorsEnabled(true);
        TTestEnv env({}, config);

        const ui32 nodeIdx = env.AddDynamicNode();
        auto& runtime = env.GetRuntime();
        TServiceClient service(runtime, nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(fs, 1000);
        const auto headers = service.InitSession(fs, "client");
        const ui64 nodeId =
            service
                .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
                ->Record.GetNode()
                .GetId();
        const ui64 handle =
            service
                .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
                ->Record.GetHandle();

        // Five blob pieces: one fails to trigger fallback, four are delayed.
        const TString firstData(DefaultBlockSize * BlockGroupSize * 5, 'A');
        service.WriteData(headers, fs, nodeId, handle, 0, firstData);

        TActorId readActor;
        ui32 startedReads = 0;
        ui32 pendingBlobResponses = 0;
        ui32 secondReadBlobResponses = 0;
        ui32 fallbackRequests = 0;
        bool failedBlob = false;
        TVector<TAutoPtr<IEventHandle>> delayedBlobs;

        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                const auto type = event->GetTypeRewrite();

                // Track which read we are in
                if (type == TEvServicePrivate::EvStartReadData) {
                    if (!readActor) {
                        readActor = event->Recipient;
                    }
                    UNIT_ASSERT_VALUES_EQUAL(readActor, event->Recipient);
                    ++startedReads;
                }

                if (type == TEvService::EvReadDataRequest &&
                    event->Sender == readActor)
                {
                    ++fallbackRequests;
                }

                if (event->Recipient != readActor) {
                    return TTestActorRuntime::DefaultObserverFunc(event);
                }

                // We are handling the first read request
                if (startedReads == 1) {
                    if (type == TEvIndexTablet::EvDescribeDataResponse) {
                        using TResponse =
                            TEvIndexTablet::TEvDescribeDataResponse;
                        // Ensure we will have 5 responses. The first will be
                        // failed, other four delivered later at different
                        // points
                        pendingBlobResponses =
                            event->Get<TResponse>()->Record.BlobPiecesSize();
                        UNIT_ASSERT_VALUES_EQUAL(5, pendingBlobResponses);
                    }

                    if (type == TEvBlobStorage::EvGetResult) {
                        UNIT_ASSERT(pendingBlobResponses > 0);
                        --pendingBlobResponses;
                        if (!failedBlob) {
                            // The first blob result which we fail to trigger
                            // fallback
                            event->Get<TEvBlobStorage::TEvGetResult>()->Status =
                                NKikimrProto::ERROR;
                            failedBlob = true;
                        } else {
                            delayedBlobs.emplace_back(event.Release());
                            return TTestActorRuntime::EEventAction::DROP;
                        }
                    }
                }

                if (startedReads == 2) {
                    if (type == TEvIndexTablet::EvDescribeDataResponse) {
                        // Deliver an old reply before processing the
                        // description.
                        runtime.Send(delayedBlobs[1].Release(), nodeIdx);
                    }

                    if (type == TEvBlobStorage::EvGetResult) {
                        ++secondReadBlobResponses;
                        if (secondReadBlobResponses == 1) {
                            // Deliver an old reply before the first new blob.
                            runtime.Send(delayedBlobs[2].Release(), nodeIdx);
                        } else if (secondReadBlobResponses == 2) {
                            // Deliver the old error between two new blob
                            // replies.
                            runtime.Send(delayedBlobs[3].Release(), nodeIdx);
                        }
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        // Start the first read. Its first readblob response will fail, and
        // all other responses will be accumulated
        auto response =
            service.ReadData(headers, fs, nodeId, handle, 0, firstData.size());
        UNIT_ASSERT_VALUES_EQUAL(firstData, response->Record.GetBuffer());

        // Wait for all blob replies. The runtime dispatches on the test thread,
        // so the observer-updated counter needs no locking.
        if (pendingBlobResponses) {
            runtime.DispatchEvents(TDispatchOptions{
                .CustomFinalCondition = [&]()
                {
                    return pendingBlobResponses == 0;
                }});
        }
        UNIT_ASSERT_VALUES_EQUAL(0, pendingBlobResponses);
        UNIT_ASSERT(failedBlob);
        UNIT_ASSERT_VALUES_EQUAL(4, delayedBlobs.size());
        UNIT_ASSERT_VALUES_EQUAL(1, fallbackRequests);

        // Both successful and failed old replies must be ignored.
        // Delayed error response should not trigger another fallback request
        delayedBlobs.back()->Get<TEvBlobStorage::TEvGetResult>()->Status =
            NKikimrProto::ERROR;

        // Write second data. This also syncs release of the read actor.
        const TString secondData(firstData.size(), 'B');
        service.WriteData(headers, fs, nodeId, handle, 0, secondData);

        // Deliver one old reply while the read actor is idle.
        runtime.Send(delayedBlobs[0].Release(), nodeIdx);

        // Deliver the remaining old replies at different points in this read.
        response =
            service.ReadData(headers, fs, nodeId, handle, 0, secondData.size());

        UNIT_ASSERT_VALUES_EQUAL(2, startedReads);
        UNIT_ASSERT_VALUES_EQUAL(secondData, response->Record.GetBuffer());
        UNIT_ASSERT_VALUES_EQUAL(1, fallbackRequests);
        runtime.SetObserverFunc(TTestActorRuntime::DefaultObserverFunc);
    }

    Y_UNIT_TEST(ShouldGrowAndReuseWriteActorPoolForParallelRequests)
    {
        NProto::TStorageConfig config;
        config.SetPermanentReadWriteDataActorsEnabled(true);
        config.SetThreeStageWriteEnabled(true);
        config.SetThreeStageWriteThreshold(1);
        config.SetAddingUnconfirmedDataEnabled(false);
        TTestEnv env({}, config);

        const ui32 nodeIdx = env.AddDynamicNode();
        auto& runtime = env.GetRuntime();
        TServiceClient service(runtime, nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(fs, 1000);
        const auto headers = service.InitSession(fs, "client");
        const ui64 nodeId =
            service
                .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
                ->Record.GetNode()
                .GetId();
        const ui64 handle =
            service
                .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
                ->Record.GetHandle();

        auto counters = runtime.GetAppData(nodeIdx).Counters
                            ->FindSubgroup("counters", "filestore")
                            ->FindSubgroup("component", "service");
        UNIT_ASSERT(counters);
        auto poolSize = counters->FindCounter("WriteDataActorPoolSize");
        UNIT_ASSERT(poolSize);
        UNIT_ASSERT_VALUES_EQUAL(100, poolSize->GetAtomic());

        auto checkPoolSize = [&](ui32 expectedSize)
        {
            service.SendRequest(
                MakeStorageServiceId(),
                std::make_unique<TEvServicePrivate::TEvUpdateStats>());
            // Synchronize with the service after it publishes the pool size.
            service.GetNodeAttr(headers, fs, nodeId, "");
            UNIT_ASSERT_VALUES_EQUAL(expectedSize, poolSize->GetAtomic());
        };

        // Keep every worker busy until the entire batch has started. Merely
        // sending requests asynchronously could allow reuse within a batch.
        TVector<TAutoPtr<IEventHandle>> delayedResponses;
        bool delayResponses = true;
        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (delayResponses && event->GetTypeRewrite() ==
                    TEvIndexTablet::EvGenerateBlobIdsResponse)
                {
                    delayedResponses.emplace_back(event.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        ui32 batch = 0;
        ui32 expectedPoolSize = 100;
        for (const ui32 requestCount: {50, 200, 200, 50}) {
            delayResponses = true;
            ++batch;
            TString expectedData;
            for (ui32 i = 0; i < requestCount; ++i) {
                const TString data(DefaultBlockSize, char(batch + i));
                expectedData += data;
                service.SendWriteDataRequest(
                    headers,
                    fs,
                    nodeId,
                    handle,
                    ui64(i) * DefaultBlockSize,
                    data);
            }

            runtime.DispatchEvents(
                TDispatchOptions{
                    .CustomFinalCondition = [&] {
                        return delayedResponses.size() == requestCount;
                    }},
                TDuration::Seconds(5));
            UNIT_ASSERT_VALUES_EQUAL(requestCount, delayedResponses.size());
            expectedPoolSize = Max(expectedPoolSize, requestCount);
            checkPoolSize(expectedPoolSize);

            // Stop intercepting replies before replaying them through the
            // tablet proxy, allowing all writes to finish.
            delayResponses = false;
            for (auto& response: delayedResponses) {
                runtime.Send(response.Release(), nodeIdx);
            }
            delayedResponses.clear();
            for (ui32 i = 0; i < requestCount; ++i) {
                UNIT_ASSERT_VALUES_EQUAL(
                    S_OK,
                    service.RecvWriteDataResponse()->GetStatus());
            }

            // Readback also lets the service process worker releases before
            // the next batch checks that the grown pool is reused.
            UNIT_ASSERT_VALUES_EQUAL(
                expectedData,
                service.ReadData(
                           headers,
                           fs,
                           nodeId,
                           handle,
                           0,
                           expectedData.size())
                    ->Record.GetBuffer());
            checkPoolSize(expectedPoolSize);
        }
        runtime.SetObserverFunc(TTestActorRuntime::DefaultObserverFunc);
    }

    Y_UNIT_TEST(ShouldIgnoreLateWriteBlobResponses)
    {
        NProto::TStorageConfig config;
        config.SetThreeStageWriteEnabled(true);
        config.SetThreeStageWriteThreshold(1);
        config.SetAddingUnconfirmedDataEnabled(false);
        config.SetPermanentReadWriteDataActorsEnabled(true);
        TTestEnv env({}, config);

        const ui32 nodeIdx = env.AddDynamicNode();
        auto& runtime = env.GetRuntime();
        TServiceClient service(runtime, nodeIdx);
        const TString fs = "test";
        service.CreateFileStore(fs, 1000);
        const auto headers = service.InitSession(fs, "client");
        const ui64 nodeId =
            service
                .CreateNode(headers, TCreateNodeArgs::File(RootNodeId, "file"))
                ->Record.GetNode()
                .GetId();
        const ui64 handle =
            service
                .CreateHandle(headers, fs, nodeId, "", TCreateHandleArgs::RDWR)
                ->Record.GetHandle();

        TActorId writeActor;
        ui64 firstCookie = 0;
        ui32 startedWrites = 0;
        ui32 pendingBlobResponses = 0;
        ui32 secondWriteBlobResponses = 0;
        ui32 fallbackRequests = 0;
        ui32 addDataRequests = 0;
        bool failedBlob = false;
        TVector<TAutoPtr<IEventHandle>> delayedBlobs;

        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                const auto type = event->GetTypeRewrite();
                if (type == TEvServicePrivate::EvStartWriteData) {
                    if (!writeActor) {
                        writeActor = event->Recipient;
                    }
                    UNIT_ASSERT_VALUES_EQUAL(writeActor, event->Recipient);
                    ++startedWrites;
                }
                if (event->Sender == writeActor) {
                    if (type == TEvIndexTablet::EvGenerateBlobIdsRequest) {
                        if (startedWrites == 1) {
                            firstCookie = event->Cookie;
                        } else {
                            UNIT_ASSERT(firstCookie != event->Cookie);
                        }
                    } else if (type == TEvService::EvWriteDataRequest) {
                        ++fallbackRequests;
                    } else if (type == TEvIndexTablet::EvAddDataRequest) {
                        ++addDataRequests;
                    }
                }
                if (event->Recipient != writeActor) {
                    return TTestActorRuntime::DefaultObserverFunc(event);
                }

                if (startedWrites == 1) {
                    if (type == TEvIndexTablet::EvGenerateBlobIdsResponse) {
                        const auto& record = event->Get<
                            TEvIndexTablet::TEvGenerateBlobIdsResponse>()->Record;
                        UNIT_ASSERT(!record.GetUnconfirmedFlowEnabled());
                        pendingBlobResponses = record.BlobsSize();
                        UNIT_ASSERT_VALUES_EQUAL(4, pendingBlobResponses);
                    }
                    if (type == TEvBlobStorage::EvPutResult) {
                        UNIT_ASSERT(pendingBlobResponses > 0);
                        --pendingBlobResponses;
                        auto* msg = event->Get<TEvBlobStorage::TEvPutResult>();
                        if (!failedBlob) {
                            // Fail one put to trigger fallback; retain the rest.
                            msg->Status = NKikimrProto::ERROR;
                            failedBlob = true;
                        } else {
                            delayedBlobs.push_back(event.Release());
                            return TTestActorRuntime::EEventAction::DROP;
                        }
                    }
                }

                if (startedWrites == 2) {
                    if (type == TEvIndexTablet::EvGenerateBlobIdsResponse) {
                        UNIT_ASSERT_VALUES_EQUAL(
                            2,
                            event->Get<TEvIndexTablet::TEvGenerateBlobIdsResponse>()
                                ->Record.BlobsSize());
                        // Deliver an old reply before B's blob state has
                        // been initialized.
                        runtime.Send(delayedBlobs[1].Release(), nodeIdx);
                    }
                    if (type == TEvBlobStorage::EvPutResult) {
                        if (++secondWriteBlobResponses == 2) {
                            // Deliver an old error between B's two put replies.
                            runtime.Send(delayedBlobs[2].Release(), nodeIdx);
                        }
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        // Four blobs: the first reply fails, the other three are delayed.
        const TString firstData(DefaultBlockSize * BlockGroupSize * 4, 'A');
        service.WriteData(headers, fs, nodeId, handle, 0, firstData);
        if (pendingBlobResponses) {
            runtime.DispatchEvents(TDispatchOptions{
                .CustomFinalCondition = [&] {
                    return pendingBlobResponses == 0;
                }});
        }
        UNIT_ASSERT_VALUES_EQUAL(0, pendingBlobResponses);
        UNIT_ASSERT_VALUES_EQUAL(3, delayedBlobs.size());
        UNIT_ASSERT_VALUES_EQUAL(1, fallbackRequests);
        UNIT_ASSERT_VALUES_EQUAL(0, addDataRequests);

        // Readback also lets the service process the write actor's release.
        UNIT_ASSERT_VALUES_EQUAL(
            firstData,
            service.ReadData(headers, fs, nodeId, handle, 0, firstData.size())
                ->Record.GetBuffer());
        // Deliver one old reply while the worker is idle.
        runtime.Send(delayedBlobs[0].Release(), nodeIdx);

        // Deliver the remaining old success/error replies during the second
        // write.
        delayedBlobs[2]->Get<TEvBlobStorage::TEvPutResult>()->Status =
            NKikimrProto::ERROR;
        const TString secondData(DefaultBlockSize * BlockGroupSize * 2, 'B');
        service.WriteData(headers, fs, nodeId, handle, 0, secondData);
        UNIT_ASSERT_VALUES_EQUAL(2, startedWrites);
        UNIT_ASSERT_VALUES_EQUAL(2, secondWriteBlobResponses);
        UNIT_ASSERT_VALUES_EQUAL(1, fallbackRequests);
        UNIT_ASSERT_VALUES_EQUAL(1, addDataRequests);
        UNIT_ASSERT_VALUES_EQUAL(
            secondData,
            service.ReadData(headers, fs, nodeId, handle, 0, secondData.size())
                ->Record.GetBuffer());
        runtime.SetObserverFunc(TTestActorRuntime::DefaultObserverFunc);
    }
}

#undef PARAMETRIZED_TEST

}   // namespace NCloud::NFileStore::NStorage
