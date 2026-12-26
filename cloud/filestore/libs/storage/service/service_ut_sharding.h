#pragma once

#include "cloud/filestore/libs/storage/api/ss_proxy.h"

#include <cloud/filestore/libs/storage/api/tablet.h>
#include <cloud/filestore/libs/storage/tablet/events/tablet_private.h>
#include <cloud/filestore/libs/storage/testlib/service_client.h>
#include <cloud/filestore/libs/storage/testlib/test_env.h>

#include <contrib/ydb/library/actors/interconnect/types.h>

#include <google/protobuf/util/json_util.h>

#include <util/generic/fwd.h>
#include <util/generic/size_literals.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;
using namespace NKikimr;

////////////////////////////////////////////////////////////////////////////////

struct TShardedFileSystemConfig
{
    const TString FsId = "test";
    const TString Shard1Id = FsId + "_s1";
    const TString Shard2Id = FsId + "_s2";
    const ui64 ShardBlockCount = 1'000;
    const ui64 MainFsBlockCount = ShardBlockCount * 2;

    TVector<TString> ShardIds() const
    {
        return {Shard1Id, Shard2Id};
    }

    TVector<TString> MainAndShardIds() const
    {
        return {FsId, Shard1Id, Shard2Id};
    }
};

struct TFileSystemInfo
{
    ui64 MainTabletId = -1;
    ui64 Shard1TabletId = -1;
    ui64 Shard2TabletId = -1;
    TActorId MainTabletActorId;
    TActorId Shard1ActorId;
    TActorId Shard2ActorId;
};

static TFileSystemInfo CreateFileSystem(
    TServiceClient& service,
    const TShardedFileSystemConfig& fsConfig)
{
    TFileSystemInfo info;
    bool configureShardsRequestObserved = false;
    auto prevFilter = service.AccessRuntime().SetEventFilter(
        [&](auto& runtime, TAutoPtr<IEventHandle>& event)
        {
            Y_UNUSED(runtime);
            switch (event->GetTypeRewrite()) {
                case TEvSSProxy::EvDescribeFileStoreResponse: {
                    using TDesc = TEvSSProxy::TEvDescribeFileStoreResponse;
                    const auto* msg = event->Get<TDesc>();
                    const auto& desc =
                        msg->PathDescription.GetFileStoreDescription();
                    if (desc.GetConfig().GetFileSystemId() == fsConfig.FsId) {
                        info.MainTabletId = desc.GetIndexTabletId();
                    }
                    if (desc.GetConfig().GetFileSystemId() == fsConfig.Shard1Id)
                    {
                        info.Shard1TabletId = desc.GetIndexTabletId();
                    }
                    if (desc.GetConfig().GetFileSystemId() == fsConfig.Shard2Id)
                    {
                        info.Shard2TabletId = desc.GetIndexTabletId();
                    }

                    break;
                }

                case TEvIndexTablet::EvConfigureAsShardRequest: {
                    using R = TEvIndexTablet::TEvConfigureAsShardRequest;
                    const auto* msg = event->Get<R>();
                    if (fsConfig.Shard1Id == msg->Record.GetFileSystemId()) {
                        info.Shard1ActorId = event->Recipient;
                    }
                    if (fsConfig.Shard2Id == msg->Record.GetFileSystemId()) {
                        info.Shard2ActorId = event->Recipient;
                    }
                    break;
                }

                case TEvIndexTablet::EvConfigureShardsRequest: {
                    configureShardsRequestObserved = true;
                    break;
                }

                case TEvIndexTabletPrivate::EvLoadCompactionMapChunkRequest: {
                    // The first tablet to start after ConfigureShards
                    // request is sent is the main tablet (after suiciding)
                    if (configureShardsRequestObserved) {
                        info.MainTabletActorId = event->Recipient;
                    }
                    break;
                }
            }

            return false;
        });

    service.CreateFileStore(fsConfig.FsId, fsConfig.MainFsBlockCount);

    service.AccessRuntime().DispatchEvents(
        {.CustomFinalCondition = [&]() -> bool
         {
             return static_cast<bool>(info.MainTabletActorId);
         }});

    service.AccessRuntime().SetEventFilter(prevFilter);

    UNIT_ASSERT_VALUES_UNEQUAL(-1, info.MainTabletId);
    UNIT_ASSERT_VALUES_UNEQUAL(-1, info.Shard1TabletId);
    UNIT_ASSERT_VALUES_UNEQUAL(-1, info.Shard2TabletId);
    UNIT_ASSERT(info.MainTabletActorId);
    UNIT_ASSERT(info.Shard1ActorId);
    UNIT_ASSERT(info.Shard2ActorId);

    return info;
}

inline NProtoPrivate::TDescribeSessionsResponse DescribeSessions(
    TServiceClient& service,
    const TString& fsId)
{
    NProtoPrivate::TDescribeSessionsRequest request;
    request.SetFileSystemId(fsId);

    TString buf;
    google::protobuf::util::MessageToJsonString(request, &buf);
    auto jsonResponse = service.ExecuteAction("describesessions", buf);
    NProtoPrivate::TDescribeSessionsResponse response;
    UNIT_ASSERT(google::protobuf::util::JsonStringToMessage(
        jsonResponse->Record.GetOutput(),
        &response).ok());
    return response;
}

// Sends ConfigureAsShard with IsFastShard to the shard: it switches to
// adapter mode. The main tablet isn't told about it.
inline void ConfigureShardInAdapterMode(
    TServiceClient& service,
    const TString& shardId,
    ui32 shardNo)
{
    NProtoPrivate::TConfigureAsShardRequest request;
    request.SetFileSystemId(shardId);
    request.SetIsFastShard(true);
    request.MutableFastShardConfig()->MutableMemConfig();
    request.SetShardNo(shardNo);

    TString buf;
    google::protobuf::util::MessageToJsonString(request, &buf);
    auto jsonResponse = service.ExecuteAction("configureasshard", buf);
    NProtoPrivate::TConfigureAsShardResponse response;
    UNIT_ASSERT(google::protobuf::util::JsonStringToMessage(
        jsonResponse->Record.GetOutput(), &response).ok());
    UNIT_ASSERT_VALUES_EQUAL_C(
        S_OK,
        response.GetError().GetCode(),
        response.GetError().GetMessage());
}

}   // namespace NCloud::NFileStore::NStorage

////////////////////////////////////////////////////////////////////////////////

#define CREATE_ENV_AND_SHARDED_FILESYSTEM()                                   \
    /* Enable automatic shard creation */                                     \
    config.SetAutomaticShardCreationEnabled(true);                            \
    config.SetAutomaticallyCreatedShardSize(fsConfig.ShardBlockCount * 4_KB); \
    config.SetShardAllocationUnit(fsConfig.ShardBlockCount * 4_KB);           \
                                                                              \
    TTestEnv env({}, config);                                                 \
                                                                              \
    ui32 nodeIdx = env.AddDynamicNode();                                      \
                                                                              \
    TServiceClient service(env.GetRuntime(), nodeIdx);                        \
    auto fsInfo = CreateFileSystem(service, fsConfig);                        \
    Y_UNUSED(fsInfo);                                                         \
    // CREATE_ENV_AND_SHARDED_FILESYSTEM
