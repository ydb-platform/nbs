#include "service.h"
#include "service_private.h"
#include "service_ut_helpers.h"
#include "service_ut_sharding.h"

#include <cloud/filestore/libs/storage/api/tablet.h>
#include <cloud/filestore/libs/storage/tablet/events/tablet_private.h>
#include <cloud/filestore/libs/storage/testlib/service_client.h>
#include <cloud/filestore/libs/storage/testlib/tablet_client.h>
#include <cloud/filestore/libs/storage/testlib/test_env.h>
#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <cloud/storage/core/libs/common/error.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/hash.h>
#include <util/generic/set.h>
#include <util/generic/size_literals.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;
using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

// Returns the sessions of the filesystem by their ids.
THashMap<TString, NProtoPrivate::TTabletSessionInfo> DescribeSessionsById(
    TServiceClient& service,
    const TString& fsId)
{
    THashMap<TString, NProtoPrivate::TTabletSessionInfo> sessions;
    const auto response = DescribeSessions(service, fsId);
    for (const auto& session: response.GetSessions()) {
        sessions[session.GetSessionId()] = session;
    }
    return sessions;
}

// Sends SyncSessionsRequest to the main tablet and returns the error of the
// response, which comes when the sync has processed all the shards.
NProto::TError TrySyncSessions(
    TTestEnv& env,
    ui32 nodeIdx,
    ui64 mainTabletId)
{
    using TRequest = TEvIndexTabletPrivate::TEvSyncSessionsRequest;
    using TResponse = TEvIndexTabletPrivate::TEvSyncSessionsResponse;

    TIndexTabletClient mainTablet(
        env.GetRuntime(),
        nodeIdx,
        mainTabletId,
        {}, // config
        false // updateConfig
    );

    mainTablet.SendRequest(std::make_unique<TRequest>());
    auto response = mainTablet.RecvResponse<TResponse>();
    return response->GetError();
}

void SyncSessions(TTestEnv& env, ui32 nodeIdx, ui64 mainTabletId)
{
    const auto error = TrySyncSessions(env, nodeIdx, mainTabletId);
    UNIT_ASSERT_C(!HasError(error), FormatError(error));
}

// Sends DestroySessionInternal to the shard tablet. The main tablet keeps the
// session.
void DestroySessionInShard(
    TTestEnv& env,
    ui32 nodeIdx,
    ui64 shardTabletId,
    const THeaders& headers)
{
    TIndexTabletClient shard(
        env.GetRuntime(),
        nodeIdx,
        shardTabletId,
        {}, // config
        false // updateConfig
    );
    shard.SetHeaders(headers.ClientId, headers.SessionId, 0);
    shard.DestroySessionInternal();
}

// An event filter which records how the sessions go to the shards. It doesn't
// drop the events.
struct TShardSessionRequests
{
    // the shards which CreateSession is sent to (a request per session)
    TSet<TString> ShardsWithCreateSession;
    // the shards which SyncShardSessions is sent to (a request per shard)
    TSet<TString> ShardsWithSyncShardSessions;
    // SyncShardSessionsBatch requests: one per batch of the sync
    ui32 BatchCount = 0;

    bool OnEvent(const TString& mainFsId, TAutoPtr<IEventHandle>& event)
    {
        switch (event->GetTypeRewrite()) {
            case TEvIndexTablet::EvCreateSessionInternalRequest: {
                using TRequest =
                    TEvIndexTablet::TEvCreateSessionInternalRequest;
                const auto& fsId =
                    event->Get<TRequest>()->Record.GetFileSystemId();
                if (fsId != mainFsId) {
                    ShardsWithCreateSession.insert(fsId);
                }
                break;
            }

            case TEvIndexTablet::EvSyncShardSessionsRequest: {
                using TRequest = TEvIndexTablet::TEvSyncShardSessionsRequest;
                ShardsWithSyncShardSessions.insert(
                    event->Get<TRequest>()->Record.GetFileSystemId());
                break;
            }

            case TEvIndexTabletPrivate::EvSyncShardSessionsBatchRequest: {
                ++BatchCount;
                break;
            }
        }

        return false;
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TStorageServiceShardingSessionsTest)
{
    Y_UNIT_TEST(ShouldSyncShardSessionsInBatches)
    {
        NProto::TStorageConfig config;
        config.SetLazyShardSessionsEnabled(true);
        // 2 shards, 1 shard in a batch: the sync has 2 batches
        config.SetSyncShardSessionsBatchSize(1);

        TShardedFileSystemConfig fsConfig;
        CREATE_ENV_AND_SHARDED_FILESYSTEM();

        TShardSessionRequests requests;
        env.GetRuntime().SetEventFilter(
            [&] (auto& runtime, TAutoPtr<IEventHandle>& event) {
                Y_UNUSED(runtime);
                return requests.OnEvent(fsConfig.FsId, event);
            });

        auto headers1 = service.InitSession(fsConfig.FsId, "client1");
        auto headers2 = service.InitSession(fsConfig.FsId, "client2");

        for (const auto& shardId: fsConfig.ShardIds()) {
            const auto sessions = DescribeSessionsById(service, shardId);
            UNIT_ASSERT_VALUES_EQUAL_C(2, sessions.size(), shardId);
            UNIT_ASSERT_C(sessions.contains(headers1.SessionId), shardId);
            UNIT_ASSERT_C(sessions.contains(headers2.SessionId), shardId);
        }

        // Shard 1 restarts and loads its sessions as orphans: the sync should
        // recover both.
        TIndexTabletClient shard1(
            env.GetRuntime(),
            nodeIdx,
            fsInfo.Shard1TabletId,
            {}, // config
            false // updateConfig
        );
        shard1.RebootTablet();
        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));

        {
            const auto sessions =
                DescribeSessionsById(service, fsConfig.Shard1Id);
            UNIT_ASSERT_VALUES_EQUAL(2, sessions.size());
            for (const auto& [sessionId, session]: sessions) {
                UNIT_ASSERT_C(session.GetIsOrphan(), sessionId);
            }
        }

        // Shard 2 loses the session of client2: the sync should create it.
        DestroySessionInShard(env, nodeIdx, fsInfo.Shard2TabletId, headers2);

        {
            const auto sessions =
                DescribeSessionsById(service, fsConfig.Shard2Id);
            UNIT_ASSERT_VALUES_EQUAL(1, sessions.size());
            UNIT_ASSERT(sessions.contains(headers1.SessionId));
        }

        // Batch 1: shard 1 describes 2 orphans and gets both sessions.
        // Batch 2: shard 2 describes the session of client1 and gets the one
        // of client2.
        requests = {};
        SyncSessions(env, nodeIdx, fsInfo.MainTabletId);

        // each shard gets its sessions in SyncShardSessions, not in
        // CreateSession requests
        UNIT_ASSERT_VALUES_EQUAL(0, requests.ShardsWithCreateSession.size());
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            requests.ShardsWithSyncShardSessions.size());
        UNIT_ASSERT_VALUES_EQUAL(2, requests.BatchCount);

        {
            const auto sessions =
                DescribeSessionsById(service, fsConfig.Shard1Id);
            UNIT_ASSERT_VALUES_EQUAL(2, sessions.size());
            for (const auto& [sessionId, session]: sessions) {
                UNIT_ASSERT_C(!session.GetIsOrphan(), sessionId);
            }
        }

        {
            const auto sessions =
                DescribeSessionsById(service, fsConfig.Shard2Id);
            UNIT_ASSERT_VALUES_EQUAL(2, sessions.size());
            UNIT_ASSERT(sessions.contains(headers1.SessionId));
            UNIT_ASSERT(sessions.contains(headers2.SessionId));
        }
    }

    Y_UNIT_TEST(ShouldSendSessionsToShardInAdapterMode)
    {
        NProto::TStorageConfig config;
        config.SetLazyShardSessionsEnabled(true);

        TShardedFileSystemConfig fsConfig;
        CREATE_ENV_AND_SHARDED_FILESYSTEM();

        // Shard 1 in adapter mode responds to DescribeSessions with no
        // sessions and to SyncShardSessions with S_OK, and stores nothing.
        ConfigureShardInAdapterMode(service, fsConfig.Shard1Id, 1);

        service.InitSession(fsConfig.FsId, "client");
        SyncSessions(env, nodeIdx, fsInfo.MainTabletId);

        TShardSessionRequests requests;
        env.GetRuntime().SetEventFilter(
            [&] (auto& runtime, TAutoPtr<IEventHandle>& event) {
                Y_UNUSED(runtime);
                return requests.OnEvent(fsConfig.FsId, event);
            });

        // One batch with both shards (the default batch size). Shard 1
        // describes no sessions again, so the sync sends it the session in
        // SyncShardSessions. Shard 2 describes the session and gets nothing.
        SyncSessions(env, nodeIdx, fsInfo.MainTabletId);

        UNIT_ASSERT_VALUES_EQUAL(
            TSet<TString>{fsConfig.Shard1Id},
            requests.ShardsWithSyncShardSessions);
        UNIT_ASSERT_VALUES_EQUAL(0, requests.ShardsWithCreateSession.size());
        UNIT_ASSERT_VALUES_EQUAL(1, requests.BatchCount);
    }

    Y_UNIT_TEST(ShouldSendSessionToShardWhichIsBehind)
    {
        NProto::TStorageConfig config;
        config.SetLazyShardSessionsEnabled(true);

        TShardedFileSystemConfig fsConfig;
        CREATE_ENV_AND_SHARDED_FILESYSTEM();

        // Two mounts of one session, seqno 0 and 1, both write: MaxRwSeqNo is
        // 1 in the main tablet and in the shards.
        auto headers = service.InitSession(fsConfig.FsId, "client");
        service.InitSession(
            fsConfig.FsId,
            "client",
            "",     // checkpointId
            true,   // restoreClientSession
            1);     // sessionSeqNo

        // Shard 2 falls behind: DestroySessionInternal with seqno 1 (the
        // latest mount which writes) destroys the whole session there, and
        // InitSession creates it with seqno 0, so MaxRwSeqNo is 0.
        TIndexTabletClient shard2(
            env.GetRuntime(),
            nodeIdx,
            fsInfo.Shard2TabletId,
            {}, // config
            false // updateConfig
        );
        shard2.SetHeaders(headers.ClientId, headers.SessionId, 1);
        shard2.DestroySessionInternal();
        shard2.InitSession(headers.ClientId, headers.SessionId);

        auto getMaxRwSeqNo = [&] (const TString& shardId) {
            auto sessions = DescribeSessionsById(service, shardId);
            UNIT_ASSERT_C(sessions.contains(headers.SessionId), shardId);
            return sessions[headers.SessionId].GetMaxRwSeqNo();
        };

        UNIT_ASSERT_VALUES_EQUAL(1, getMaxRwSeqNo(fsConfig.Shard1Id));
        UNIT_ASSERT_VALUES_EQUAL(0, getMaxRwSeqNo(fsConfig.Shard2Id));

        TShardSessionRequests requests;
        env.GetRuntime().SetEventFilter(
            [&] (auto& runtime, TAutoPtr<IEventHandle>& event) {
                Y_UNUSED(runtime);
                return requests.OnEvent(fsConfig.FsId, event);
            });

        // Shard 1 describes MaxRwSeqNo 1, as in the main tablet: it gets
        // nothing. Shard 2 describes 0 < 1: it gets the mount with seqno 1.
        SyncSessions(env, nodeIdx, fsInfo.MainTabletId);

        UNIT_ASSERT_VALUES_EQUAL(
            TSet<TString>{fsConfig.Shard2Id},
            requests.ShardsWithSyncShardSessions);

        UNIT_ASSERT_VALUES_EQUAL(1, getMaxRwSeqNo(fsConfig.Shard1Id));
        UNIT_ASSERT_VALUES_EQUAL(1, getMaxRwSeqNo(fsConfig.Shard2Id));
    }

    Y_UNIT_TEST(ShouldSyncOtherShardsIfShardFailsToDescribeSessions)
    {
        NProto::TStorageConfig config;
        config.SetLazyShardSessionsEnabled(true);
        // 2 shards, 1 shard in a batch: the sync has 2 batches
        config.SetSyncShardSessionsBatchSize(1);

        TShardedFileSystemConfig fsConfig;
        CREATE_ENV_AND_SHARDED_FILESYSTEM();

        auto headers = service.InitSession(fsConfig.FsId, "client");

        // both shards lose the session: the sync should create it in each
        DestroySessionInShard(env, nodeIdx, fsInfo.Shard1TabletId, headers);
        DestroySessionInShard(env, nodeIdx, fsInfo.Shard2TabletId, headers);

        // The filter doesn't deliver DescribeSessions to shard 1 and responds
        // to it with E_IO.
        bool failDescribeSessions = true;
        TShardSessionRequests requests;
        env.GetRuntime().SetEventFilter(
            [&] (auto& runtime, TAutoPtr<IEventHandle>& event) {
                using TRequest = TEvIndexTablet::TEvDescribeSessionsRequest;
                using TResponse = TEvIndexTablet::TEvDescribeSessionsResponse;

                const bool describeShard1 =
                    event->GetTypeRewrite()
                        == TEvIndexTablet::EvDescribeSessionsRequest
                    && event->Get<TRequest>()->Record.GetFileSystemId()
                        == fsConfig.Shard1Id;
                if (failDescribeSessions && describeShard1) {
                    runtime.Send(
                        new IEventHandle(
                            event->Sender,
                            event->Recipient,
                            new TResponse(MakeError(E_IO, "error")),
                            0,  // flags
                            event->Cookie),
                        nodeIdx,
                        true);  // viaActorSystem
                    return true;
                }

                return requests.OnEvent(fsConfig.FsId, event);
            });

        // Batch 1: shard 1 fails with E_IO, so the tablet doesn't get its
        // sessions and nothing is sent to it. Batch 2: shard 2 describes no
        // sessions and gets the session. The sync completes with the E_IO of
        // the batch 1.
        {
            const auto error =
                TrySyncSessions(env, nodeIdx, fsInfo.MainTabletId);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_IO,
                error.GetCode(),
                FormatError(error));
        }
        failDescribeSessions = false;

        UNIT_ASSERT_VALUES_EQUAL(
            TSet<TString>{fsConfig.Shard2Id},
            requests.ShardsWithSyncShardSessions);

        UNIT_ASSERT(!DescribeSessionsById(service, fsConfig.Shard1Id)
            .contains(headers.SessionId));
        UNIT_ASSERT(DescribeSessionsById(service, fsConfig.Shard2Id)
            .contains(headers.SessionId));
    }

    // The filter drops the requests of lostRequestType to shard 1, so the sync
    // gets no response to them.
    void DoShouldNotWaitForShardWhichDoesNotRespondInTime(ui32 lostRequestType)
    {
        NProto::TStorageConfig config;
        config.SetLazyShardSessionsEnabled(true);
        // 2 shards, 1 shard in a batch: the sync has 2 batches
        config.SetSyncShardSessionsBatchSize(1);
        config.SetSyncShardSessionsBatchTimeout(
            TDuration::Seconds(1).MilliSeconds());

        TShardedFileSystemConfig fsConfig;
        CREATE_ENV_AND_SHARDED_FILESYSTEM();

        auto headers = service.InitSession(fsConfig.FsId, "client");

        // both shards lose the session: the sync should create it in each
        DestroySessionInShard(env, nodeIdx, fsInfo.Shard1TabletId, headers);
        DestroySessionInShard(env, nodeIdx, fsInfo.Shard2TabletId, headers);

        env.GetRuntime().SetEventFilter(
            [&] (auto& runtime, TAutoPtr<IEventHandle>& event) {
                Y_UNUSED(runtime);

                const auto type = event->GetTypeRewrite();
                TString fsId;
                if (type == TEvIndexTablet::EvDescribeSessionsRequest) {
                    using TRequest = TEvIndexTablet::TEvDescribeSessionsRequest;
                    fsId = event->Get<TRequest>()->Record.GetFileSystemId();
                } else if (type
                        == TEvIndexTablet::EvSyncShardSessionsRequest)
                {
                    using TRequest =
                        TEvIndexTablet::TEvSyncShardSessionsRequest;
                    fsId = event->Get<TRequest>()->Record.GetFileSystemId();
                }

                return type == lostRequestType && fsId == fsConfig.Shard1Id;
            });

        // Batch 1: the request to shard 1 is dropped, and the step which
        // waits for its response ends in 1s with E_TIMEOUT. Batch 2: shard 2
        // describes no sessions and gets the session. The sync completes
        // with E_TIMEOUT.
        {
            const auto error =
                TrySyncSessions(env, nodeIdx, fsInfo.MainTabletId);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_TIMEOUT,
                error.GetCode(),
                FormatError(error));
        }

        UNIT_ASSERT(DescribeSessionsById(service, fsConfig.Shard2Id)
            .contains(headers.SessionId));
    }

    // the step 1 of the batch 1 gets no response
    Y_UNIT_TEST(ShouldNotWaitForShardWhichDoesNotDescribeSessionsInTime)
    {
        DoShouldNotWaitForShardWhichDoesNotRespondInTime(
            TEvIndexTablet::EvDescribeSessionsRequest);
    }

    // the step 3 of the batch 1 gets no response
    Y_UNIT_TEST(ShouldNotWaitForShardWhichDoesNotCreateSessionsInTime)
    {
        DoShouldNotWaitForShardWhichDoesNotRespondInTime(
            TEvIndexTablet::EvSyncShardSessionsRequest);
    }
}

}   // namespace NCloud::NFileStore::NStorage
