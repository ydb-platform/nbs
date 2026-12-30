#include "service.h"
#include "service_private.h"
#include "service_ut_helpers.h"
#include "service_ut_sharding.h"

#include <cloud/filestore/libs/storage/api/tablet.h>
#include <cloud/filestore/libs/storage/model/utils.h>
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
#include <util/string/builder.h>
#include <util/string/join.h>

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

NProtoPrivate::TTabletSessionInfo DescribeOnlyOneSession(
    TServiceClient& service,
    const TString& fsId)
{
    const auto response = DescribeSessions(service, fsId);
    UNIT_ASSERT_VALUES_EQUAL_C(1, response.SessionsSize(), fsId);
    return response.GetSessions(0);
}

// The client connects without the session id, as the target of a migration
// does: the tablet finds the session by the client id.
THeaders RestoreSession(
    TServiceClient& service,
    const TString& fsId,
    const TString& clientId,
    ui64 seqNo,
    bool readOnly)
{
    return service.InitSession(
        fsId,
        clientId,
        "",     // checkpointId
        true,   // restoreClientSession
        seqNo,
        readOnly);
}

// Sends SyncSessionsRequest to the main tablet and returns the error of the
// response, which comes when the sync has processed all the shards. The
// tablet responds with E_TRY_AGAIN while another sync is running, e.g. the
// one which CreateSession has requested: the request is repeated then.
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

    for (ui32 i = 0; i < 100; ++i) {
        mainTablet.SendRequest(std::make_unique<TRequest>());
        auto response = mainTablet.RecvResponse<TResponse>();
        if (response->GetStatus() != E_TRY_AGAIN) {
            return response->GetError();
        }

        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(50));
    }

    UNIT_FAIL("the running sync of the shard sessions doesn't complete");
    return {};
}

// The tests call it after InitSession: the shards have the new session then,
// and no sync is running.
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
    // DescribeSessions and SyncShardSessions requests in the order in which
    // they are sent, e.g. "DescribeSessions <shard id>"
    TVector<TString> SyncRequests;
    // the number of completed syncs (TEvSyncSessionsCompleted)
    ui32 CompletedSyncs = 0;

    // makes the recorder the event filter of the runtime
    void Attach(TTestActorRuntimeBase& runtime, const TString& mainFsId)
    {
        runtime.SetEventFilter(
            [this, mainFsId] (auto&, TAutoPtr<IEventHandle>& event) {
                return OnEvent(mainFsId, event);
            });
    }

    // A request passes the filter on each hop of its way to the shard. It's
    // recorded on the first one, which is to the tablet proxy.
    void AddSyncRequest(
        const IEventHandle& event,
        TStringBuf name,
        const TString& fsId)
    {
        if (event.Recipient == MakeIndexTabletProxyServiceId()) {
            SyncRequests.push_back(TStringBuilder() << name << " " << fsId);
        }
    }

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

            case TEvIndexTablet::EvDescribeSessionsRequest: {
                using TRequest = TEvIndexTablet::TEvDescribeSessionsRequest;
                AddSyncRequest(
                    *event,
                    "DescribeSessions",
                    event->Get<TRequest>()->Record.GetFileSystemId());
                break;
            }

            case TEvIndexTablet::EvSyncShardSessionsRequest: {
                using TRequest = TEvIndexTablet::TEvSyncShardSessionsRequest;
                const auto& fsId =
                    event->Get<TRequest>()->Record.GetFileSystemId();
                ShardsWithSyncShardSessions.insert(fsId);
                AddSyncRequest(*event, "SyncShardSessions", fsId);
                break;
            }

            case TEvIndexTabletPrivate::EvSyncSessionsCompleted: {
                ++CompletedSyncs;
                break;
            }
        }

        return false;
    }
};

// An event filter which holds a DescribeSessions request of the sync to the
// shard: the shard is slow. The test sets another filter before it sends
// RequestHeld to the shard.
struct TSlowShard
{
    const TString ShardId;
    TAutoPtr<IEventHandle> RequestHeld;

    explicit TSlowShard(TString shardId)
        : ShardId(std::move(shardId))
    {}

    bool OnEvent(TAutoPtr<IEventHandle>& event)
    {
        using TRequest = TEvIndexTablet::TEvDescribeSessionsRequest;

        if (RequestHeld
                || event->GetTypeRewrite()
                    != TEvIndexTablet::EvDescribeSessionsRequest
                || event->Recipient != MakeIndexTabletProxyServiceId()
                || event->Get<TRequest>()->Record.GetFileSystemId() != ShardId)
        {
            return false;
        }

        RequestHeld = event.Release();
        return true;
    }
};

// Dispatches the events until the given number of syncs has completed. It
// doesn't wait for a periodic sync, which is minutes away.
void WaitForCompletedSyncs(
    TTestEnv& env,
    const TShardSessionRequests& requests,
    ui32 count)
{
    env.GetRuntime().DispatchEvents(
        TDispatchOptions{
            .CustomFinalCondition = [&] () {
                return requests.CompletedSyncs >= count;
            }},
        TDuration::Seconds(1));
    UNIT_ASSERT_VALUES_EQUAL(count, requests.CompletedSyncs);
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TStorageServiceShardingSessionsTest)
{
    Y_UNIT_TEST(ShouldCreateSessionsInShardsLazily)
    {
        NProto::TStorageConfig config;
        config.SetLazyShardSessionsEnabled(true);

        TShardedFileSystemConfig fsConfig;
        CREATE_ENV_AND_SHARDED_FILESYSTEM();

        TShardSessionRequests requests;
        requests.Attach(env.GetRuntime(), fsConfig.FsId);

        // CreateSession doesn't go to the shards. It starts the sync, which
        // brings the session to them.
        auto headers = service.InitSession(fsConfig.FsId, "client");
        WaitForCompletedSyncs(
            env,
            requests,
            1);     // count

        UNIT_ASSERT_VALUES_EQUAL(0, requests.ShardsWithCreateSession.size());
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            requests.ShardsWithSyncShardSessions.size());
        for (const auto& shardId: fsConfig.ShardIds()) {
            const auto session = DescribeOnlyOneSession(service, shardId);
            UNIT_ASSERT_VALUES_EQUAL_C(
                headers.SessionId,
                session.GetSessionId(),
                shardId);
            UNIT_ASSERT_C(!session.GetIsOrphan(), shardId);
        }

        // the client can work with the shards: the file is created in one
        const auto nodeId = service.CreateHandle(
            headers,
            fsConfig.FsId,
            RootNodeId,
            "file1",
            TCreateHandleArgs::CREATE)->Record.GetNodeAttr().GetId();
        UNIT_ASSERT_VALUES_UNEQUAL(0, ExtractShardNo(nodeId));
    }

    Y_UNIT_TEST(ShouldSyncAgainIfSessionIsCreatedDuringSync)
    {
        NProto::TStorageConfig config;
        config.SetLazyShardSessionsEnabled(true);

        TShardedFileSystemConfig fsConfig;
        CREATE_ENV_AND_SHARDED_FILESYSTEM();

        // Shard 1 is slow, so the sync which the first CreateSession requests
        // is running until the test releases the request to shard 1.
        TSlowShard shard1(fsConfig.Shard1Id);
        TShardSessionRequests requests;
        env.GetRuntime().SetEventFilter(
            [&] (auto& runtime, TAutoPtr<IEventHandle>& event) {
                Y_UNUSED(runtime);
                return shard1.OnEvent(event)
                    || requests.OnEvent(fsConfig.FsId, event);
            });

        auto headers1 = service.InitSession(fsConfig.FsId, "client1");

        // shard 2 gets its sessions from the sync: only the one of client1
        env.GetRuntime().DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&] () {
                    return requests.ShardsWithSyncShardSessions.contains(
                        fsConfig.Shard2Id);
                }},
            TDuration::Seconds(1));
        UNIT_ASSERT(requests.ShardsWithSyncShardSessions.contains(
            fsConfig.Shard2Id));

        // the sync is running, so the one for this session is postponed
        auto headers2 = service.InitSession(fsConfig.FsId, "client2");
        UNIT_ASSERT_VALUES_EQUAL(0, requests.CompletedSyncs);

        // Shard 1 isn't slow anymore. The first sync completes, and the
        // second one starts right after it: it brings the session of client2
        // to shard 2.
        UNIT_ASSERT(shard1.RequestHeld);
        requests.Attach(env.GetRuntime(), fsConfig.FsId);
        env.GetRuntime().Send(shard1.RequestHeld.Release(), nodeIdx);
        WaitForCompletedSyncs(
            env,
            requests,
            2);     // count

        for (const auto& shardId: fsConfig.ShardIds()) {
            const auto sessions = DescribeSessionsById(service, shardId);
            UNIT_ASSERT_VALUES_EQUAL_C(2, sessions.size(), shardId);
            UNIT_ASSERT_C(sessions.contains(headers1.SessionId), shardId);
            UNIT_ASSERT_C(sessions.contains(headers2.SessionId), shardId);
        }
    }

    Y_UNIT_TEST(ShouldLimitSyncShardSessionsRequestsInFlight)
    {
        NProto::TStorageConfig config;
        config.SetLazyShardSessionsEnabled(true);
        // the shards are synced one at a time
        config.SetMaxSyncShardSessionsRequestsInFlight(1);

        TShardedFileSystemConfig fsConfig;
        CREATE_ENV_AND_SHARDED_FILESYSTEM();

        TShardSessionRequests requests;
        requests.Attach(env.GetRuntime(), fsConfig.FsId);

        auto headers1 = service.InitSession(fsConfig.FsId, "client1");
        auto headers2 = service.InitSession(fsConfig.FsId, "client2");
        SyncSessions(env, nodeIdx, fsInfo.MainTabletId);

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

        // and gets a session which the main tablet doesn't have
        TIndexTabletClient shard2(
            env.GetRuntime(),
            nodeIdx,
            fsInfo.Shard2TabletId,
            {}, // config
            false // updateConfig
        );
        shard2.InitSession("stale_client", "stale_session");

        {
            const auto sessions =
                DescribeSessionsById(service, fsConfig.Shard2Id);
            UNIT_ASSERT_VALUES_EQUAL(2, sessions.size());
            UNIT_ASSERT(sessions.contains(headers1.SessionId));
            UNIT_ASSERT(sessions.contains("stale_session"));
        }

        // Shard 1 describes 2 orphans and gets both sessions. When it's done,
        // shard 2 describes the session of client1 and gets the one of
        // client2.
        requests = {};
        SyncSessions(env, nodeIdx, fsInfo.MainTabletId);

        // each shard gets its sessions in SyncShardSessions, not in
        // CreateSession requests
        UNIT_ASSERT_VALUES_EQUAL(0, requests.ShardsWithCreateSession.size());
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            requests.ShardsWithSyncShardSessions.size());

        // shard 2 is started after the last request to shard 1
        const TVector<TString> expectedSyncRequests = {
            "DescribeSessions " + fsConfig.Shard1Id,
            "SyncShardSessions " + fsConfig.Shard1Id,
            "DescribeSessions " + fsConfig.Shard2Id,
            "SyncShardSessions " + fsConfig.Shard2Id,
        };
        UNIT_ASSERT_VALUES_EQUAL(
            JoinSeq(", ", expectedSyncRequests),
            JoinSeq(", ", requests.SyncRequests));

        {
            const auto sessions =
                DescribeSessionsById(service, fsConfig.Shard1Id);
            UNIT_ASSERT_VALUES_EQUAL(2, sessions.size());
            for (const auto& [sessionId, session]: sessions) {
                UNIT_ASSERT_C(!session.GetIsOrphan(), sessionId);
            }
        }

        // The shard responds to SyncShardSessions when the stale session is
        // destroyed, so it's gone by the end of the sync.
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
        requests.Attach(env.GetRuntime(), fsConfig.FsId);

        // Shard 1 describes no sessions again, so the sync sends it the
        // session in SyncShardSessions. Shard 2 describes the session and gets
        // nothing.
        SyncSessions(env, nodeIdx, fsInfo.MainTabletId);

        UNIT_ASSERT_VALUES_EQUAL(
            TSet<TString>{fsConfig.Shard1Id},
            requests.ShardsWithSyncShardSessions);
        UNIT_ASSERT_VALUES_EQUAL(0, requests.ShardsWithCreateSession.size());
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
        SyncSessions(env, nodeIdx, fsInfo.MainTabletId);
        RestoreSession(
            service,
            fsConfig.FsId,
            "client",
            1,      // seqNo
            false); // readOnly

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
        requests.Attach(env.GetRuntime(), fsConfig.FsId);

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
        // the shards are synced one at a time
        config.SetMaxSyncShardSessionsRequestsInFlight(1);

        TShardedFileSystemConfig fsConfig;
        CREATE_ENV_AND_SHARDED_FILESYSTEM();

        auto headers = service.InitSession(fsConfig.FsId, "client");
        SyncSessions(env, nodeIdx, fsInfo.MainTabletId);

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

        // Shard 1 fails with E_IO, so the tablet doesn't get its sessions and
        // nothing is sent to it. Then shard 2 describes no sessions and gets
        // the session. The sync completes with the E_IO of shard 1.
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
        // the shards are synced one at a time
        config.SetMaxSyncShardSessionsRequestsInFlight(1);
        config.SetSyncShardSessionsRequestTimeout(
            TDuration::Seconds(1).MilliSeconds());

        TShardedFileSystemConfig fsConfig;
        CREATE_ENV_AND_SHARDED_FILESYSTEM();

        auto headers = service.InitSession(fsConfig.FsId, "client");
        SyncSessions(env, nodeIdx, fsInfo.MainTabletId);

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

        // The request to shard 1 is dropped and times out in 1s. Then shard 2
        // describes no sessions and gets the session. The sync completes with
        // E_TIMEOUT.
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

    // shard 1 doesn't respond to DescribeSessions
    Y_UNIT_TEST(ShouldNotWaitForShardWhichDoesNotDescribeSessionsInTime)
    {
        DoShouldNotWaitForShardWhichDoesNotRespondInTime(
            TEvIndexTablet::EvDescribeSessionsRequest);
    }

    // shard 1 doesn't respond to SyncShardSessions
    Y_UNIT_TEST(ShouldNotWaitForShardWhichDoesNotCreateSessionsInTime)
    {
        DoShouldNotWaitForShardWhichDoesNotRespondInTime(
            TEvIndexTablet::EvSyncShardSessionsRequest);
    }

    Y_UNIT_TEST(ShouldIgnoreResponseOfShardWhichComesAfterTimeout)
    {
        NProto::TStorageConfig config;
        config.SetLazyShardSessionsEnabled(true);
        // the shards are synced one at a time
        config.SetMaxSyncShardSessionsRequestsInFlight(1);
        config.SetSyncShardSessionsRequestTimeout(
            TDuration::Seconds(1).MilliSeconds());

        TShardedFileSystemConfig fsConfig;
        CREATE_ENV_AND_SHARDED_FILESYSTEM();

        auto headers = service.InitSession(fsConfig.FsId, "client");
        SyncSessions(env, nodeIdx, fsInfo.MainTabletId);

        // both shards lose the session: the sync should create it in each
        DestroySessionInShard(env, nodeIdx, fsInfo.Shard1TabletId, headers);
        DestroySessionInShard(env, nodeIdx, fsInfo.Shard2TabletId, headers);

        // The filter delays DescribeSessions of the sync to the shards, so
        // that the sync gets the response of shard 1 while it syncs shard 2.
        bool shard1RequestHeld = false;
        TAutoPtr<IEventHandle> shard1Request;
        // the sync actor and the cookie of its request to shard 1
        TActorId sync;
        ui64 shard1Cookie = 0;
        TAutoPtr<IEventHandle> shard2Request;
        bool shard1Responded = false;
        TShardSessionRequests requests;
        env.GetRuntime().SetEventFilter(
            [&] (auto& runtime, TAutoPtr<IEventHandle>& event) {
                const auto type = event->GetTypeRewrite();

                if (type == TEvIndexTablet::EvDescribeSessionsRequest
                        && event->Recipient == MakeIndexTabletProxyServiceId())
                {
                    using TRequest = TEvIndexTablet::TEvDescribeSessionsRequest;
                    const auto& fsId =
                        event->Get<TRequest>()->Record.GetFileSystemId();

                    if (fsId == fsConfig.Shard1Id && !shard1RequestHeld) {
                        // shard 1 doesn't get its request, and the sync gives
                        // up on it in 1s
                        shard1RequestHeld = true;
                        sync = event->Sender;
                        shard1Cookie = event->Cookie;
                        shard1Request = event.Release();
                        return true;
                    }

                    if (fsId == fsConfig.Shard2Id && shard1Request) {
                        // The sync has given up on shard 1 and goes on with
                        // shard 2. Shard 1 gets its request now, and shard 2
                        // gets its one when shard 1 responds.
                        shard2Request = event.Release();
                        runtime.Send(
                            shard1Request.Release(),
                            nodeIdx,
                            true);  // viaActorSystem
                        return true;
                    }
                }

                // The response to the request of the sync to shard 1. It's
                // not the E_TIMEOUT one, which the sync sends to itself.
                const bool shard1Response =
                    type == TEvIndexTablet::EvDescribeSessionsResponse
                    && event->Recipient == sync
                    && event->Cookie == shard1Cookie
                    && event->Sender != sync;
                if (shard1Response && shard2Request) {
                    shard1Responded = true;
                    runtime.Send(
                        shard2Request.Release(),
                        nodeIdx,
                        true);  // viaActorSystem
                }

                return requests.OnEvent(fsConfig.FsId, event);
            });

        {
            const auto error =
                TrySyncSessions(env, nodeIdx, fsInfo.MainTabletId);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_TIMEOUT,
                error.GetCode(),
                FormatError(error));
        }

        UNIT_ASSERT(shard1Responded);

        // Shard 1 has described no sessions, but the sync has ignored its
        // response: SyncShardSessions is sent only to shard 2.
        UNIT_ASSERT_VALUES_EQUAL(
            TSet<TString>{fsConfig.Shard2Id},
            requests.ShardsWithSyncShardSessions);

        UNIT_ASSERT(!DescribeSessionsById(service, fsConfig.Shard1Id)
            .contains(headers.SessionId));
        UNIT_ASSERT(DescribeSessionsById(service, fsConfig.Shard2Id)
            .contains(headers.SessionId));
    }

    Y_UNIT_TEST(ShouldNotHoldUpShardsBecauseOfSlowShard)
    {
        NProto::TStorageConfig config;
        config.SetLazyShardSessionsEnabled(true);
        // the default MaxSyncShardSessionsRequestsInFlight: both shards are
        // synced at the same time

        TShardedFileSystemConfig fsConfig;
        CREATE_ENV_AND_SHARDED_FILESYSTEM();

        auto headers = service.InitSession(fsConfig.FsId, "client");
        SyncSessions(env, nodeIdx, fsInfo.MainTabletId);

        // both shards lose the session: the sync should create it in each
        DestroySessionInShard(env, nodeIdx, fsInfo.Shard1TabletId, headers);
        DestroySessionInShard(env, nodeIdx, fsInfo.Shard2TabletId, headers);

        TSlowShard shard1(fsConfig.Shard1Id);
        TShardSessionRequests requests;
        env.GetRuntime().SetEventFilter(
            [&] (auto& runtime, TAutoPtr<IEventHandle>& event) {
                Y_UNUSED(runtime);
                return shard1.OnEvent(event)
                    || requests.OnEvent(fsConfig.FsId, event);
            });

        TIndexTabletClient mainTablet(
            env.GetRuntime(),
            nodeIdx,
            fsInfo.MainTabletId,
            {}, // config
            false // updateConfig
        );

        using TRequest = TEvIndexTabletPrivate::TEvSyncSessionsRequest;
        mainTablet.SendRequest(std::make_unique<TRequest>());

        // SyncShardSessions is sent to shard 2 while shard 1 hasn't got even
        // DescribeSessions
        env.GetRuntime().DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&] () {
                    return requests.ShardsWithSyncShardSessions.contains(
                        fsConfig.Shard2Id);
                }},
            TDuration::Seconds(1));
        UNIT_ASSERT(requests.ShardsWithSyncShardSessions.contains(
            fsConfig.Shard2Id));
        UNIT_ASSERT(shard1.RequestHeld);

        // shard 1 isn't slow anymore: it gets its request, and the sync
        // completes
        requests.Attach(env.GetRuntime(), fsConfig.FsId);
        env.GetRuntime().Send(shard1.RequestHeld.Release(), nodeIdx);

        using TResponse = TEvIndexTabletPrivate::TEvSyncSessionsResponse;
        const auto response = mainTablet.RecvResponse<TResponse>();
        UNIT_ASSERT_C(
            !HasError(response->GetError()),
            FormatError(response->GetError()));

        UNIT_ASSERT(DescribeSessionsById(service, fsConfig.Shard1Id)
            .contains(headers.SessionId));
        UNIT_ASSERT(DescribeSessionsById(service, fsConfig.Shard2Id)
            .contains(headers.SessionId));
    }

    Y_UNIT_TEST(ShouldSendSessionWithNewParametersToAllShards)
    {
        NProto::TStorageConfig config;
        config.SetLazyShardSessionsEnabled(true);

        TShardedFileSystemConfig fsConfig;
        CREATE_ENV_AND_SHARDED_FILESYSTEM();

        auto headers1 = service.InitSession(fsConfig.FsId, "client");
        SyncSessions(env, nodeIdx, fsInfo.MainTabletId);

        const auto createHandleResponse = service.CreateHandle(
            headers1,
            fsConfig.FsId,
            RootNodeId,
            "file1",
            TCreateHandleArgs::CREATE)->Record;
        const auto nodeId = createHandleResponse.GetNodeAttr().GetId();
        const auto handle = createHandleResponse.GetHandle();

        TShardSessionRequests requests;
        requests.Attach(env.GetRuntime(), fsConfig.FsId);

        // The session is being migrated: seqno 1 connects, and then it starts
        // to write. The shards get both requests.
        auto headers2 = RestoreSession(
            service,
            fsConfig.FsId,
            "client",
            1,      // seqNo
            true);  // readOnly
        UNIT_ASSERT_VALUES_EQUAL(headers1.SessionId, headers2.SessionId);
        UNIT_ASSERT_VALUES_EQUAL(2, requests.ShardsWithCreateSession.size());

        requests.ShardsWithCreateSession.clear();
        RestoreSession(
            service,
            fsConfig.FsId,
            "client",
            1,      // seqNo
            false); // readOnly
        UNIT_ASSERT_VALUES_EQUAL(2, requests.ShardsWithCreateSession.size());

        // and they don't get a request which changes nothing
        requests.ShardsWithCreateSession.clear();
        RestoreSession(
            service,
            fsConfig.FsId,
            "client",
            1,      // seqNo
            false); // readOnly
        UNIT_ASSERT_VALUES_EQUAL(0, requests.ShardsWithCreateSession.size());

        // The shards know seqno 1, so they keep the session and its handles
        // when seqno 0 is destroyed.
        service.DestroySession(headers1);

        for (const auto& shardId: fsConfig.ShardIds()) {
            const auto session = DescribeOnlyOneSession(service, shardId);
            UNIT_ASSERT_VALUES_EQUAL_C(1, session.GetMaxSeqNo(), shardId);
            UNIT_ASSERT_VALUES_EQUAL_C(1, session.GetMaxRwSeqNo(), shardId);
        }

        service.WriteData(
            headers2,
            fsConfig.FsId,
            nodeId,
            handle,
            0,      // offset
            GenerateValidateData(256_KB));
    }

    Y_UNIT_TEST(ShouldSendSessionWithNewParametersToShardWithoutSession)
    {
        NProto::TStorageConfig config;
        config.SetLazyShardSessionsEnabled(true);

        TShardedFileSystemConfig fsConfig;
        CREATE_ENV_AND_SHARDED_FILESYSTEM();

        auto headers1 = service.InitSession(fsConfig.FsId, "client");
        SyncSessions(env, nodeIdx, fsInfo.MainTabletId);

        // shard 2 doesn't have the session, as if the sync hasn't reached it
        DestroySessionInShard(env, nodeIdx, fsInfo.Shard2TabletId, headers1);

        // The request has a new session id. The main tablet finds the session
        // by the client id. Shard 2 can't, so it should get the id of the
        // session, not the one of the request.
        auto headers2 = RestoreSession(
            service,
            fsConfig.FsId,
            "client",
            1,      // seqNo
            true);  // readOnly
        UNIT_ASSERT_VALUES_EQUAL(headers1.SessionId, headers2.SessionId);

        for (const auto& shardId: fsConfig.ShardIds()) {
            const auto session = DescribeOnlyOneSession(service, shardId);
            UNIT_ASSERT_VALUES_EQUAL_C(
                headers1.SessionId,
                session.GetSessionId(),
                shardId);
        }

        // TODO(#8091): shard 2 has only seqno 1, so the requests with seqno 0
        // fail there with E_FS_INVALID_SESSION.
    }
}

}   // namespace NCloud::NFileStore::NStorage
