#include "tablet.h"

#include <cloud/filestore/libs/storage/api/ss_proxy.h>
#include <cloud/filestore/libs/storage/testlib/tablet_client.h>
#include <cloud/filestore/libs/storage/testlib/test_env.h>

#include <cloud/storage/core/libs/diagnostics/public.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;
using namespace NKikimr;

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TIndexTabletTest_NodesInternal)
{
    // TODO(#2674):
    // * check dupcache - retry an already completed op

    void OverrideDescribeFileStore(
        TTestActorRuntime& runtime,
        ui32 nodeIdx,
        ui64 tabletId,
        TTestActorRuntime::TEventFilter subFilter = {})
    {
        runtime.SetEventFilter([=] (auto& runtime, auto& event) {
            switch (event->GetTypeRewrite()) {
                case TEvSSProxy::EvDescribeFileStoreResponse: {
                    using TResponse = TEvSSProxy::TEvDescribeFileStoreResponse;
                    NKikimrSchemeOp::TPathDescription pd;
                    pd.MutableFileStoreDescription()->SetIndexTabletId(tabletId);
                    auto response = std::make_unique<TResponse>(
                        "some_path",
                        std::move(pd));

                    runtime.Send(new IEventHandle(
                        event->Recipient,
                        event->Sender,
                        response.release(),
                        0, // flags
                        event->Cookie), nodeIdx);

                    return true;
                }
            }

            if (subFilter) {
                return subFilter(runtime, event);
            }

            return false;
        });
    }

    TABLET_TEST_4K_ONLY(ShouldPrepareUnlinkDirectoryNodeInShard)
    {
        TTestEnv env(testEnvConfig);

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);
        OverrideDescribeFileStore(env.GetRuntime(), nodeIdx, tabletId);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        const TString uuid1 = CreateGuidAsString();
        const TString uuid2 = CreateGuidAsString();

        const ui64 dirId =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, uuid1));
        CreateNode(tablet, TCreateNodeArgs::File(dirId, uuid2));

        //
        // dir is not empty - prepare-unlink should fail.
        //

        NProtoPrivate::TRenameNodeInDestinationRequest originalRequest;
        tablet.SendPrepareUnlinkDirectoryNodeInShardRequest(
            dirId,
            originalRequest);
        {
            auto response =
                tablet.RecvPrepareUnlinkDirectoryNodeInShardResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_NOTEMPTY,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        //
        // dir shouldn't be locked for node-ref addition.
        //

        const TString uuid3 = CreateGuidAsString();
        tablet.SendCreateNodeRequest(TCreateNodeArgs::File(dirId, uuid3));
        {
            auto response = tablet.RecvCreateNodeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        //
        // Let's make the dir empty - after that prepare-unlink should succeed.
        //

        tablet.UnlinkNode(dirId, uuid2, false /* unlinkDirectory */);
        tablet.UnlinkNode(dirId, uuid3, false /* unlinkDirectory */);

        tablet.SendPrepareUnlinkDirectoryNodeInShardRequest(
            dirId,
            originalRequest);
        {
            auto response =
                tablet.RecvPrepareUnlinkDirectoryNodeInShardResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        //
        // Now dir should be locked for new node-ref addition.
        //
        // We should return retriable errors because there's a chance that the
        // unlink op will be aborted.
        //

        const TString uuid4 = CreateGuidAsString();
        tablet.SendCreateNodeRequest(TCreateNodeArgs::File(dirId, uuid4));
        {
            auto response = tablet.RecvCreateNodeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        const TString uuid5 = CreateGuidAsString();
        tablet.SendCreateHandleRequest(dirId, uuid5, TCreateHandleArgs::CREATE);
        {
            auto response = tablet.RecvCreateHandleResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        const TString shardId6 = "shard6";
        const TString uuid6 = CreateGuidAsString();
        CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, uuid6));

        const TString uuid7 = CreateGuidAsString();
        tablet.SendRenameNodeRequest(RootNodeId, uuid6, dirId, uuid7);
        {
            auto response = tablet.RecvRenameNodeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        const TString uuid8 = CreateGuidAsString();
        tablet.SendRenameNodeInDestinationRequest(
            dirId,
            uuid8,
            shardId6,
            uuid6);
        {
            auto response = tablet.RecvRenameNodeInDestinationResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        //
        // It should be possible to unlink dir and after that node creation
        // attempts should start returning E_FS_NOENT instead of E_REJECTED.
        //

        tablet.UnlinkNode(RootNodeId, uuid1, true /* unlinkDirectory */);

        const TString uuid9 = CreateGuidAsString();
        tablet.SendCreateNodeRequest(TCreateNodeArgs::File(dirId, uuid9));
        {
            auto response = tablet.RecvCreateNodeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_NOENT,
                response->GetStatus(),
                FormatError(response->GetError()));
        }
    }

    TABLET_TEST_4K_ONLY(ShouldLinkNodeInShard)
    {
        TTestEnv env(testEnvConfig);

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);
        OverrideDescribeFileStore(env.GetRuntime(), nodeIdx, tabletId);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        const ui64 fileId =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "file"));
        UNIT_ASSERT_VALUES_EQUAL(1, GetNodeAttrs(tablet, fileId).GetLinks());

        // first call bumps the link count 1 -> 2
        {
            auto response = tablet.SendAndRecvLinkNodeInShard(
                fileId,
                1 /* clientTabletId */,
                100 /* requestId */);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                FormatError(response->GetError()));
            UNIT_ASSERT_VALUES_EQUAL(fileId, response->Record.GetNode().GetId());
            UNIT_ASSERT_VALUES_EQUAL(2, response->Record.GetNode().GetLinks());
        }
        UNIT_ASSERT_VALUES_EQUAL(2, GetNodeAttrs(tablet, fileId).GetLinks());

        // a resend with the same (clientTabletId, requestId) is served from the
        // ResponseLog and does NOT bump the link count again
        {
            auto response = tablet.SendAndRecvLinkNodeInShard(fileId, 1, 100);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                FormatError(response->GetError()));
            UNIT_ASSERT_VALUES_EQUAL(2, response->Record.GetNode().GetLinks());
        }
        UNIT_ASSERT_VALUES_EQUAL(2, GetNodeAttrs(tablet, fileId).GetLinks());

        // a different requestId is a different logical op -> bumps again 2 -> 3
        {
            auto response = tablet.SendAndRecvLinkNodeInShard(fileId, 1, 101);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                FormatError(response->GetError()));
            UNIT_ASSERT_VALUES_EQUAL(3, response->Record.GetNode().GetLinks());
        }
        UNIT_ASSERT_VALUES_EQUAL(3, GetNodeAttrs(tablet, fileId).GetLinks());
    }

    TABLET_TEST_4K_ONLY(ShouldValidateLinkNodeInShardTarget)
    {
        TTestEnv env(testEnvConfig);

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);
        OverrideDescribeFileStore(env.GetRuntime(), nodeIdx, tabletId);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        const ui64 fileId =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "file"));
        const ui64 dirId =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, "dir"));

        // missing idempotency key
        {
            auto response = tablet.SendAndRecvLinkNodeInShard(
                fileId,
                0 /* clientTabletId */);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_ARGUMENT,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        // target does not exist
        {
            auto response =
                tablet.SendAndRecvLinkNodeInShard(fileId + 100500, 1, 200);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_NOENT,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        // target is a directory - hard links to dirs are not allowed
        {
            auto response = tablet.SendAndRecvLinkNodeInShard(dirId, 1, 201);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_ISDIR,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        // none of the above touched the file's link count
        UNIT_ASSERT_VALUES_EQUAL(1, GetNodeAttrs(tablet, fileId).GetLinks());

        // target already at MaxLink -> E_FS_MLINK
        tablet.UnsafeUpdateNode(fileId, 0 /* size */, MaxLink /* links */);
        {
            auto response = tablet.SendAndRecvLinkNodeInShard(fileId, 1, 202);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_MLINK,
                response->GetStatus(),
                FormatError(response->GetError()));
        }
        UNIT_ASSERT_VALUES_EQUAL(
            MaxLink,
            GetNodeAttrs(tablet, fileId).GetLinks());
    }

    TABLET_TEST_4K_ONLY(ShouldKeepLinkNodeInShardIdempotentAfterReboot)
    {
        TTestEnv env(testEnvConfig);

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);
        OverrideDescribeFileStore(env.GetRuntime(), nodeIdx, tabletId);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        const ui64 fileId =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "file"));

        {
            auto response = tablet.SendAndRecvLinkNodeInShard(fileId, 7, 42);
            UNIT_ASSERT_VALUES_EQUAL(2, response->Record.GetNode().GetLinks());
        }
        UNIT_ASSERT_VALUES_EQUAL(2, GetNodeAttrs(tablet, fileId).GetLinks());

        tablet.RebootTablet();
        tablet.ReconnectPipe();
        tablet.WaitReady();
        tablet.InitSession("client", "session");

        // the ResponseLog entry survived the reboot -> resend is still a no-op
        {
            auto response = tablet.SendAndRecvLinkNodeInShard(fileId, 7, 42);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                FormatError(response->GetError()));
            UNIT_ASSERT_VALUES_EQUAL(2, response->Record.GetNode().GetLinks());
        }
        UNIT_ASSERT_VALUES_EQUAL(2, GetNodeAttrs(tablet, fileId).GetLinks());
    }

    TABLET_TEST_4K_ONLY(ShouldAbortUnlinkDirectoryNodeInShard)
    {
        TTestEnv env(testEnvConfig);

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);
        OverrideDescribeFileStore(env.GetRuntime(), nodeIdx, tabletId);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        const TString uuid1 = CreateGuidAsString();

        const ui64 dirId =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, uuid1));

        NProtoPrivate::TRenameNodeInDestinationRequest originalRequest;
        tablet.SendPrepareUnlinkDirectoryNodeInShardRequest(
            dirId,
            originalRequest);
        {
            auto response =
                tablet.RecvPrepareUnlinkDirectoryNodeInShardResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        //
        // Now dir should be locked for new node-ref addition.
        //

        const TString uuid2 = CreateGuidAsString();
        tablet.SendCreateNodeRequest(TCreateNodeArgs::File(dirId, uuid2));
        {
            auto response = tablet.RecvCreateNodeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        //
        // Aborting unlink - after this the dir should become unlocked.
        //

        tablet.SendAbortUnlinkDirectoryNodeInShardRequest(
            dirId,
            originalRequest);
        {
            auto response =
                tablet.RecvAbortUnlinkDirectoryNodeInShardResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        const TString uuid3 = CreateGuidAsString();
        tablet.SendCreateNodeRequest(TCreateNodeArgs::File(dirId, uuid3));
        {
            auto response = tablet.RecvCreateNodeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                FormatError(response->GetError()));
        }
    }

    void DoTestShouldReturnErrorUponRenameNodeForFileToDirOp(
        const TFileSystemConfig& tabletConfig,
        const TTestEnvConfig& testEnvConfig,
        bool useRenameInDestination)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetDirectoryCreationInShardsEnabled(true);
        TTestEnv env(testEnvConfig, storageConfig);

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);
        OverrideDescribeFileStore(env.GetRuntime(), nodeIdx, tabletId);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.ConfigureShards(true);
        tablet.ReconnectPipe();
        tablet.WaitReady();
        tablet.InitSession("client", "session");

        //
        //  Scenario:
        //
        //  uuid1 -> id1 (file)
        //  name1 -> uuid1
        //
        //  uuid2 -> id2 (dir)
        //  name2 -> uuid2
        //
        //  move name1 to name2 -> fail
        //  move name2 to name1 -> ok
        //

        const TString shardId1 = "shard1";
        const TString name1 = "name1";
        const TString uuid1 = CreateGuidAsString();

        // NodeRefs should be managed by the same shard for the RenameNode test
        const TString shardId2 = useRenameInDestination ? "shard2" : shardId1;
        const TString name2 = "name2";
        const TString uuid2 = CreateGuidAsString();

        CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, uuid1));
        CreateExternalRef(tablet, RootNodeId, name1, shardId1, uuid1);

        CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, uuid2));
        CreateExternalRef(tablet, RootNodeId, name2, shardId2, uuid2);

        if (useRenameInDestination) {
            tablet.SendRenameNodeInDestinationRequest(
                RootNodeId,
                name2,
                shardId1,
                uuid1);
            auto response = tablet.RecvRenameNodeInDestinationResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_ISDIR,
                response->GetStatus(),
                FormatError(response->GetError()));

            tablet.SendRenameNodeInDestinationRequest(
                RootNodeId,
                name1,
                shardId2,
                uuid2);
            response = tablet.RecvRenameNodeInDestinationResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_NOTDIR,
                response->GetStatus(),
                FormatError(response->GetError()));
        } else {
            tablet.SendRenameNodeRequest(RootNodeId, name1, RootNodeId, name2);
            auto response = tablet.RecvRenameNodeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_ISDIR,
                response->GetStatus(),
                FormatError(response->GetError()));

            tablet.SendRenameNodeRequest(RootNodeId, name2, RootNodeId, name1);
            response = tablet.RecvRenameNodeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_NOTDIR,
                response->GetStatus(),
                FormatError(response->GetError()));
        }
    }

    TABLET_TEST_4K_ONLY(
        ShouldReturnErrorUponRenameNodeInDestinationForFileToDirOp)
    {
        DoTestShouldReturnErrorUponRenameNodeForFileToDirOp(
            tabletConfig,
            testEnvConfig,
            true /* useRenameInDestination */);
    }

    TABLET_TEST_4K_ONLY(
        ShouldReturnOldTargetRefUponRenameNodeInDestinationWithExchange)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetDirectoryCreationInShardsEnabled(true);
        TTestEnv env(testEnvConfig, storageConfig);

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);
        OverrideDescribeFileStore(env.GetRuntime(), nodeIdx, tabletId);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.ConfigureShards(true);
        tablet.ReconnectPipe();
        tablet.WaitReady();
        tablet.InitSession("client", "session");

        //
        //  Scenario:
        //
        //  name2 -> shard2/uuid2 (existing external target)
        //
        //  exchange-move shard1/uuid1 to name2 -> ok, the response must
        //  carry the old target location (shard2/uuid2) - the source shard
        //  needs it to link the old target under the old name.
        //

        const TString shardId1 = "shard1";
        const TString uuid1 = CreateGuidAsString();

        const TString shardId2 = "shard2";
        const TString name2 = "name2";
        const TString uuid2 = CreateGuidAsString();

        CreateExternalRef(tablet, RootNodeId, name2, shardId2, uuid2);

        const ui32 exchange =
            ProtoFlag(NProto::TRenameNodeRequest::F_EXCHANGE);
        const ui64 clientTabletId = 1;
        const ui64 requestId = 777;

        tablet.SendRenameNodeInDestinationRequest(
            RootNodeId,
            name2,
            shardId1,
            uuid1,
            exchange,
            clientTabletId,
            requestId);
        {
            auto response = tablet.RecvRenameNodeInDestinationResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                FormatError(response->GetError()));
            UNIT_ASSERT_VALUES_EQUAL(
                shardId2,
                response->Record.GetOldTargetNodeShardId());
            UNIT_ASSERT_VALUES_EQUAL(
                uuid2,
                response->Record.GetOldTargetNodeShardNodeName());
        }

        const auto nodeRef = tablet.UnsafeGetNodeRef(RootNodeId, name2)->Record;
        UNIT_ASSERT_VALUES_EQUAL(shardId1, nodeRef.GetShardId());
        UNIT_ASSERT_VALUES_EQUAL(uuid1, nodeRef.GetShardNodeName());

        //
        // A retry with the same request id replays the response from the
        // response log and must carry the same old target location.
        //

        tablet.SendRenameNodeInDestinationRequest(
            RootNodeId,
            name2,
            shardId1,
            uuid1,
            exchange,
            clientTabletId,
            requestId);
        {
            auto response = tablet.RecvRenameNodeInDestinationResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                FormatError(response->GetError()));
            UNIT_ASSERT_VALUES_EQUAL(
                shardId2,
                response->Record.GetOldTargetNodeShardId());
            UNIT_ASSERT_VALUES_EQUAL(
                uuid2,
                response->Record.GetOldTargetNodeShardNodeName());
        }
    }

    TABLET_TEST_4K_ONLY(
        ShouldReturnOldTargetRefUponSameNodeRenameInDestinationWithExchange)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetDirectoryCreationInShardsEnabled(true);
        TTestEnv env(testEnvConfig, storageConfig);

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);
        OverrideDescribeFileStore(env.GetRuntime(), nodeIdx, tabletId);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.ConfigureShards(true);
        tablet.ReconnectPipe();
        tablet.WaitReady();
        tablet.InitSession("client", "session");

        //
        //  Scenario:
        //
        //  name1 -> shard1/uuid1 (the target ref already points at the
        //  source node - oldpath and newpath are hard links to the same
        //  node, or the response log entry for a completed exchange aged
        //  out before a late retry)
        //
        //  exchange-move shard1/uuid1 to name1 -> S_ALREADY, and the
        //  response must still carry the old target location - the source
        //  uses it to recreate its ref and must not receive it empty.
        //
        //  The current hardlink implementation cannot run into this scenario
        //  but in TODO(#2667) we'll change it - so we need to prepare for that
        //  case in advance.
        //
        //  An aged out response log entry is still a problem in theory. It's
        //  mitigated by very long default ResponseLogEntryTTL.
        //

        const TString shardId1 = "shard1";
        const TString name1 = "name1";
        const TString uuid1 = CreateGuidAsString();

        CreateExternalRef(tablet, RootNodeId, name1, shardId1, uuid1);

        const ui32 exchange =
            ProtoFlag(NProto::TRenameNodeRequest::F_EXCHANGE);

        tablet.SendRenameNodeInDestinationRequest(
            RootNodeId,
            name1,
            shardId1,
            uuid1,
            exchange);
        {
            auto response = tablet.RecvRenameNodeInDestinationResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_ALREADY,
                response->GetStatus(),
                FormatError(response->GetError()));
            UNIT_ASSERT_VALUES_EQUAL(
                shardId1,
                response->Record.GetOldTargetNodeShardId());
            UNIT_ASSERT_VALUES_EQUAL(
                uuid1,
                response->Record.GetOldTargetNodeShardNodeName());
        }

        //
        // The ref must stay intact.
        //

        const auto nodeRef = tablet.UnsafeGetNodeRef(RootNodeId, name1)->Record;
        UNIT_ASSERT_VALUES_EQUAL(shardId1, nodeRef.GetShardId());
        UNIT_ASSERT_VALUES_EQUAL(uuid1, nodeRef.GetShardNodeName());
    }

    TABLET_TEST_4K_ONLY(ShouldReportCriticalEventUponListNodesWithBrokenRef)
    {
        TTestEnv env(testEnvConfig);

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        NMonitoring::TDynamicCountersPtr counters =
            new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(counters);
        auto localNodeNotFoundCounter = counters->GetCounter(
            "AppCriticalEvents/ListNodesLocalNodeNotFound",
            true);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        const TString name = "broken";
        CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, name));

        //
        // Corrupt the ref: neither a valid local child id nor an external
        // shard location - ListNodes should report a critical event
        // instead of crashing the tablet.
        //

        tablet.UnsafeUpdateNodeRef(
            RootNodeId,
            name,
            0 /* childId */,
            "" /* shardId */,
            "" /* shardNodeName */);

        UNIT_ASSERT_VALUES_EQUAL(0, localNodeNotFoundCounter->Val());

        tablet.SendListNodesRequest(RootNodeId);
        {
            auto response = tablet.RecvListNodesResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_INVALID_STATE,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        UNIT_ASSERT_VALUES_EQUAL(1, localNodeNotFoundCounter->Val());
    }

    TABLET_TEST_4K_ONLY(ShouldReturnErrorUponRenameNodeForFileToDirOp)
    {
        DoTestShouldReturnErrorUponRenameNodeForFileToDirOp(
            tabletConfig,
            testEnvConfig,
            false /* useRenameInDestination */);
    }

    void DoTestShouldCheckDstEmptinessUponRenameNodeForDirToDirOp(
        const TFileSystemConfig& tabletConfig,
        const TTestEnvConfig& testEnvConfig,
        bool useRenameInDestination)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetDirectoryCreationInShardsEnabled(true);
        TTestEnv env(testEnvConfig, storageConfig);

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);
        OverrideDescribeFileStore(env.GetRuntime(), nodeIdx, tabletId);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.ConfigureShards(true);
        tablet.ReconnectPipe();
        tablet.WaitReady();
        tablet.InitSession("client", "session");

        //
        //  Scenario:
        //
        //  uuid1 -> id1 (dir)
        //  name1 -> uuid1
        //
        //  uuid2 -> id2 (dir)
        //  name2 -> uuid2
        //
        //  uuid3 -> id3 (file)
        //  name2/name3 -> uuid3
        //
        //  move name1 to name2 -> fail
        //
        //  unlink name2/name3
        //
        //  move name1 to name2 -> success
        //

        const TString shardId1 = "shard1";
        const TString name1 = "name1";
        const TString uuid1 = CreateGuidAsString();

        // NodeRefs should be managed by the same shard for the RenameNode test
        const TString shardId2 = useRenameInDestination ? "shard2" : shardId1;
        const TString name2 = "name2";
        const TString uuid2 = CreateGuidAsString();

        const TString shardId3 = "shard3";
        const TString name3 = "name3";
        const TString uuid3 = CreateGuidAsString();

        CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, uuid1));
        CreateExternalRef(tablet, RootNodeId, name1, shardId1, uuid1);

        const ui64 dir2 =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, uuid2));
        CreateExternalRef(tablet, RootNodeId, name2, shardId2, uuid2);

        CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, uuid3));
        CreateExternalRef(tablet, dir2, name3, shardId3, uuid3);

        if (useRenameInDestination) {
            tablet.SendRenameNodeInDestinationRequest(
                RootNodeId,
                name2,
                shardId1,
                uuid1);
            auto response = tablet.RecvRenameNodeInDestinationResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_NOTEMPTY,
                response->GetStatus(),
                FormatError(response->GetError()));
        } else {
            tablet.SendRenameNodeRequest(
                RootNodeId,
                name1,
                RootNodeId,
                name2);
            auto response = tablet.RecvRenameNodeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_NOTEMPTY,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        //
        // AbortUnlink OpLogEntry should be cleaned up.
        //

        tablet.SendRequest(tablet.CreateUpdateCounters());
        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));

        auto registry = env.GetRegistry();
        TTestRegistryVisitor visitor;
        // clang-format off
        registry->Visit(TInstant::Zero(), visitor);
        visitor.ValidateExpectedCounters({
            {{
                {"sensor", "OpLogEntryCount"},
                {"filesystem", "test"}
            }, 0},
        });
        // clang-format on

        DeleteRef(tablet, dir2, name3);

        if (useRenameInDestination) {
            tablet.SendRenameNodeInDestinationRequest(
                RootNodeId,
                name2,
                shardId1,
                uuid1);
            auto response = tablet.RecvRenameNodeInDestinationResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                FormatError(response->GetError()));
        } else {
            tablet.SendRenameNodeRequest(RootNodeId, name1, RootNodeId, name2);
            auto response = tablet.RecvRenameNodeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        const auto nodeRef = tablet.UnsafeGetNodeRef(RootNodeId, name2)->Record;
        UNIT_ASSERT_VALUES_EQUAL(shardId1, nodeRef.GetShardId());
        UNIT_ASSERT_VALUES_EQUAL(uuid1, nodeRef.GetShardNodeName());
    }

    TABLET_TEST_4K_ONLY(
        ShouldCheckDstEmptinessUponRenameNodeInDestinationForDirToDirOp)
    {
        DoTestShouldCheckDstEmptinessUponRenameNodeForDirToDirOp(
            tabletConfig,
            testEnvConfig,
            true /* useRenameInDestination */);
    }

    TABLET_TEST_4K_ONLY(ShouldCheckDstEmptinessUponRenameNodeForDirToDirOp)
    {
        DoTestShouldCheckDstEmptinessUponRenameNodeForDirToDirOp(
            tabletConfig,
            testEnvConfig,
            false /* useRenameInDestination */);
    }

    void DoTestShouldAbortUnlinkUponRenameNodeForDirToDirOp(
        const TFileSystemConfig& tabletConfig,
        const TTestEnvConfig& testEnvConfig,
        bool useRenameInDestination)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetDirectoryCreationInShardsEnabled(true);
        TTestEnv env(testEnvConfig, storageConfig);

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        IEventHandlePtr abortRequest;
        bool shouldIntercept = true;
        ui64 opLogEntryId = 0;
        auto interceptor = [&] (auto& runtime, auto& event) {
            Y_UNUSED(runtime);

            switch (event->GetTypeRewrite()) {
                case TEvIndexTablet::EvAbortUnlinkDirectoryNodeInShardRequest: {
                    if (shouldIntercept) {
                        abortRequest.reset(event.Release());
                        return true;
                    }
                    break;
                }

                case TEvIndexTabletPrivate::EvWriteOpLogEntryResponse: {
                    using TResponse =
                        TEvIndexTabletPrivate::TEvWriteOpLogEntryResponse;
                    opLogEntryId =
                        event->template Get<TResponse>()->OpLogEntryId;
                    break;
                }
            }

            return false;
        };

        OverrideDescribeFileStore(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            interceptor);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.ConfigureShards(true);
        tablet.ReconnectPipe();
        tablet.WaitReady();
        tablet.InitSession("client", "session");

        //
        //  Scenario:
        //
        //  uuid1 -> id1 (file)
        //  name1 -> uuid1
        //
        //  uuid2 -> id2 (dir)
        //  name2 -> uuid2
        //
        //  move name1 to name2 -> fail, abort initiated
        //
        //  check that no files can be created under dir
        //  check that the dir itself can't be moved
        //
        //  abort completes, now files can be created
        //
        //  create file under dir -> success
        //

        const TString shardId1 = "shard1";
        const TString name1 = "name1";
        const TString uuid1 = CreateGuidAsString();

        // NodeRefs should be managed by the same shard for the RenameNode test
        const TString shardId2 = useRenameInDestination ? "shard2" : shardId1;
        const TString name2 = "name2";
        const TString uuid2 = CreateGuidAsString();

        CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, uuid1));
        CreateExternalRef(tablet, RootNodeId, name1, shardId1, uuid1);

        const ui64 dirId =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, uuid2));
        CreateExternalRef(tablet, RootNodeId, name2, shardId2, uuid2);

        if (useRenameInDestination) {
            tablet.SendRenameNodeInDestinationRequest(
                RootNodeId,
                name2,
                shardId1,
                uuid1);
        } else {
            tablet.SendRenameNodeRequest(RootNodeId, name1, RootNodeId, name2);
        }

        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(1));
        UNIT_ASSERT(abortRequest);

        //
        // Now dir should be locked for new node-ref addition and locked for
        // RenameNode.
        //

        const TString uuid3 = CreateGuidAsString();
        tablet.SendCreateNodeRequest(TCreateNodeArgs::File(dirId, uuid3));
        {
            auto response = tablet.RecvCreateNodeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        tablet.SendRenameNodeRequest(
            RootNodeId,
            name2,
            RootNodeId,
            name2 + ".moved");
        {
            auto response = tablet.RecvRenameNodeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        {
            auto opLogEntryResponse = tablet.GetOpLogEntry(opLogEntryId);
            UNIT_ASSERT_C(
                opLogEntryResponse->OpLogEntry.Defined(),
                opLogEntryId);
            const auto& entry = *opLogEntryResponse->OpLogEntry;
            const auto& abortRequest =
                entry.GetAbortUnlinkDirectoryNodeInShardRequest();
            UNIT_ASSERT_VALUES_EQUAL(dirId, abortRequest.GetNodeId());
            UNIT_ASSERT_VALUES_EQUAL(shardId2, abortRequest.GetFileSystemId());
        }

        //
        // Releasing the intercepted event.
        //

        shouldIntercept = false;
        env.GetRuntime().Send(abortRequest.release(), nodeIdx);

        if (useRenameInDestination) {
            auto response = tablet.RecvRenameNodeInDestinationResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_ISDIR,
                response->GetStatus(),
                FormatError(response->GetError()));
        } else {
            auto response = tablet.RecvRenameNodeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_ISDIR,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        //
        // Abort OpLogEntry should be deleted.
        //

        {
            auto opLogEntryResponse = tablet.GetOpLogEntry(opLogEntryId);
            UNIT_ASSERT_C(
                !opLogEntryResponse->OpLogEntry.Defined(),
                opLogEntryResponse->OpLogEntry->ShortUtf8DebugString());
        }

        //
        // Now dir should be unlocked.
        //

        tablet.SendCreateNodeRequest(TCreateNodeArgs::File(dirId, uuid3));
        {
            auto response = tablet.RecvCreateNodeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                FormatError(response->GetError()));
        }
    }

    TABLET_TEST_4K_ONLY(
        ShouldAbortUnlinkUponRenameNodeInDestinationForDirToDirOp)
    {
        DoTestShouldAbortUnlinkUponRenameNodeForDirToDirOp(
            tabletConfig,
            testEnvConfig,
            true /* useRenameInDestination */);
    }

    TABLET_TEST_4K_ONLY(ShouldAbortUnlinkUponRenameNodeForDirToDirOp)
    {
        DoTestShouldAbortUnlinkUponRenameNodeForDirToDirOp(
            tabletConfig,
            testEnvConfig,
            false /* useRenameInDestination */);
    }

    void DoTestShouldAbortUnlinkUponRenameNodeForDirToDirOpAfterReboot(
        const TFileSystemConfig& tabletConfig,
        const TTestEnvConfig& testEnvConfig,
        bool useRenameInDestination)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetDirectoryCreationInShardsEnabled(true);
        TTestEnv env(testEnvConfig, storageConfig);

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        IEventHandlePtr abortRequest;
        bool shouldIntercept = true;
        ui64 opLogEntryId = 0;
        auto interceptor = [&] (auto& runtime, auto& event) {
            Y_UNUSED(runtime);

            switch (event->GetTypeRewrite()) {
                case TEvIndexTablet::EvAbortUnlinkDirectoryNodeInShardRequest: {
                    if (shouldIntercept) {
                        abortRequest.reset(event.Release());
                        return true;
                    }
                    break;
                }

                case TEvIndexTabletPrivate::EvWriteOpLogEntryResponse: {
                    using TResponse =
                        TEvIndexTabletPrivate::TEvWriteOpLogEntryResponse;
                    opLogEntryId =
                        event->template Get<TResponse>()->OpLogEntryId;
                    break;
                }
            }

            return false;
        };

        OverrideDescribeFileStore(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            interceptor);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.ConfigureShards(true);
        tablet.ReconnectPipe();
        tablet.WaitReady();
        tablet.InitSession("client", "session");

        //
        //  Scenario:
        //
        //  uuid1 -> id1 (file)
        //  name1 -> uuid1
        //
        //  uuid2 -> id2 (dir)
        //  name2 -> uuid2
        //
        //  move name1 to name2 -> fail, abort initiated
        //
        //  check that no files can be created under dir
        //  check that the dir itself can't be moved
        //
        //  reboot tablet
        //
        //  abort should complete, now files can be created
        //
        //  create file under dir -> success
        //

        const TString shardId1 = "shard1";
        const TString name1 = "name1";
        const TString uuid1 = CreateGuidAsString();

        // NodeRefs should be managed by the same shard for the RenameNode test
        const TString shardId2 = useRenameInDestination ? "shard2" : shardId1;
        const TString name2 = "name2";
        const TString uuid2 = CreateGuidAsString();

        CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, uuid1));
        CreateExternalRef(tablet, RootNodeId, name1, shardId1, uuid1);

        const ui64 dirId =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, uuid2));
        CreateExternalRef(tablet, RootNodeId, name2, shardId2, uuid2);

        if (useRenameInDestination) {
            tablet.SendRenameNodeInDestinationRequest(
                RootNodeId,
                name2,
                shardId1,
                uuid1);
        } else {
            tablet.SendRenameNodeRequest(
                RootNodeId,
                name1,
                RootNodeId,
                name2);
        }

        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(1));
        UNIT_ASSERT(abortRequest);

        //
        // Now dir should be locked for new node-ref addition and locked for
        // RenameNode.
        //

        const TString uuid3 = CreateGuidAsString();
        tablet.SendCreateNodeRequest(TCreateNodeArgs::File(dirId, uuid3));
        {
            auto response = tablet.RecvCreateNodeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        tablet.SendRenameNodeRequest(
            RootNodeId,
            name2,
            RootNodeId,
            name2 + ".moved");
        {
            auto response = tablet.RecvRenameNodeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        {
            auto opLogEntryResponse = tablet.GetOpLogEntry(opLogEntryId);
            UNIT_ASSERT_C(
                opLogEntryResponse->OpLogEntry.Defined(),
                opLogEntryId);
            const auto& entry = *opLogEntryResponse->OpLogEntry;
            const auto& abortRequest =
                entry.GetAbortUnlinkDirectoryNodeInShardRequest();
            UNIT_ASSERT_VALUES_EQUAL(dirId, abortRequest.GetNodeId());
            UNIT_ASSERT_VALUES_EQUAL(shardId2, abortRequest.GetFileSystemId());
        }

        tablet.SendRequest(tablet.CreateUpdateCounters());
        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));

        auto registry = env.GetRegistry();
        TTestRegistryVisitor visitor;
        // clang-format off
        registry->Visit(TInstant::Zero(), visitor);
        visitor.ValidateExpectedCounters({
            {{
                {"sensor", "OpLogEntryCount"},
                {"filesystem", "test"}
            }, 1},
        });
        // clang-format on

        //
        // Rebooting - Abort request should be re-sent upon tablet start.
        //

        shouldIntercept = false;
        tablet.RebootTablet();
        tablet.ReconnectPipe();
        tablet.WaitReady();
        tablet.RecoverSession();

        //
        // E_REJECTED is expected because tablet actor died.
        //

        if (useRenameInDestination) {
            auto response = tablet.RecvRenameNodeInDestinationResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                FormatError(response->GetError()));
        } else {
            auto response = tablet.RecvRenameNodeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        //
        // Abort OpLogEntry should be deleted.
        //

        {
            auto opLogEntryResponse = tablet.GetOpLogEntry(opLogEntryId);
            UNIT_ASSERT_C(
                !opLogEntryResponse->OpLogEntry.Defined(),
                opLogEntryResponse->OpLogEntry->ShortUtf8DebugString());
        }

        //
        // Now dir should be unlocked.
        //

        tablet.SendCreateNodeRequest(TCreateNodeArgs::File(dirId, uuid3));
        {
            auto response = tablet.RecvCreateNodeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                FormatError(response->GetError()));
        }
    }

    TABLET_TEST_4K_ONLY(
        ShouldAbortUnlinkUponRenameNodeInDestinationForDirToDirOpAfterReboot)
    {
        DoTestShouldAbortUnlinkUponRenameNodeForDirToDirOpAfterReboot(
            tabletConfig,
            testEnvConfig,
            true /* useRenameInDestination */);
    }

    TABLET_TEST_4K_ONLY(ShouldAbortUnlinkUponRenameNodeForDirToDirOpAfterReboot)
    {
        DoTestShouldAbortUnlinkUponRenameNodeForDirToDirOpAfterReboot(
            tabletConfig,
            testEnvConfig,
            false /* useRenameInDestination */);
    }

    TABLET_TEST_4K_ONLY(
        ShouldReturnErrorUponRenameNodeInDestinationForLocalNode)
    {
        TTestEnv env(testEnvConfig);

        const ui32 nodeIdx = env.AddDynamicNode();

        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "file"));

        tablet.SendRenameNodeInDestinationRequest(
            RootNodeId,
            "file",
            "shard",
            CreateGuidAsString());
        auto response = tablet.RecvRenameNodeInDestinationResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_FS_XDEV,
            response->GetStatus(),
            FormatError(response->GetError()));
    }

    TABLET_TEST_4K_ONLY(ShouldHandleCommitIdOverflowUponRenameNodeInDestination)
    {
        const ui32 maxTabletStep = 5;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxTabletStep(maxTabletStep);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        const ui32 nodeIdx = env.AddDynamicNode();

        TTabletRebootTracker rebootTracker;
        env.GetRuntime().SetEventFilter(rebootTracker.GetEventFilter());

        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto dir =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, "dir"));

        auto reconnectIfNeeded = [&]()
        {
            if (rebootTracker.IsPipeDestroyed()) {
                tablet.ReconnectPipe();
                tablet.WaitReady();
                tablet.RecoverSession();
                rebootTracker.ClearPipeDestroyed();
            }
        };

        ui32 failures = 0;

        TVector<TString> names;
        TVector<NProto::TNodeAttr> nodes;

        const ui32 flags = 0;
        const ui64 clientTabletId = 1;
        ui64 requestId = 0;
        TVector<ui64> requestIds;

        for (ui32 i = 0; i < 10; ++i) {
            auto fileName = TStringBuilder() << "file" << i;
            auto shardId = TStringBuilder() << "shard" << i;
            auto shardNodeName = CreateGuidAsString();

            tablet.SendRenameNodeInDestinationRequest(
                dir,
                fileName,
                shardId,
                shardNodeName,
                flags,
                clientTabletId,
                ++requestId);
            auto response = tablet.RecvRenameNodeInDestinationResponse();
            reconnectIfNeeded();

            if (HasError(response->GetError())) {
                UNIT_ASSERT_VALUES_EQUAL_C(
                    E_REJECTED,
                    response->GetStatus(),
                    FormatError(response->GetError()));
                ++failures;
                continue;
            }

            names.push_back(std::move(fileName));
            NProto::TNodeAttr node;
            node.SetShardFileSystemId(shardId);
            node.SetShardNodeName(shardNodeName);
            nodes.push_back(std::move(node));

            requestIds.push_back(requestId);
        }

        auto response = tablet.ListNodes(dir);
        const auto& listedNames = response->Record.GetNames();
        const auto& listedNodes = response->Record.GetNodes();
        UNIT_ASSERT_VALUES_EQUAL(names.size(), listedNames.size());
        UNIT_ASSERT_VALUES_EQUAL(nodes.size(), listedNodes.size());
        for (ui32 i = 0; i < names.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(names[i], listedNames[i]);
            UNIT_ASSERT_VALUES_EQUAL(
                nodes[i].ShortUtf8DebugString(),
                listedNodes[i].ShortUtf8DebugString());
        }

        //
        // Just checking that the responses have been persistently saved to
        // the response log. It's ok that the responses are basically empty.
        //

        for (ui32 i = 0; i < requestIds.size(); ++i) {
            auto response =
                tablet.GetResponseLogEntry(clientTabletId, requestIds[i]);
            const auto& e = response->Record.GetEntry();
            UNIT_ASSERT_VALUES_EQUAL(clientTabletId, e.GetClientTabletId());
            UNIT_ASSERT_VALUES_EQUAL(requestIds[i], e.GetRequestId());
            const auto& r = e.GetRenameNodeInDestinationResponse();
            UNIT_ASSERT_VALUES_EQUAL("", r.GetOldTargetNodeShardId());
            UNIT_ASSERT_VALUES_EQUAL("", r.GetOldTargetNodeShardNodeName());
        }

        UNIT_ASSERT_C(
            rebootTracker.GetGenerationCount() >= 2,
            "Expected at least 2 different generations due to tablet reboot, "
            "got "
                << rebootTracker.GetGenerationCount());

        tablet.SendRequest(tablet.CreateUpdateCounters());
        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));

        auto registry = env.GetRegistry();
        TTestRegistryVisitor visitor;
        // clang-format off
        registry->Visit(TInstant::Zero(), visitor);
        visitor.ValidateExpectedCounters({
            {{
                {"sensor", "ResponseLogEntryCount"},
                {"filesystem", "test"}
            }, static_cast<i64>(requestIds.size())},
        });
        // clang-format on

        UNIT_ASSERT_GT(failures, 0);
    }

    TABLET_TEST_4K_ONLY(
        ShouldHandleCommitIdOverflowUponPrepareRenameNodeInSource)
    {
        const ui32 maxTabletStep = 5;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxTabletStep(maxTabletStep);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        const ui32 nodeIdx = env.AddDynamicNode();

        TTabletRebootTracker rebootTracker;
        env.GetRuntime().SetEventFilter(rebootTracker.GetEventFilter());

        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto dir =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, "dir"));

        const ui64 dstDir = 11111;

        auto reconnectIfNeeded = [&]()
        {
            if (rebootTracker.IsPipeDestroyed()) {
                tablet.ReconnectPipe();
                tablet.WaitReady();
                tablet.RecoverSession();
                rebootTracker.ClearPipeDestroyed();
            }
        };

        ui32 failures = 0;

        const TString shardId = "shard";
        const TString shardNodeName = CreateGuidAsString();

        //
        // Pre-creating N fake node-refs to apply the rename op to.
        //

        const ui32 iterations = 10;
        TVector<TString> fileNames;

        for (ui32 i = 0; i < iterations;) {
            auto fileName = TStringBuilder() << "file" << i;
            tablet.SendUnsafeCreateNodeRefRequest(
                dir,
                fileName,
                0 /* childId */,
                shardId,
                shardNodeName);
            auto response = tablet.RecvUnsafeCreateNodeRefResponse();
            reconnectIfNeeded();
            if (HasError(response->GetError())) {
                continue;
            }

            fileNames.push_back(fileName);
            ++i;
        }

        //
        // Calling PrepareRenameNodeInSource for each of those fake node-refs.
        // Comparing the response to the expected values as well, not just
        // checking CommitIdOverflow processing logic.
        //

        for (ui32 i = 0; i < iterations; ++i) {
            auto newFileName = TStringBuilder() << "new-file" << i;
            auto dstShardId = TStringBuilder() << "shard" << i;

            auto renameNodeRequest = tablet.CreateRenameNodeRequest(
                dir,
                fileNames[i],
                dstDir,
                newFileName);

            tablet.SendPrepareRenameNodeInSourceRequest(
                renameNodeRequest->Record,
                dstShardId);
            auto response = tablet.RecvPrepareRenameNodeInSourceResponse();
            reconnectIfNeeded();

            if (HasError(response->GetError())) {
                UNIT_ASSERT_VALUES_EQUAL_C(
                    E_REJECTED,
                    response->GetStatus(),
                    FormatError(response->GetError()));
                ++failures;
                continue;
            }

            auto opLogEntryResponse = tablet.GetOpLogEntry(response->OpLogEntryId);
            UNIT_ASSERT_C(
                opLogEntryResponse->OpLogEntry.Defined(),
                response->OpLogEntryId);
            const auto& entry = *opLogEntryResponse->OpLogEntry;
            const auto& dstRequest = entry.GetRenameNodeInDestinationRequest();
            UNIT_ASSERT_VALUES_EQUAL(
                renameNodeRequest->Record.GetNewParentId(),
                dstRequest.GetNewParentId());
            UNIT_ASSERT_VALUES_EQUAL(
                renameNodeRequest->Record.GetNewName(),
                dstRequest.GetNewName());
            UNIT_ASSERT_VALUES_EQUAL(dstShardId, dstRequest.GetFileSystemId());
            UNIT_ASSERT_VALUES_EQUAL(
                shardId,
                dstRequest.GetSourceNodeShardId());
            UNIT_ASSERT_VALUES_EQUAL(
                shardNodeName,
                dstRequest.GetSourceNodeShardNodeName());

            //
            // Deleting OpLogEntry so that the tablet doesn't try to replay it
            // upon restart. The request can't be replayed because dst shard
            // doesn't exist.
            //

            tablet.DeleteOpLogEntry(response->OpLogEntryId);
        }

        UNIT_ASSERT_C(
            rebootTracker.GetGenerationCount() >= 2,
            "Expected at least 2 different generations due to tablet reboot, "
            "got "
                << rebootTracker.GetGenerationCount());

        UNIT_ASSERT_GT(failures, 0);
    }

    TABLET_TEST_4K_ONLY(ShouldDeleteGetWriteResponseLog)
    {
        TTestEnv env(testEnvConfig);

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto rebootAndReconnect = [&]()
        {
            tablet.RebootTablet();
            tablet.ReconnectPipe();
            tablet.WaitReady();
        };

        {
            NProtoPrivate::TResponseLogEntry entry;
            entry.SetClientTabletId(100);
            entry.SetRequestId(10);
            auto& r = *entry.MutableRenameNodeInDestinationResponse();
            r.SetOldTargetNodeShardId("sh0");
            r.SetOldTargetNodeShardNodeName("n0");
            tablet.WriteResponseLogEntry(entry);

            entry.SetClientTabletId(101);
            entry.SetRequestId(11);
            r.SetOldTargetNodeShardId("sh1");
            r.SetOldTargetNodeShardNodeName("n1");
            tablet.WriteResponseLogEntry(entry);

            entry.SetClientTabletId(102);
            entry.SetRequestId(12);
            r.SetOldTargetNodeShardId("sh2");
            r.SetOldTargetNodeShardNodeName("n2");
            tablet.WriteResponseLogEntry(entry);
        }

        tablet.DeleteResponseLogEntry(101, 11);

        {
            auto response = tablet.GetResponseLogEntry(100, 10);
            UNIT_ASSERT_VALUES_EQUAL(
                100,
                response->Record.GetEntry().GetClientTabletId());
            UNIT_ASSERT_VALUES_EQUAL(
                10,
                response->Record.GetEntry().GetRequestId());
            const auto& r = response->Record.GetEntry()
                .GetRenameNodeInDestinationResponse();
            UNIT_ASSERT_VALUES_EQUAL("sh0", r.GetOldTargetNodeShardId());
            UNIT_ASSERT_VALUES_EQUAL("n0", r.GetOldTargetNodeShardNodeName());
        }

        {
            auto response = tablet.GetResponseLogEntry(101, 11);
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                response->Record.GetEntry().ByteSizeLong());
        }

        {
            auto response = tablet.GetResponseLogEntry(102, 12);
            UNIT_ASSERT_VALUES_EQUAL(
                102,
                response->Record.GetEntry().GetClientTabletId());
            UNIT_ASSERT_VALUES_EQUAL(
                12,
                response->Record.GetEntry().GetRequestId());
            const auto& r = response->Record.GetEntry()
                .GetRenameNodeInDestinationResponse();
            UNIT_ASSERT_VALUES_EQUAL("sh2", r.GetOldTargetNodeShardId());
            UNIT_ASSERT_VALUES_EQUAL("n2", r.GetOldTargetNodeShardNodeName());
        }

        rebootAndReconnect();

        {
            auto response = tablet.GetResponseLogEntry(100, 10);
            UNIT_ASSERT_VALUES_EQUAL(
                100,
                response->Record.GetEntry().GetClientTabletId());
            UNIT_ASSERT_VALUES_EQUAL(
                10,
                response->Record.GetEntry().GetRequestId());
            const auto& r = response->Record.GetEntry()
                .GetRenameNodeInDestinationResponse();
            UNIT_ASSERT_VALUES_EQUAL("sh0", r.GetOldTargetNodeShardId());
            UNIT_ASSERT_VALUES_EQUAL("n0", r.GetOldTargetNodeShardNodeName());
        }

        {
            auto response = tablet.GetResponseLogEntry(101, 11);
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                response->Record.GetEntry().ByteSizeLong());
        }

        {
            auto response = tablet.GetResponseLogEntry(102, 12);
            UNIT_ASSERT_VALUES_EQUAL(
                102,
                response->Record.GetEntry().GetClientTabletId());
            UNIT_ASSERT_VALUES_EQUAL(
                12,
                response->Record.GetEntry().GetRequestId());
            const auto& r = response->Record.GetEntry()
                .GetRenameNodeInDestinationResponse();
            UNIT_ASSERT_VALUES_EQUAL("sh2", r.GetOldTargetNodeShardId());
            UNIT_ASSERT_VALUES_EQUAL("n2", r.GetOldTargetNodeShardNodeName());
        }
    }

    TABLET_TEST_4K_ONLY(ShouldDeleteOldResponseLogEntries)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetResponseLogEntryTTL(10'000);
        storageConfig.SetTabletRegularTasksSchedulePeriod(5'000);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        {
            NProtoPrivate::TResponseLogEntry entry;
            entry.SetClientTabletId(100);
            entry.SetRequestId(10);
            auto& r = *entry.MutableRenameNodeInDestinationResponse();
            r.SetOldTargetNodeShardId("sh0");
            r.SetOldTargetNodeShardNodeName("n0");
            tablet.WriteResponseLogEntry(entry);
        }

        env.GetRuntime().AdvanceCurrentTime(TDuration::Seconds(5));
        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));

        {
            auto response = tablet.GetResponseLogEntry(100, 10);
            UNIT_ASSERT_VALUES_EQUAL(
                100,
                response->Record.GetEntry().GetClientTabletId());
            UNIT_ASSERT_VALUES_EQUAL(
                10,
                response->Record.GetEntry().GetRequestId());
            const auto& r = response->Record.GetEntry()
                .GetRenameNodeInDestinationResponse();
            UNIT_ASSERT_VALUES_EQUAL("sh0", r.GetOldTargetNodeShardId());
            UNIT_ASSERT_VALUES_EQUAL("n0", r.GetOldTargetNodeShardNodeName());
        }

        env.GetRuntime().AdvanceCurrentTime(TDuration::Seconds(5));
        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));

        {
            auto response = tablet.GetResponseLogEntry(100, 10);
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                response->Record.GetEntry().ByteSizeLong());
        }
    }

    TABLET_TEST_4K_ONLY(
        ShouldDeleteResponseLogEntryUponCommitRenameNodeInSource)
    {
        TTestEnv env(testEnvConfig);

        const ui32 nodeIdx = env.AddDynamicNode();

        TTabletRebootTracker rebootTracker;
        env.GetRuntime().SetEventFilter(rebootTracker.GetEventFilter());

        const ui64 tabletId = env.BootIndexTablet(nodeIdx);
        OverrideDescribeFileStore(env.GetRuntime(), nodeIdx, tabletId);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto dir =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, "dir"));

        const ui64 dstDir = 11111;

        const TString shardId = "shard";
        const TString shardNodeName = CreateGuidAsString();
        const ui64 opLogEntryId = Max<ui64>();

        //
        // Pre-creating a fake node-ref and a fake rename-node-in-destination
        // response.
        //

        const TString fileName = "file";
        tablet.UnsafeCreateNodeRef(
            dir,
            fileName,
            0 /* childId */,
            shardId,
            shardNodeName);

        const ui64 tabletRequestId = 10;
        {
            NProtoPrivate::TResponseLogEntry entry;
            entry.SetClientTabletId(tabletId);
            entry.SetRequestId(tabletRequestId);
            auto& r = *entry.MutableRenameNodeInDestinationResponse();
            r.SetOldTargetNodeShardId(shardId);
            r.SetOldTargetNodeShardNodeName(shardNodeName);
            tablet.WriteResponseLogEntry(entry);
        }

        //
        // Calling CommitRenameNodeInSource for this node-ref and checking that
        // the response-log-entry gets deleted.
        //

        {
            auto renameNodeRequest = tablet.CreateRenameNodeRequest(
                dir,
                fileName,
                dstDir,
                fileName + ".new");

            NProtoPrivate::TRenameNodeInDestinationResponse subResponse;

            tablet.CommitRenameNodeInSource(
                renameNodeRequest->Record,
                subResponse,
                opLogEntryId,
                shardId,
                tabletRequestId);
        }

        {
            auto response = tablet.GetResponseLogEntry(tabletId, 10);
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                response->Record.GetEntry().ByteSizeLong());
        }
    }

    TABLET_TEST_4K_ONLY(
        ShouldDeleteResponseLogEntryUponCommitRenameNodeInSourceWithError)
    {
        TTestEnv env(testEnvConfig);

        const ui32 nodeIdx = env.AddDynamicNode();

        TTabletRebootTracker rebootTracker;
        env.GetRuntime().SetEventFilter(rebootTracker.GetEventFilter());

        const ui64 tabletId = env.BootIndexTablet(nodeIdx);
        OverrideDescribeFileStore(env.GetRuntime(), nodeIdx, tabletId);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto dir =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, "dir"));

        const ui64 dstDir = 11111;

        const TString shardId = "shard";
        const TString shardNodeName = CreateGuidAsString();
        const ui64 opLogEntryId = Max<ui64>();

        //
        // Pre-creating a fake node-ref and a fake rename-node-in-destination
        // response.
        //

        const TString fileName = "file";
        tablet.UnsafeCreateNodeRef(
            dir,
            fileName,
            0 /* childId */,
            shardId,
            shardNodeName);

        const ui64 tabletRequestId = 10;
        {
            NProtoPrivate::TResponseLogEntry entry;
            entry.SetClientTabletId(tabletId);
            entry.SetRequestId(tabletRequestId);
            auto& r = *entry.MutableRenameNodeInDestinationResponse();
            r.SetOldTargetNodeShardId(shardId);
            r.SetOldTargetNodeShardNodeName(shardNodeName);
            tablet.WriteResponseLogEntry(entry);
        }

        //
        // Calling CommitRenameNodeInSource for this node-ref and checking that
        // the response-log-entry is deleted even in case of errors.
        //

        {
            auto renameNodeRequest = tablet.CreateRenameNodeRequest(
                dir,
                fileName,
                dstDir,
                fileName + ".new");

            NProtoPrivate::TRenameNodeInDestinationResponse subResponse;
            *subResponse.MutableError() =
                MakeError(E_REJECTED, "tablet is dead");

            tablet.SendCommitRenameNodeInSourceRequest(
                renameNodeRequest->Record,
                subResponse,
                opLogEntryId,
                shardId,
                tabletRequestId);

            auto response = tablet.RecvCommitRenameNodeInSourceResponse();
            UNIT_ASSERT_VALUES_EQUAL(
                FormatError(subResponse.GetError()),
                FormatError(response->GetError()));
        }

        {
            auto response = tablet.GetResponseLogEntry(tabletId, 10);
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                response->Record.GetEntry().ByteSizeLong());
        }
    }

    Y_UNIT_TEST(ShouldKeepRootNodeUponTabletReboot)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        tablet.SetNodeAttr(
            TSetNodeAttrArgs(RootNodeId).SetMode(0700).SetUid(42));
        // creating a child modifies the root node as well
        CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));

        const auto before = tablet.UnsafeGetNode(RootNodeId)->Record;
        UNIT_ASSERT_VALUES_EQUAL(0700, before.GetNode().GetMode());
        UNIT_ASSERT_VALUES_EQUAL(42, before.GetNode().GetUid());
        // TODO(#5953): older versions read the root node at commit id 0 upon
        // tablet start
        UNIT_ASSERT_VALUES_EQUAL(0, before.GetCommitId());

        tablet.RebootTablet();
        tablet.InitSession("client", "session");

        const auto after = tablet.UnsafeGetNode(RootNodeId)->Record;
        UNIT_ASSERT_VALUES_EQUAL(
            before.GetNode().ShortUtf8DebugString(),
            after.GetNode().ShortUtf8DebugString());
        UNIT_ASSERT_VALUES_EQUAL(0, after.GetCommitId());
    }

    Y_UNIT_TEST(ShouldAdvanceNodeCommitIdUponModification)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        auto commitId = [&]
        {
            return tablet.UnsafeGetNode(id)->Record.GetCommitId();
        };

        auto prev = commitId();
        auto expectAdvanced = [&]
        {
            auto cur = commitId();
            UNIT_ASSERT_GT(cur, prev);
            prev = cur;
        };

        tablet.WriteData(handle, 0, 4_KB, 'a');
        expectAdvanced();

        tablet.SetNodeAttr(TSetNodeAttrArgs(id).SetMode(0644));
        expectAdvanced();

        // the same goes for directories
        auto dir =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, "dir"));
        const auto dirCommitId =
            tablet.UnsafeGetNode(dir)->Record.GetCommitId();
        tablet.SetNodeAttr(TSetNodeAttrArgs(dir).SetMode(0700));
        UNIT_ASSERT_GT(
            tablet.UnsafeGetNode(dir)->Record.GetCommitId(),
            dirCommitId);

        // TODO(#5953): the root node stays at commit id 0, older versions read
        // it at this commit id upon tablet start
        tablet.SetNodeAttr(TSetNodeAttrArgs(RootNodeId).SetMode(0700));
        CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test2"));
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            tablet.UnsafeGetNode(RootNodeId)->Record.GetCommitId());
    }

    Y_UNIT_TEST(ShouldHandleCommitIdOverflowInUnsafeNodeOperations)
    {
        const ui32 maxTabletStep = 4;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxTabletStep(maxTabletStep);

        TTestEnv env({}, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();

        TTabletRebootTracker rebootTracker;
        env.GetRuntime().SetEventFilter(rebootTracker.GetEventFilter());

        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        auto reconnectIfNeeded = [&]()
        {
            if (rebootTracker.IsPipeDestroyed()) {
                tablet.ReconnectPipe();
                tablet.WaitReady();
                tablet.RecoverSession();
                rebootTracker.ClearPipeDestroyed();
            }
        };

        tablet.InitSession("client", "session");

        TVector<ui64> nodeIds;

        bool createNodeFailed = false;

        while (nodeIds.size() < 5) {
            const ui64 nodeId = 2 + nodeIds.size();
            tablet.SendUnsafeCreateNodeRequest(nodeId, nodeIds.size() * 100);
            auto response = tablet.RecvUnsafeCreateNodeResponse();
            reconnectIfNeeded();

            if (HasError(response->GetError())) {
                UNIT_ASSERT_VALUES_EQUAL(
                    E_REJECTED,
                    response->GetError().GetCode());
                createNodeFailed = true;
                continue;
            }

            auto getResponse = tablet.GetNodeAttr(nodeId);
            UNIT_ASSERT(getResponse);
            UNIT_ASSERT_VALUES_EQUAL(
                nodeIds.size() * 100,
                getResponse->Record.GetNode().GetSize());
            nodeIds.push_back(nodeId);
        }

        UNIT_ASSERT(createNodeFailed);

        bool updateNodeFailed = false;

        for (ui64 i = 0; i < nodeIds.size();) {
            tablet.SendUnsafeUpdateNodeRequest(nodeIds[i], i * 200);
            auto response = tablet.RecvUnsafeUpdateNodeResponse();
            reconnectIfNeeded();

            if (HasError(response->GetError())) {
                UNIT_ASSERT_VALUES_EQUAL(
                    E_REJECTED,
                    response->GetError().GetCode());
                updateNodeFailed = true;
            } else {
                auto getResponse = tablet.GetNodeAttr(nodeIds[i]);
                UNIT_ASSERT(getResponse);
                UNIT_ASSERT_VALUES_EQUAL(
                    i * 200,
                    getResponse->Record.GetNode().GetSize());
                ++i;
            }
        }

        UNIT_ASSERT(updateNodeFailed);

        bool deleteNodeFailed = false;

        for (ui64 i = 0; i < nodeIds.size(); ++i) {
            tablet.SendUnsafeDeleteNodeRequest(nodeIds[i]);
            auto deleteResponse = tablet.RecvUnsafeDeleteNodeResponse();
            reconnectIfNeeded();

            if (!HasError(deleteResponse->GetError())) {
                tablet.SendUnsafeGetNodeRequest(nodeIds[i]);
                auto getResponse = tablet.RecvUnsafeGetNodeResponse();
                UNIT_ASSERT(HasError(getResponse->GetError()));
            } else {
                deleteNodeFailed = true;
            }
        }

        UNIT_ASSERT(deleteNodeFailed);

        UNIT_ASSERT_C(
            rebootTracker.GetGenerationCount() >= 3,
            "Expected at least 3 different generations due to tablet reboots");
    }

    TABLET_TEST_4K_ONLY(
        ShouldHandleCommitIdOverflowUponCommitRenameNodeInSource)
    {
        const ui32 maxTabletStep = 5;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxTabletStep(maxTabletStep);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        const ui32 nodeIdx = env.AddDynamicNode();

        TTabletRebootTracker rebootTracker;
        env.GetRuntime().SetEventFilter(rebootTracker.GetEventFilter());

        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto dir =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, "dir"));

        const ui64 dstDir = 11111;

        auto reconnectIfNeeded = [&]()
        {
            if (rebootTracker.IsPipeDestroyed()) {
                tablet.ReconnectPipe();
                tablet.WaitReady();
                tablet.RecoverSession();
                rebootTracker.ClearPipeDestroyed();
            }
        };

        ui32 failures = 0;

        const TString shardId = "shard";
        const TString shardNodeName = CreateGuidAsString();
        const ui64 opLogEntryId = Max<ui64>();

        //
        // Pre-creating N fake node-refs to apply the rename op to.
        //

        const ui32 iterations = 10;
        TVector<TString> fileNames;

        for (ui32 i = 0; i < iterations;) {
            auto fileName = TStringBuilder() << "file" << i;
            tablet.SendUnsafeCreateNodeRefRequest(
                dir,
                fileName,
                0 /* childId */,
                shardId,
                shardNodeName);
            auto response = tablet.RecvUnsafeCreateNodeRefResponse();
            reconnectIfNeeded();
            if (HasError(response->GetError())) {
                continue;
            }

            fileNames.push_back(fileName);
            ++i;
        }

        //
        // Calling CommitRenameNodeInSource for each of those fake node-refs.
        // Comparing the response to the expected values as well, not just
        // checking CommitIdOverflow processing logic.
        //

        for (ui32 i = 0; i < iterations; ++i) {
            auto newFileName = TStringBuilder() << "new-file" << i;
            auto dstShardId = TStringBuilder() << "shard" << i;

            auto renameNodeRequest = tablet.CreateRenameNodeRequest(
                dir,
                fileNames[i],
                dstDir,
                newFileName);

            NProtoPrivate::TRenameNodeInDestinationResponse subResponse;

            tablet.SendCommitRenameNodeInSourceRequest(
                renameNodeRequest->Record,
                subResponse,
                opLogEntryId,
                dstShardId,
                0 // tabletRequestId, doesn't matter for this test
            );
            auto response = tablet.RecvCommitRenameNodeInSourceResponse();
            reconnectIfNeeded();

            if (HasError(response->GetError())) {
                UNIT_ASSERT_VALUES_EQUAL_C(
                    E_REJECTED,
                    response->GetStatus(),
                    FormatError(response->GetError()));
                ++failures;
                continue;
            }

            tablet.SendUnsafeGetNodeRefRequest(dir, fileNames[i]);
            auto getNodeRefResponse = tablet.RecvUnsafeGetNodeRefResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_NOENT,
                getNodeRefResponse->GetStatus(),
                FormatError(getNodeRefResponse->GetError()));
        }

        UNIT_ASSERT_C(
            rebootTracker.GetGenerationCount() >= 2,
            "Expected at least 2 different generations due to tablet reboot, "
            "got "
                << rebootTracker.GetGenerationCount());

        UNIT_ASSERT_GT(failures, 0);
    }

    TABLET_TEST_4K_ONLY(ShouldHandleCommitIdOverflowUponCompleteUnlinkNode)
    {
        const ui32 maxTabletStep = 8;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxTabletStep(maxTabletStep);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        const ui32 nodeIdx = env.AddDynamicNode();

        TTabletRebootTracker rebootTracker;

        const ui64 tabletId = env.BootIndexTablet(nodeIdx);
        OverrideDescribeFileStore(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            rebootTracker.GetEventFilter());

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto dir =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, "dir"));

        auto reconnectIfNeeded = [&]()
        {
            if (rebootTracker.IsPipeDestroyed()) {
                tablet.ReconnectPipe();
                tablet.WaitReady();
                tablet.RecoverSession();
                rebootTracker.ClearPipeDestroyed();
            }
        };

        ui32 failures = 0;

        const TString shardId = tablet.GetHeaders().FileSystemId;

        //
        // Pre-creating N fake external node-refs to apply the unlink op to.
        //

        const ui32 iterations = 5;
        TVector<TString> fileNames;
        TVector<TString> shardNodeNames;

        for (ui32 i = 0; i < iterations;) {
            auto fileName = TStringBuilder() << "file" << i;
            auto shardNodeName = CreateGuidAsString();
            tablet.SendUnsafeCreateNodeRefRequest(
                dir,
                fileName,
                0 /* childId */,
                shardId,
                shardNodeName);
            auto response = tablet.RecvUnsafeCreateNodeRefResponse();
            reconnectIfNeeded();
            if (HasError(response->GetError())) {
                continue;
            }

            fileNames.push_back(fileName);
            shardNodeNames.push_back(shardNodeName);
            ++i;
        }

        // Replayed UnlinkNodeInShard requests are routed back to this tablet.
        // Configure it as a shard so those requests do not require an active
        // client session while the tablet is still recovering.
        tablet.ConfigureAsShard(
            1 /* shardNo */,
            shardId,
            "main_fs" /* mainFileSystemId */);

        for (ui32 i = 0; i < iterations; ++i) {
            auto unlinkNodeRequest = tablet.CreateUnlinkNodeRequest(
                dir,
                fileNames[i],
                false /* unlinkDirectory */);

            NProto::TUnlinkNodeResponse unlinkResponse;

            ui64 opLogEntryId = 0;
            for (;;) {
                NProto::TOpLogEntry entry;
                auto* shardRequest =
                    entry.MutableUnlinkNodeInShardRequest();
                shardRequest->MutableHeaders()->CopyFrom(
                    unlinkNodeRequest->Record.GetHeaders());
                shardRequest->SetFileSystemId(shardId);
                shardRequest->SetNodeId(RootNodeId);
                shardRequest->SetName(shardNodeNames[i]);
                shardRequest->SetUnlinkDirectory(false);
                shardRequest->MutableOriginalRequest()->CopyFrom(
                    unlinkNodeRequest->Record);
                shardRequest->SetShouldUnlockUponCompletion(true);

                tablet.SendWriteOpLogEntryRequest(std::move(entry));
                auto writeResponse = tablet.RecvWriteOpLogEntryResponse();
                reconnectIfNeeded();
                if (HasError(writeResponse->GetError())) {
                    UNIT_ASSERT_VALUES_EQUAL_C(
                        E_REJECTED,
                        writeResponse->GetStatus(),
                        FormatError(writeResponse->GetError()));
                    continue;
                }

                opLogEntryId = writeResponse->OpLogEntryId;
                break;
            }

            tablet.SendCompleteUnlinkNodeRequest(
                unlinkNodeRequest->Record,
                unlinkResponse,
                opLogEntryId);
            auto response = tablet.RecvCompleteUnlinkNodeResponse();
            reconnectIfNeeded();

            if (HasError(response->GetError())) {
                UNIT_ASSERT_VALUES_EQUAL_C(
                    E_REJECTED,
                    response->GetStatus(),
                    FormatError(response->GetError()));
                ++failures;
            }

            // If CompleteUnlinkNode overflows, its real op-log entry must
            // survive the transaction and be replayed after the reboot.  The
            // replay must eventually remove the node ref from the leader.
            tablet.SendUnsafeGetNodeRefRequest(dir, fileNames[i]);
            auto getNodeRefResponse = tablet.RecvUnsafeGetNodeRefResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_NOENT,
                getNodeRefResponse->GetStatus(),
                FormatError(getNodeRefResponse->GetError()));
        }

        UNIT_ASSERT_C(
            rebootTracker.GetGenerationCount() >= 3,
            "Expected at least 3 different generations due to tablet reboot, "
            "got "
                << rebootTracker.GetGenerationCount());

        UNIT_ASSERT_GT(failures, 0);
    }

    TABLET_TEST_4K_ONLY(ShouldRetryUnlinkDirectoryInShardUponReboot)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetDirectoryCreationInShardsEnabled(true);
        TTestEnv env(testEnvConfig, storageConfig);

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        bool intercepted = false;
        bool shouldIntercept = true;
        auto interceptor = [&] (auto& runtime, auto& event) {
            Y_UNUSED(runtime);

            switch (event->GetTypeRewrite()) {
                case TEvService::EvUnlinkNodeRequest: {
                    using TRequest = TEvService::TEvUnlinkNodeRequest;
                    const auto& rec = event->template Get<TRequest>()->Record;
                    const bool isMainTabletRequest =
                        rec.GetHeaders().GetBehaveAsDirectoryTablet();
                    if (shouldIntercept && !isMainTabletRequest) {
                        intercepted = true;
                        return true;
                    }
                    break;
                }
            }

            return false;
        };

        OverrideDescribeFileStore(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            interceptor);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.ConfigureShards(true);
        tablet.ReconnectPipe();
        tablet.WaitReady();
        tablet.InitSession("client", "session");

        //
        // Setting shardNo to a non-zero value to make the tablet ignore session
        // checks upon UnlinkNodeInShard request.
        //

        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */);

        const TString shardId1 = "shard1";
        const TString name1 = "name1";
        const TString uuid1 = CreateGuidAsString();

        const ui64 nodeId =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, uuid1));
        CreateExternalRef(tablet, RootNodeId, name1, shardId1, uuid1);

        tablet.SendUnlinkNodeRequest(
            RootNodeId,
            name1,
            true /* unlinkDirectory */,
            0 /* requestId */,
            true /* behaveAsDirectoryTablet */);

        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(1));
        UNIT_ASSERT(intercepted);

        //
        // NodeRef should still exist.
        //

        {
            const auto nodeRef =
                tablet.UnsafeGetNodeRef(RootNodeId, name1)->Record;
            UNIT_ASSERT_VALUES_EQUAL(shardId1, nodeRef.GetShardId());
            UNIT_ASSERT_VALUES_EQUAL(uuid1, nodeRef.GetShardNodeName());
        }

        //
        // Node should still exist as well.
        //

        {
            const auto node = tablet.UnsafeGetNode(nodeId)->Record.GetNode();
            UNIT_ASSERT_VALUES_EQUAL(nodeId, node.GetId());
            UNIT_ASSERT_VALUES_EQUAL(
                static_cast<ui64>(NProto::E_DIRECTORY_NODE),
                node.GetType());
        }

        //
        // Rebooting - Unlink request should be re-sent upon tablet start.
        //

        shouldIntercept = false;
        tablet.RebootTablet();
        tablet.ReconnectPipe();
        tablet.WaitReady();
        tablet.RecoverSession();

        //
        // NodeRef should be deleted.
        //

        {
            tablet.SendUnsafeGetNodeRefRequest(RootNodeId, name1);
            auto response = tablet.RecvUnsafeGetNodeRefResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_NOENT,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        //
        // Node should be deleted as well.
        //

        {
            tablet.SendUnsafeGetNodeRequest(nodeId);
            auto response = tablet.RecvUnsafeGetNodeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_NOENT,
                response->GetStatus(),
                FormatError(response->GetError()));
        }
    }

    TABLET_TEST_4K_ONLY(ShouldNotRequireActiveSessionForGetNodeAttrToShard)
    {
        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);

        //
        // Setting shardNo to a non-zero value to make the tablet ignore session
        // checks.
        //

        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            false /* directoryCreationInShardsEnabled, doesn't matter*/);

        const ui64 nodeId = 111;
        const TString name = "name";
        tablet.UnsafeCreateNode(nodeId, 4_KB);
        tablet.UnsafeCreateNodeRef(
            RootNodeId,
            name,
            nodeId,
            "" /* shardId */,
            "" /* shardNodeName */);

        const auto attr = tablet.GetNodeAttr(nodeId)->Record.GetNode();
        UNIT_ASSERT_VALUES_EQUAL(nodeId, attr.GetId());
        UNIT_ASSERT_VALUES_EQUAL(4_KB, attr.GetSize());

        const auto responses = tablet.GetNodeAttrBatch(
            RootNodeId,
            TVector<TString>{name})->Record.GetResponses();
        UNIT_ASSERT_VALUES_EQUAL(1, responses.size());
        UNIT_ASSERT_VALUES_EQUAL(nodeId, responses[0].GetNode().GetId());
        UNIT_ASSERT_VALUES_EQUAL(4_KB, responses[0].GetNode().GetSize());
    }

    TABLET_TEST_4K_ONLY(ShouldRestoreSymLinkWithUnsafeCreateNode)
    {
        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        const ui64 nodeId = 111;
        const TString target = "/target/path";

        auto request =
            tablet.CreateUnsafeCreateNodeRequest(nodeId, target.size());
        request->Record.MutableNode()->SetType(NProto::E_LINK_NODE);
        request->Record.SetSymLink(target);

        tablet.SendRequest(std::move(request));
        auto response = tablet.RecvUnsafeCreateNodeResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            FormatError(response->GetError()));

        auto readLinkResponse = tablet.ReadLink(nodeId);
        UNIT_ASSERT_VALUES_EQUAL(target, readLinkResponse->Record.GetSymLink());
    }

    TABLET_TEST_4K_ONLY(ShouldSetAttrsViaUnsafeCreateNode)
    {
        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        const ui64 nodeId = 111;

        auto request = tablet.CreateUnsafeCreateNodeRequest(nodeId, 0);
        auto* node = request->Record.MutableNode();
        node->SetType(NProto::E_DIRECTORY_NODE);
        node->SetMode(0755);
        node->SetUid(100);
        node->SetGid(200);
        node->SetATime(1000);
        node->SetMTime(2000);
        node->SetCTime(3000);
        node->SetSize(4096);
        node->SetLinks(3);
        node->SetDevId(42);
        node->SetQuotaId(24);

        tablet.SendRequest(std::move(request));
        auto response = tablet.RecvUnsafeCreateNodeResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            FormatError(response->GetError()));

        const auto attr = tablet.GetNodeAttr(nodeId)->Record.GetNode();
        UNIT_ASSERT_VALUES_EQUAL(nodeId, attr.GetId());
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(NProto::E_DIRECTORY_NODE),
            attr.GetType());
        UNIT_ASSERT_VALUES_EQUAL(0755u, attr.GetMode());
        UNIT_ASSERT_VALUES_EQUAL(100u, attr.GetUid());
        UNIT_ASSERT_VALUES_EQUAL(200u, attr.GetGid());
        UNIT_ASSERT_VALUES_EQUAL(1000u, attr.GetATime());
        UNIT_ASSERT_VALUES_EQUAL(2000u, attr.GetMTime());
        UNIT_ASSERT_VALUES_EQUAL(3000u, attr.GetCTime());
        UNIT_ASSERT_VALUES_EQUAL(4096u, attr.GetSize());
        UNIT_ASSERT_VALUES_EQUAL(3u, attr.GetLinks());
        UNIT_ASSERT_VALUES_EQUAL(42u, attr.GetDevId());
        UNIT_ASSERT_VALUES_EQUAL(24u, attr.GetQuotaId());
    }

    TABLET_TEST_4K_ONLY(ShouldSendGetNodeAttrRequestWithoutBehaveAsDirectoryTabletFlagUponCreateNode)
    {
        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);
        OverrideDescribeFileStore(env.GetRuntime(), nodeIdx, tabletId);

        NMonitoring::TDynamicCountersPtr counters =
            new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(counters);

        auto nodeOpErrorFromShardCounter = counters->GetCounter(
            "AppCriticalEvents/ReceivedNodeOpErrorFromShard",
            true);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);

        //
        // Need to configure shards and DirectoryCreationInShardsEnabled to
        // trigger the right logic in the BehaveAShard func.
        //

        const TString shardId = "shard";
        tablet.ConfigureShards(
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>{shardId});
        tablet.ReconnectPipe();
        tablet.WaitReady();

        //
        // Setting shardNo to a non-zero value to make the tablet ignore session
        // checks.
        //

        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled - matters for this test*/,
            TVector<TString>{shardId});

        //
        // Creating a node in shard.
        //

        const ui64 nodeId = 111;
        const TString name = CreateGuidAsString();
        tablet.UnsafeCreateNode(nodeId, 0 /* size */);
        tablet.UnsafeCreateNodeRef(
            RootNodeId,
            name,
            nodeId,
            "" /* shardId */,
            "" /* shardNodeName */);

        //
        // Writing a CreateNodeInShardRequest to OpLog to trigger a
        // TCreateNodeRequest to shard upon tablet reboot. This will hit our
        // pre-created node and will trigger a TGetNodeAttrRequest. Which will
        // succeed only if the BehaveAsDirectoryTablet flag is false because
        // otherwise a E_FS_INVALID_SESSION error will be returned.
        //

        NProto::TOpLogEntry entry;
        const ui64 entryId = 1;
        entry.SetEntryId(entryId);
        auto* createNode = entry.MutableCreateNodeRequest();
        // the original request is expected to have this flag set to true
        createNode->MutableHeaders()->SetBehaveAsDirectoryTablet(true);
        createNode->MutableFile();
        createNode->SetNodeId(RootNodeId);
        createNode->SetName(name);
        createNode->SetFileSystemId(shardId);
        tablet.WriteOpLogEntry(std::move(entry));

        tablet.RebootTablet();
        tablet.ReconnectPipe();
        tablet.WaitReady();

        //
        // OpLogEntry should have already been processed and deleted.
        //

        auto opLogEntryResponse = tablet.GetOpLogEntry(entryId);
        UNIT_ASSERT_C(
            !opLogEntryResponse->OpLogEntry.Defined(),
            opLogEntryResponse->OpLogEntry->ShortUtf8DebugString());

        UNIT_ASSERT_VALUES_EQUAL(0, nodeOpErrorFromShardCounter->Val());
    }

    TABLET_TEST_4K_ONLY(ShouldUnlockNodeIdUponUnlinkForParentlessFileSystems)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetDirectoryCreationInShardsEnabled(true);
        storageConfig.SetParentlessFilesOnly(true);
        TTestEnv env(testEnvConfig, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.ConfigureShards(true);
        tablet.ReconnectPipe();
        tablet.WaitReady();
        tablet.InitSession("client", "session");

        const ui64 nodeId = 111;
        tablet.UnsafeCreateNode(nodeId, 4_KB);

        tablet.UnlinkNode(nodeId, "" /* name */, false /* unlinkDirectory */);
        auto response = tablet.SendAndRecvUnlinkNode(
            nodeId,
            "" /* name */,
            false /* unlinkDirectory */);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_FS_NOENT,
            response->GetStatus(),
            FormatError(response->GetError()));
    }

    void TestUnlinkWithMismatchedNodeType(
        const TFileSystemConfig& tabletConfig,
        const TTestEnvConfig& testEnvConfig,
        bool unlinkDirectory,
        ui32 expectedStatus)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetDirectoryCreationInShardsEnabled(true);
        TTestEnv env(testEnvConfig, storageConfig);

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);
        OverrideDescribeFileStore(env.GetRuntime(), nodeIdx, tabletId);

        NMonitoring::TDynamicCountersPtr counters =
            new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(counters);

        auto nodeOpErrorFromShardCounter = counters->GetCounter(
            "AppCriticalEvents/ReceivedNodeOpErrorFromShard",
            true);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.ConfigureShards(true);
        tablet.ReconnectPipe();
        tablet.WaitReady();
        tablet.InitSession("client", "session");

        const TString shardId1 = "shard1";
        const TString name1 = "name1";
        const TString uuid1 = CreateGuidAsString();

        const auto nodeArgs = unlinkDirectory
            ? TCreateNodeArgs::File(RootNodeId, uuid1)
            : TCreateNodeArgs::Directory(RootNodeId, uuid1);
        CreateNode(tablet, nodeArgs);
        CreateExternalRef(tablet, RootNodeId, name1, shardId1, uuid1);

        auto response =
            tablet.SendAndRecvUnlinkNode(RootNodeId, name1, unlinkDirectory);
        UNIT_ASSERT_VALUES_EQUAL_C(
            expectedStatus,
            response->GetStatus(),
            FormatError(response->GetError()));

        UNIT_ASSERT_VALUES_EQUAL(0, nodeOpErrorFromShardCounter->Val());
    }

    TABLET_TEST_4K_ONLY(ShouldReturnErrorUponFileUnlinkWithUnlinkDirectoryFlag)
    {
        TestUnlinkWithMismatchedNodeType(
            tabletConfig,
            testEnvConfig,
            true /* unlinkDirectory */,
            E_FS_NOTDIR);
    }

    TABLET_TEST_4K_ONLY(ShouldReturnIsDirWithoutUnlinkDirectoryFlag)
    {
        TestUnlinkWithMismatchedNodeType(
            tabletConfig,
            testEnvConfig,
            false /* unlinkDirectory */,
            E_FS_ISDIR);
    }

    void DoTestShouldProperlyCompleteUnlinkNodeUponTabletRebootAfterRenameNode(
        const TFileSystemConfig& tabletConfig,
        const TTestEnvConfig& testEnvConfig,
        bool useRenameInDestination)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetDirectoryCreationInShardsEnabled(true);
        TTestEnv env(testEnvConfig, storageConfig);

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);
        bool intercepted = false;
        bool shouldIntercept = true;
        auto interceptor = [&] (auto& runtime, auto& event) {
            Y_UNUSED(runtime);

            switch (event->GetTypeRewrite()) {
                case TEvService::EvUnlinkNodeRequest: {
                    if (shouldIntercept) {
                        intercepted = true;
                        return true;
                    }
                    break;
                }
            }

            return false;
        };
        OverrideDescribeFileStore(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            interceptor);

        NMonitoring::TDynamicCountersPtr counters =
            new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(counters);

        auto critEventCounter = counters->GetCounter(
            "AppCriticalEvents/InvalidNodeRefUponCompleteUnlinkNode",
            true);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.ConfigureShards(true);
        tablet.ReconnectPipe();
        tablet.WaitReady();
        tablet.InitSession("client", "session");

        //
        //  Scenario:
        //
        //  uuid1 -> id1 (file)
        //  name1 -> uuid1
        //
        //  uuid2 -> id2 (file)
        //  name2 -> uuid2
        //
        //  move name1 to name2
        //  intercept UnlinkNodeRequest
        //  reboot
        //  check that unlinking completes successfully
        //

        const TString shardId1 = "shard1";
        const TString name1 = "name1";
        const TString uuid1 = CreateGuidAsString();

        // NodeRefs should be managed by the same shard for the RenameNode test
        const TString shardId2 = useRenameInDestination ? "shard2" : shardId1;
        const TString name2 = "name2";
        const TString uuid2 = CreateGuidAsString();

        CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, uuid1));
        CreateExternalRef(tablet, RootNodeId, name1, shardId1, uuid1);

        CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, uuid2));
        CreateExternalRef(tablet, RootNodeId, name2, shardId2, uuid2);

        if (useRenameInDestination) {
            tablet.SendRenameNodeInDestinationRequest(
                RootNodeId,
                name2,
                shardId1,
                uuid1);
        } else {
            tablet.SendRenameNodeRequest(RootNodeId, name1, RootNodeId, name2);
        }

        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(1));
        UNIT_ASSERT(intercepted);

        //
        // OpLogEntry should be present.
        //

        {
            auto response = tablet.ListOpLogEntries();
            UNIT_ASSERT_VALUES_EQUAL(1, response->OpLogEntries.size());
            const auto& e = response->OpLogEntries[0];
            UNIT_ASSERT_C(e.HasUnlinkNodeInShardRequest(), e.Utf8DebugString());
            UNIT_ASSERT_C(
                !e.GetUnlinkNodeInShardRequest().HasOriginalRequest(),
                e.GetUnlinkNodeInShardRequest().GetOriginalRequest()
                    .Utf8DebugString());
        }

        //
        // Rebooting - Abort request should be re-sent upon tablet start.
        //

        shouldIntercept = false;
        tablet.RebootTablet();
        tablet.ReconnectPipe();
        tablet.WaitReady();
        tablet.RecoverSession();

        //
        // E_REJECTED is expected because tablet actor died.
        //

        if (useRenameInDestination) {
            auto response = tablet.RecvRenameNodeInDestinationResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                FormatError(response->GetError()));
        } else {
            auto response = tablet.RecvRenameNodeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        //
        // OpLogEntry should be deleted.
        //

        {
            auto response = tablet.ListOpLogEntries();
            UNIT_ASSERT_VALUES_EQUAL(0, response->OpLogEntries.size());
        }

        UNIT_ASSERT_VALUES_EQUAL(0, critEventCounter->Val());
    }

    TABLET_TEST_4K_ONLY(
        TestShouldProperlyCompleteUnlinkNodeUponTabletRebootAfterRenameNodeInDestination)
    {
        DoTestShouldProperlyCompleteUnlinkNodeUponTabletRebootAfterRenameNode(
            tabletConfig,
            testEnvConfig,
            true /* useRenameInDestination */);
    }

    TABLET_TEST_4K_ONLY(
        TestShouldProperlyCompleteUnlinkNodeUponTabletRebootAfterRenameNode)
    {
        DoTestShouldProperlyCompleteUnlinkNodeUponTabletRebootAfterRenameNode(
            tabletConfig,
            testEnvConfig,
            false /* useRenameInDestination */);
    }

    void TestUnlinkWhileNodeRefLocked(
        const TTestEnvConfig& testEnvConfig,
        const TFileSystemConfig& tabletConfig,
        bool waitForLockedNodeRefs)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetWaitForLockedNodeRefsEnabled(waitForLockedNodeRefs);
        TTestEnv env(testEnvConfig, storageConfig);

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        auto& runtime = env.GetRuntime();
        TIndexTabletClient tablet(runtime, nodeIdx, tabletId, tabletConfig);

        tablet.InitSession("client", "session");

        tablet.CreateNode(TCreateNodeArgs::File(RootNodeId, "source"));

        TAutoPtr<IEventHandle> heldPut;
        runtime.SetEventFilter(
            [&](auto&, TAutoPtr<IEventHandle>& ev)
            {
                if (!heldPut && ev->GetTypeRewrite() == TEvBlobStorage::EvPut) {
                    heldPut = std::move(ev);
                    return true;
                }
                return false;
            });

        // Hold the rename commit so the destination stays locked.
        tablet.SendRenameNodeRequest(RootNodeId, "source", RootNodeId, "file");
        runtime.DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&] { return heldPut != nullptr; }});
        runtime.SetEventFilter(TTestActorRuntimeBase::DefaultFilterFunc);

        const ui64 requestId = 111;
        tablet.SendUnlinkNodeRequest(RootNodeId, "file", false, requestId);
        if (waitForLockedNodeRefs) {
            // Queue a duplicate and an independent unlink behind the first.
            tablet.SendUnlinkNodeRequest(RootNodeId, "file", false, requestId);
            tablet.SendUnlinkNodeRequest(
                RootNodeId,
                "file",
                false,
                requestId + 1);
            tablet.WaitReady();
        } else {
            UNIT_ASSERT_VALUES_EQUAL(
                E_REJECTED,
                tablet.RecvUnlinkNodeResponse()->GetStatus());
        }

        runtime.Send(heldPut.Release(), nodeIdx);

        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            tablet.RecvRenameNodeResponse()->GetStatus());
        if (!waitForLockedNodeRefs) {
            return;
        }

        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            tablet.RecvUnlinkNodeResponse()->GetStatus());
        // The duplicate returns before taking the lock. The next waiter
        // still needs to run and see that the file is gone.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            tablet.RecvUnlinkNodeResponse()->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(
            E_FS_NOENT,
            tablet.RecvUnlinkNodeResponse()->GetStatus());
    }

    TABLET_TEST_4K_ONLY(ShouldRejectUnlinkWhenWaitingForLockedNodeRefsIsDisabled)
    {
        TestUnlinkWhileNodeRefLocked(testEnvConfig, tabletConfig, false);
    }

    TABLET_TEST_4K_ONLY(ShouldResumeQueuedUnlinksAfterDuplicateReply)
    {
        TestUnlinkWhileNodeRefLocked(testEnvConfig, tabletConfig, true);
    }

    TABLET_TEST_4K_ONLY(ShouldRejectCreateHandleWhileUnlinking)
    {
        // The following sequence was observed:
        // 1. TIndexTabletActor::ExecuteTx_UnlinkNode
        // 2. TIndexTabletActor::ExecuteTx_CreateHandle
        // 3. TIndexTabletActor::CompleteTx_UnlinkNode
        // 4. TIndexTabletActor::CompleteTx_CreateHandle
        // Before the fix, this sequence resulted in a dangling NodeRef.
        // This test reproduces the same scenario, with one difference:
        // TIndexTabletActor::ExecuteTx_CreateHandle is not actually called
        // because TIndexTabletActor::HandleCreateHandle attempts to acquire the
        // NodeRef lock early. The goal of this test is to verify that, under
        // these circumstances, CreateHandle returns E_REJECTED.

        NProto::TStorageConfig storageConfig;
        TTestEnv env(testEnvConfig, storageConfig);

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        const TString fileName = "file1";
        tablet.CreateNode(
            TCreateNodeArgs::File(RootNodeId, fileName));

        TAutoPtr<IEventHandle> event;
        env.GetRuntime().SetEventFilter(
            [&](auto& runtime, TAutoPtr<IEventHandle>& ev)
            {
                Y_UNUSED(runtime);
                if (!event &&
                    ev->GetTypeRewrite() == TEvBlobStorage::EvPut)
                {
                    event = std::move(ev);
                    return true;
                }
                return false;
            });

        const ui64 requestId = 111;

        // Send unlink node request and postpone completion of the transaction
        // by catching TEvBlobStorage::EvPut.
        tablet.SendUnlinkNodeRequest(
            RootNodeId,
            "file1",
            false, // unlinkDirectory
            requestId);

        env.GetRuntime().DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&]()
                { return event != nullptr; }});

        env.GetRuntime().SetEventFilter(
            TTestActorRuntimeBase::DefaultFilterFunc);

        // Send create handle request that should return E_REJECTED.
        tablet.SendCreateHandleRequest(
            RootNodeId,
            fileName,
            TCreateHandleArgs::CREATE_EXL);

        env.GetRuntime().Send(event.Release(), nodeIdx);

        auto unlinkResponse = tablet.RecvUnlinkNodeResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            unlinkResponse->GetError().GetCode(),
            unlinkResponse->GetError().GetMessage());

        auto createHandleResponse = tablet.RecvCreateHandleResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            createHandleResponse->GetError().GetCode(),
            createHandleResponse->GetError().GetMessage());

        // Check that we don't have a dangling link.
        const auto getNodeRefResponse =
            tablet.SendAndRecvUnsafeGetNodeRef(RootNodeId, fileName);

        UNIT_ASSERT_EQUAL_C(
            E_FS_NOENT,
            getNodeRefResponse->GetError().GetCode(),
            getNodeRefResponse->GetErrorReason());
    }

    TABLET_TEST_4K_ONLY(
        ShouldRejectCreateNodeWhileDirectoryIsBeingCreatedInShard)
    {
        // Sharded directory creation is two-phase: the directory tablet
        // commits the NodeRef (parent, name) -> (shardId, shardNodeName) and
        // only then creates the node in the shard. Until the shard node is
        // created the ref stays locked and a concurrent CreateNode with the
        // same name should get E_REJECTED. E_FS_EXIST should only be
        // returned once the ref is unlocked and the entry is fully visible.

        NProto::TStorageConfig storageConfig;
        storageConfig.SetDirectoryCreationInShardsEnabled(true);
        TTestEnv env(testEnvConfig, storageConfig);

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        const TString shardId = "test_shard";

        TAutoPtr<IEventHandle> shardCreateEvent;
        bool shouldIntercept = true;
        auto interceptor = [&](auto& runtime, TAutoPtr<IEventHandle>& event)
        {
            Y_UNUSED(runtime);
            if (shouldIntercept &&
                event->GetTypeRewrite() == TEvService::EvCreateNodeRequest)
            {
                auto* msg =
                    event->template Get<TEvService::TEvCreateNodeRequest>();
                if (msg->Record.GetFileSystemId() == shardId) {
                    shardCreateEvent = std::move(event);
                    return true;
                }
            }
            return false;
        };
        OverrideDescribeFileStore(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            interceptor);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);

        tablet.ConfigureShards(
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>{shardId});
        tablet.ReconnectPipe();
        tablet.WaitReady();

        tablet.ConfigureAsShard(
            1 /* shardNo */,
            shardId,
            "test_main_fs",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>{shardId});

        tablet.InitSession("client", "session");

        const TString name = "dir";

        //
        // Client A creates a directory. The tx commits NodeRef + OpLog, then
        // the CreateNode addressed to the shard is intercepted, freezing the
        // window between the ref commit and the shard node creation.
        //

        {
            auto request = tablet.CreateCreateNodeRequest(
                TCreateNodeArgs::Directory(RootNodeId, name),
                100 /* requestId */);
            request->Record.MutableHeaders()->SetBehaveAsDirectoryTablet(true);
            tablet.SendRequest(std::move(request));
        }

        env.GetRuntime().DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&]()
                { return shardCreateEvent != nullptr; }});

        //
        // Client B: CreateNode with the same name - the ref is locked, so
        // the request should be rejected for a retry.
        //

        auto createNode = [&](ui64 requestId)
        {
            auto request = tablet.CreateCreateNodeRequest(
                TCreateNodeArgs::Directory(RootNodeId, name),
                requestId);
            request->Record.MutableHeaders()->SetBehaveAsDirectoryTablet(true);
            tablet.SendRequest(std::move(request));
            auto response = tablet.RecvCreateNodeResponse();
            UNIT_ASSERT_C(response, "no CreateNode response");
            return response;
        };

        {
            const auto response = createNode(101);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        //
        // Client B: GetNodeAttr. The directory tablet resolves the name to
        // the shard ref...
        //

        TString shardNodeName;
        {
            tablet.SendGetNodeAttrRequest(RootNodeId, name);
            auto response = tablet.RecvGetNodeAttrResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                FormatError(response->GetError()));
            const auto& node = response->Record.GetNode();
            UNIT_ASSERT_VALUES_EQUAL(shardId, node.GetShardFileSystemId());
            shardNodeName = node.GetShardNodeName();
            UNIT_ASSERT(!shardNodeName.empty());
            UNIT_ASSERT(response->Record.GetIsNodeRefLocked());
        }

        //
        // ...and the shard hop (emulated here the same way the service actor
        // does it) shows that the shard node does not exist yet.
        //

        {
            tablet.SendGetNodeAttrRequest(RootNodeId, shardNodeName);
            auto response = tablet.RecvGetNodeAttrResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_NOENT,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        //
        // Releasing the shard CreateNode completes the directory creation:
        // client A's request succeeds, the ref gets unlocked and CreateNode
        // starts returning E_FS_EXIST.
        //

        shouldIntercept = false;
        env.GetRuntime().Send(shardCreateEvent.Release(), nodeIdx);

        {
            auto response = tablet.RecvCreateNodeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        // both the TDurableClient-style retry, which keeps the
        // guest-generated request id, and a new request observe the created
        // directory
        for (const ui64 requestId: {101, 102}) {
            const auto response = createNode(requestId);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_EXIST,
                response->GetStatus(),
                FormatError(response->GetError()));
        }

        {
            tablet.SendGetNodeAttrRequest(RootNodeId, shardNodeName);
            auto response = tablet.RecvGetNodeAttrResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                FormatError(response->GetError()));
            UNIT_ASSERT_VALUES_EQUAL(
                static_cast<ui32>(NProto::E_DIRECTORY_NODE),
                static_cast<ui32>(response->Record.GetNode().GetType()));
        }
    }
}

}   // namespace NCloud::NFileStore::NStorage
