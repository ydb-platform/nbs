#include "tablet.h"

#include <cloud/filestore/libs/service/filestore.h>
#include <cloud/filestore/libs/storage/testlib/helpers.h>
#include <cloud/filestore/libs/storage/testlib/tablet_client.h>
#include <cloud/filestore/libs/storage/testlib/test_env.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/hash.h>
#include <util/generic/size_literals.h>
#include <util/string/builder.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TIndexTabletTest_Quotas)
{
    Y_UNIT_TEST(ShouldCreateAndListQuotas)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        auto quota1 = tablet.CreateQuota("quota1", 1_GB, 10)->Record.GetQuota();
        UNIT_ASSERT_VALUES_EQUAL(1u, quota1.GetQuotaId());
        UNIT_ASSERT_VALUES_EQUAL("quota1", quota1.GetName());
        UNIT_ASSERT_VALUES_EQUAL(1_GB, quota1.GetMaxBytes());
        UNIT_ASSERT_VALUES_EQUAL(10u, quota1.GetMaxNodes());
        UNIT_ASSERT(quota1.GetCreationTimestampUs() != 0);

        auto quota2 = tablet.CreateQuota("quota2", 2_GB, 20)->Record.GetQuota();
        UNIT_ASSERT_VALUES_EQUAL(2u, quota2.GetQuotaId());

        auto response = tablet.ListQuotas();
        UNIT_ASSERT_VALUES_EQUAL(2, response->Record.QuotasSize());

        THashMap<ui32, NProto::TQuota> quotaById;
        for (const auto& quota: response->Record.GetQuotas()) {
            quotaById[quota.GetQuotaId()] = quota;
        }

        UNIT_ASSERT_VALUES_EQUAL("quota1", quotaById[1].GetName());
        UNIT_ASSERT_VALUES_EQUAL(1_GB, quotaById[1].GetMaxBytes());
        UNIT_ASSERT_VALUES_EQUAL(10u, quotaById[1].GetMaxNodes());
        UNIT_ASSERT_VALUES_EQUAL("quota2", quotaById[2].GetName());
        UNIT_ASSERT_VALUES_EQUAL(2_GB, quotaById[2].GetMaxBytes());
        UNIT_ASSERT_VALUES_EQUAL(20u, quotaById[2].GetMaxNodes());
    }

    Y_UNIT_TEST(ShouldKeepExistingQuotaUponCreateAndReplaceLimitsUponUpdate)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        // only an existing quota can be updated
        auto response = tablet.AssertUpdateQuotaFailed("quota", 2_GB, 200);
        UNIT_ASSERT_VALUES_EQUAL(E_NOT_FOUND, response->GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(0, tablet.ListQuotas()->Record.QuotasSize());

        auto created =
            tablet.CreateQuota("quota", 1_GB, 100)->Record.GetQuota();

        // a repeated create changes nothing
        auto repeated = tablet.CreateQuota("quota", 1_GB, 100);
        UNIT_ASSERT_VALUES_EQUAL(S_ALREADY, repeated->GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            created.GetQuotaId(),
            repeated->Record.GetQuota().GetQuotaId());

        // and it can't change the limits
        auto rejected = tablet.AssertCreateQuotaFailed("quota", 2_GB, 200);
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, rejected->GetError().GetCode());

        auto updated =
            tablet.UpdateQuota("quota", 2_GB, 200)->Record.GetQuota();

        UNIT_ASSERT_VALUES_EQUAL(created.GetQuotaId(), updated.GetQuotaId());
        UNIT_ASSERT_VALUES_EQUAL(2_GB, updated.GetMaxBytes());
        UNIT_ASSERT_VALUES_EQUAL(200u, updated.GetMaxNodes());
        UNIT_ASSERT_VALUES_EQUAL(
            created.GetCreationTimestampUs(),
            updated.GetCreationTimestampUs());

        UNIT_ASSERT_VALUES_EQUAL(1, tablet.ListQuotas()->Record.QuotasSize());
    }

    Y_UNIT_TEST(ShouldNotReuseQuotaIdAfterDelete)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        tablet.DeleteQuota("quota");   // noop, nothing exists yet

        const auto quotaId =
            tablet.CreateQuota("quota", 1_GB, 100)
                ->Record.GetQuota()
                .GetQuotaId();
        tablet.DeleteQuota("quota");
        UNIT_ASSERT_VALUES_EQUAL(0, tablet.ListQuotas()->Record.QuotasSize());

        // nodes may still carry the old id, so the same name gets a new one
        auto quota = tablet.CreateQuota("quota", 2_GB, 200)->Record.GetQuota();
        UNIT_ASSERT_VALUES_UNEQUAL(quotaId, quota.GetQuotaId());
        UNIT_ASSERT_VALUES_EQUAL(2_GB, quota.GetMaxBytes());
        UNIT_ASSERT_VALUES_EQUAL(200u, quota.GetMaxNodes());

        // and so does it after a reboot
        tablet.DeleteQuota("quota");
        tablet.RebootTablet();
        const auto newQuotaId =
            tablet.CreateQuota("quota", 1_GB, 100)
                ->Record.GetQuota()
                .GetQuotaId();
        UNIT_ASSERT_VALUES_EQUAL(quota.GetQuotaId() + 1, newQuotaId);
    }

    Y_UNIT_TEST(ShouldRejectCreateQuotaPastMaxQuotasLimit)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        for (ui32 i = 1; i <= MaxQuotas; ++i) {
            tablet.CreateQuota(TStringBuilder() << "quota" << i, 1_GB, 100);
        }
        UNIT_ASSERT_VALUES_EQUAL(
            MaxQuotas,
            tablet.ListQuotas()->Record.QuotasSize());

        // a brand new name past the limit is rejected
        tablet.AssertCreateQuotaFailed("extra", 1_GB, 100);
        UNIT_ASSERT_VALUES_EQUAL(
            MaxQuotas,
            tablet.ListQuotas()->Record.QuotasSize());

        // updating an already-existing quota is still allowed at the limit
        auto quota = tablet.UpdateQuota("quota1", 2_GB, 200)->Record.GetQuota();
        UNIT_ASSERT_VALUES_EQUAL(2_GB, quota.GetMaxBytes());
        UNIT_ASSERT_VALUES_EQUAL(200u, quota.GetMaxNodes());

        // freeing up a slot by deleting one allows a new name again
        tablet.DeleteQuota("quota1");
        tablet.CreateQuota("extra", 1_GB, 100);
        UNIT_ASSERT_VALUES_EQUAL(
            MaxQuotas,
            tablet.ListQuotas()->Record.QuotasSize());
    }

    Y_UNIT_TEST(ShouldNotEnforceMaxQuotasLimitInShards)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.ConfigureAsShard(1, "main_fs_s1", "main_fs");

        // a shard may still hold quotas already deleted on the main tablet, so
        // it accepts any quota the main tablet propagates
        for (ui32 quotaId = 1; quotaId <= MaxQuotas + 1; ++quotaId) {
            auto request = tablet.CreateCreateQuotaRequest("", 1_GB, 100);
            request->Record.SetQuotaId(quotaId);
            tablet.SendRequest(std::move(request));
            auto response = tablet.RecvCreateQuotaResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetError().GetCode(),
                response->GetError().GetMessage());
        }

        UNIT_ASSERT_VALUES_EQUAL(
            MaxQuotas + 1,
            tablet.ListQuotas()->Record.QuotasSize());
    }

    Y_UNIT_TEST(ShouldRejectInvalidCreateQuotaRequest)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        tablet.AssertCreateQuotaFailed("", 1_GB, 100);
        tablet.AssertCreateQuotaFailed(
            TString(MaxQuotaName + 1, 'q'),
            1_GB,
            100);

        // ids are assigned by the main tablet, not by the caller
        auto request = tablet.CreateCreateQuotaRequest("quota", 1_GB, 100);
        request->Record.SetQuotaId(42);
        tablet.SendRequest(std::move(request));
        auto response = tablet.RecvCreateQuotaResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_ARGUMENT,
            response->GetError().GetCode(),
            response->GetError().GetMessage());

        UNIT_ASSERT_VALUES_EQUAL(0, tablet.ListQuotas()->Record.QuotasSize());
    }

    Y_UNIT_TEST(ShouldRejectInvalidUpdateQuotaRequest)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        for (const auto& name: {TString(), TString(MaxQuotaName + 1, 'q')}) {
            auto response = tablet.AssertUpdateQuotaFailed(name, 1_GB, 100);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_ARGUMENT,
                response->GetError().GetCode(),
                response->GetError().GetMessage());
        }

        // quotas are updated by name, the ids are internal
        auto request = tablet.CreateUpdateQuotaRequest("quota", 1_GB, 100);
        request->Record.SetQuotaId(42);
        tablet.SendRequest(std::move(request));
        auto response = tablet.RecvUpdateQuotaResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_ARGUMENT,
            response->GetError().GetCode(),
            response->GetError().GetMessage());

        UNIT_ASSERT_VALUES_EQUAL(0, tablet.ListQuotas()->Record.QuotasSize());
    }

    Y_UNIT_TEST(ShouldRejectInvalidDeleteQuotaRequest)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        const auto quotaId =
            tablet.CreateQuota("quota", 1_GB, 100)
                ->Record.GetQuota()
                .GetQuotaId();

        tablet.AssertDeleteQuotaFailed("");

        // quotas are deleted by name, the ids are internal
        auto request = tablet.CreateDeleteQuotaRequest("");
        request->Record.SetQuotaId(quotaId);
        tablet.SendRequest(std::move(request));
        auto response = tablet.RecvDeleteQuotaResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_ARGUMENT,
            response->GetError().GetCode(),
            response->GetError().GetMessage());

        UNIT_ASSERT_VALUES_EQUAL(1, tablet.ListQuotas()->Record.QuotasSize());
    }

    Y_UNIT_TEST(ShouldPersistQuotasAcrossReboot)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        auto quota = tablet.CreateQuota("quota", 1_GB, 100)->Record.GetQuota();

        tablet.RebootTablet();

        auto response = tablet.ListQuotas();
        UNIT_ASSERT_VALUES_EQUAL(1, response->Record.QuotasSize());

        const auto& reloaded = response->Record.GetQuotas(0);
        UNIT_ASSERT_VALUES_EQUAL(quota.GetQuotaId(), reloaded.GetQuotaId());
        UNIT_ASSERT_VALUES_EQUAL("quota", reloaded.GetName());
        UNIT_ASSERT_VALUES_EQUAL(1_GB, reloaded.GetMaxBytes());
        UNIT_ASSERT_VALUES_EQUAL(100u, reloaded.GetMaxNodes());

        // the name still resolves to the same quota
        UNIT_ASSERT_VALUES_EQUAL(
            quota.GetQuotaId(),
            tablet.CreateQuota("quota", 1_GB, 100)
                ->Record.GetQuota()
                .GetQuotaId());
    }

    Y_UNIT_TEST(ShouldMarkEmptyDirectoryWithQuotaId)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");
        tablet.CreateQuota("quota1", 1_GB, 10);

        auto dirId =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, "dir"));

        tablet.SetNodeAttr(TSetNodeAttrArgs(dirId).SetQuotaId(1));

        // re-marking with the same quota is a harmless no-op success
        tablet.SetNodeAttr(TSetNodeAttrArgs(dirId).SetQuotaId(1));
    }

    Y_UNIT_TEST(ShouldRejectMarkingWithZeroQuotaId)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto dirId =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, "dir"));
        tablet.AssertSetNodeAttrFailed(TSetNodeAttrArgs(dirId).SetQuotaId(0));
    }

    Y_UNIT_TEST(ShouldRejectMarkingNonEmptyDirectory)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");
        tablet.CreateQuota("quota1", 1_GB, 10);

        auto dirId =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, "dir"));
        CreateNode(tablet, TCreateNodeArgs::File(dirId, "file"));

        tablet.AssertSetNodeAttrFailed(TSetNodeAttrArgs(dirId).SetQuotaId(1));
    }

    Y_UNIT_TEST(ShouldRejectMarkingNonDirectory)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto fileId =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "file"));
        tablet.AssertSetNodeAttrFailed(TSetNodeAttrArgs(fileId).SetQuotaId(1));

        auto sockId =
            CreateNode(tablet, TCreateNodeArgs::Sock(RootNodeId, "sock"));
        tablet.AssertSetNodeAttrFailed(TSetNodeAttrArgs(sockId).SetQuotaId(1));

        auto fifoId =
            CreateNode(tablet, TCreateNodeArgs::Fifo(RootNodeId, "fifo"));
        tablet.AssertSetNodeAttrFailed(TSetNodeAttrArgs(fifoId).SetQuotaId(1));

        auto symLinkId = CreateNode(
            tablet,
            TCreateNodeArgs::SymLink(RootNodeId, "symlink", "target"));
        tablet.AssertSetNodeAttrFailed(
            TSetNodeAttrArgs(symLinkId).SetQuotaId(1));

        auto charDevId =
            CreateNode(tablet, TCreateNodeArgs::CharDev(RootNodeId, "chardev"));
        tablet.AssertSetNodeAttrFailed(
            TSetNodeAttrArgs(charDevId).SetQuotaId(1));

        auto blockDevId = CreateNode(
            tablet,
            TCreateNodeArgs::BlockDev(RootNodeId, "blockdev"));
        tablet.AssertSetNodeAttrFailed(
            TSetNodeAttrArgs(blockDevId).SetQuotaId(1));
    }

    Y_UNIT_TEST(ShouldTrackAndReportQuotaUsage)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        tablet.CreateQuota("quota1", 1_GB, 100);

        auto dirId =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, "dir"));
        tablet.SetNodeAttr(TSetNodeAttrArgs(dirId).SetQuotaId(1));

        // attaching the directory itself flips its QuotaId from 0 to 1,
        // which the UpdateNode usage hook treats as the node moving into
        // the new quota - so the attach point itself counts as +1 node
        auto usages = tablet.ListQuotas()->Record.GetUsages();
        UNIT_ASSERT_VALUES_EQUAL(1, usages.size());
        UNIT_ASSERT_VALUES_EQUAL(1u, usages[0].GetUsedNodes());
        UNIT_ASSERT_VALUES_EQUAL(0u, usages[0].GetUsedBytes());

        auto fileId = CreateNode(tablet, TCreateNodeArgs::File(dirId, "file"));
        tablet.SetNodeAttr(TSetNodeAttrArgs(fileId).SetSize(100));

        CreateNode(tablet, TCreateNodeArgs::Directory(dirId, "subdir"));

        THashMap<ui32, NProto::TQuotaUsage> usageByQuotaId;
        {
            auto response = tablet.ListQuotas();
            for (const auto& usage: response->Record.GetUsages()) {
                usageByQuotaId[usage.GetQuotaId()] = usage;
            }
        }

        UNIT_ASSERT_VALUES_EQUAL(1, usageByQuotaId.size());
        UNIT_ASSERT_VALUES_EQUAL(3u, usageByQuotaId[1].GetUsedNodes());
        UNIT_ASSERT_VALUES_EQUAL(100u, usageByQuotaId[1].GetUsedBytes());

        tablet.UnlinkNode(dirId, "file", false);

        usageByQuotaId.clear();
        {
            auto response = tablet.ListQuotas();
            for (const auto& usage: response->Record.GetUsages()) {
                usageByQuotaId[usage.GetQuotaId()] = usage;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(2u, usageByQuotaId[1].GetUsedNodes());
        UNIT_ASSERT_VALUES_EQUAL(0u, usageByQuotaId[1].GetUsedBytes());
    }

    Y_UNIT_TEST(ShouldPersistQuotaUsageAcrossReboot)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        tablet.CreateQuota("quota1", 1_GB, 100);

        auto dirId =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, "dir"));
        tablet.SetNodeAttr(TSetNodeAttrArgs(dirId).SetQuotaId(1));
        auto fileId = CreateNode(tablet, TCreateNodeArgs::File(dirId, "file"));
        tablet.SetNodeAttr(TSetNodeAttrArgs(fileId).SetSize(100));

        tablet.RebootTablet();

        auto usages = tablet.ListQuotas()->Record.GetUsages();
        UNIT_ASSERT_VALUES_EQUAL(1, usages.size());
        UNIT_ASSERT_VALUES_EQUAL(1u, usages[0].GetQuotaId());
        UNIT_ASSERT_VALUES_EQUAL(2u, usages[0].GetUsedNodes());
        UNIT_ASSERT_VALUES_EQUAL(100u, usages[0].GetUsedBytes());
    }

    Y_UNIT_TEST(ShouldRejectAttachingToUnknownQuotaId)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        // quota 99 is never defined via CreateQuota - attaching a directory to
        // it is rejected, same as attaching to any other nonexistent quota
        auto dirId =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, "dir"));
        tablet.AssertSetNodeAttrFailed(TSetNodeAttrArgs(dirId).SetQuotaId(99));
    }

    Y_UNIT_TEST(ShouldRemoveUsageWhenQuotaIsDeleted)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        tablet.CreateQuota("quota1", 1_GB, 100);

        auto dirId =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, "dir"));
        tablet.SetNodeAttr(TSetNodeAttrArgs(dirId).SetQuotaId(1));
        CreateNode(tablet, TCreateNodeArgs::File(dirId, "file"));

        {
            auto usages = tablet.ListQuotas()->Record.GetUsages();
            UNIT_ASSERT_VALUES_EQUAL(1, usages.size());
        }

        tablet.DeleteQuota("quota1");

        {
            auto usages = tablet.ListQuotas()->Record.GetUsages();
            UNIT_ASSERT_VALUES_EQUAL(0, usages.size());
        }

        // a re-created quota gets a new id, so the nodes still tagged with the
        // deleted one are no longer charged
        UNIT_ASSERT_VALUES_EQUAL(
            2u,
            tablet.CreateQuota("quota1", 1_GB, 100)
                ->Record.GetQuota()
                .GetQuotaId());
        CreateNode(tablet, TCreateNodeArgs::File(dirId, "file2"));
        {
            auto usages = tablet.ListQuotas()->Record.GetUsages();
            UNIT_ASSERT_VALUES_EQUAL(0, usages.size());
        }
    }

    Y_UNIT_TEST(ShouldNotChangeUsageOnRenameWithinTheSameQuota)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        tablet.CreateQuota("quota1", 1_GB, 100);

        // two separate directories, both attached to the same quota
        auto dir1Id =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, "dir1"));
        tablet.SetNodeAttr(TSetNodeAttrArgs(dir1Id).SetQuotaId(1));

        auto dir2Id =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, "dir2"));
        tablet.SetNodeAttr(TSetNodeAttrArgs(dir2Id).SetQuotaId(1));

        auto fileId = CreateNode(tablet, TCreateNodeArgs::File(dir1Id, "file"));
        tablet.SetNodeAttr(TSetNodeAttrArgs(fileId).SetSize(100));

        // dir1 + dir2 attach points + file = 3 nodes, 100 bytes
        auto usagesBefore = tablet.ListQuotas()->Record.GetUsages();
        UNIT_ASSERT_VALUES_EQUAL(1, usagesBefore.size());
        UNIT_ASSERT_VALUES_EQUAL(3u, usagesBefore[0].GetUsedNodes());
        UNIT_ASSERT_VALUES_EQUAL(100u, usagesBefore[0].GetUsedBytes());

        // moving the file between two directories under the same quota
        // shouldn't change anything - it's still the same quota either way
        tablet.RenameNode(dir1Id, "file", dir2Id, "file");

        auto usagesAfter = tablet.ListQuotas()->Record.GetUsages();
        UNIT_ASSERT_VALUES_EQUAL(1, usagesAfter.size());
        UNIT_ASSERT_VALUES_EQUAL(3u, usagesAfter[0].GetUsedNodes());
        UNIT_ASSERT_VALUES_EQUAL(100u, usagesAfter[0].GetUsedBytes());
    }

    Y_UNIT_TEST(ShouldRejectRenameAcrossQuotaDomains)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        tablet.CreateQuota("quota1", 1_GB, 100);
        tablet.CreateQuota("quota2", 1_GB, 100);

        auto dir1Id =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, "dir1"));
        tablet.SetNodeAttr(TSetNodeAttrArgs(dir1Id).SetQuotaId(1));

        auto dir2Id =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, "dir2"));
        tablet.SetNodeAttr(TSetNodeAttrArgs(dir2Id).SetQuotaId(2));

        CreateNode(tablet, TCreateNodeArgs::File(dir1Id, "file"));
        CreateNode(tablet, TCreateNodeArgs::File(dir2Id, "file2"));
        CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "outside"));

        auto assertRejected = [&] (
            ui64 parentId,
            const TString& name,
            ui64 newParentId,
            const TString& newName,
            ui32 flags = 0)
        {
            auto response = tablet.AssertRenameNodeFailed(
                parentId,
                name,
                newParentId,
                newName,
                flags);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_XDEV,
                response->GetStatus(),
                response->GetErrorReason());
        };

        // quota 1 -> quota 2
        assertRejected(dir1Id, "file", dir2Id, "file");
        // quota 1 -> no quota
        assertRejected(dir1Id, "file", RootNodeId, "file");
        // no quota -> quota 1
        assertRejected(RootNodeId, "outside", dir1Id, "outside");
        // exchange is a move in both directions
        assertRejected(
            dir1Id,
            "file",
            dir2Id,
            "file2",
            NProto::TRenameNodeRequest::F_EXCHANGE);

        // nothing has moved
        UNIT_ASSERT_VALUES_EQUAL(
            1u,
            tablet.GetNodeAttr(dir1Id, "file")->Record.GetNode().GetQuotaId());
        UNIT_ASSERT_VALUES_EQUAL(
            2u,
            tablet.GetNodeAttr(dir2Id, "file2")->Record.GetNode().GetQuotaId());
        UNIT_ASSERT_VALUES_EQUAL(
            0u,
            tablet.GetNodeAttr(RootNodeId, "outside")
                ->Record.GetNode()
                .GetQuotaId());

        // the attach point belongs to quota 1 while its parent doesn't - it
        // can still be renamed within the unquota'd space
        tablet.RenameNode(RootNodeId, "dir1", RootNodeId, "dir1_renamed");
    }

    Y_UNIT_TEST(ShouldRejectMarkingWithDifferentExistingQuotaId)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");
        tablet.CreateQuota("quota1", 1_GB, 10);
        tablet.CreateQuota("quota2", 2_GB, 20);

        auto dirId =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, "dir"));

        tablet.SetNodeAttr(TSetNodeAttrArgs(dirId).SetQuotaId(1));
        tablet.AssertSetNodeAttrFailed(TSetNodeAttrArgs(dirId).SetQuotaId(2));
    }

    Y_UNIT_TEST(ShouldTreatDeletedQuotaAsNoQuotaOnRenameAndHardLink)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        // a directory attached to a new quota of the same name
        auto createQuotaDir = [&] (const TString& name) {
            const ui32 quotaId = tablet.CreateQuota(name, 1_GB, 100)
                                     ->Record.GetQuota()
                                     .GetQuotaId();
            auto dirId = CreateNode(
                tablet,
                TCreateNodeArgs::Directory(RootNodeId, name));
            tablet.SetNodeAttr(TSetNodeAttrArgs(dirId).SetQuotaId(quotaId));
            return dirId;
        };

        auto dir1Id = createQuotaDir("quota1");
        auto dir2Id = createQuotaDir("quota2");
        auto dir3Id = createQuotaDir("quota3");

        auto fileId = CreateNode(tablet, TCreateNodeArgs::File(dir1Id, "file"));
        CreateNode(tablet, TCreateNodeArgs::File(dir1Id, "file1"));
        CreateNode(tablet, TCreateNodeArgs::File(dir1Id, "file2"));
        CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "outside"));

        tablet.DeleteQuota("quota1");
        tablet.DeleteQuota("quota3");

        // deleted quota <-> no quota
        tablet.RenameNode(dir1Id, "file1", RootNodeId, "file1");
        tablet.RenameNode(RootNodeId, "outside", dir1Id, "outside");
        CreateNode(tablet, TCreateNodeArgs::Link(RootNodeId, "link", fileId));

        // deleted quota -> another deleted quota
        tablet.RenameNode(dir1Id, "file2", dir3Id, "file2");

        // deleted quota -> live quota
        UNIT_ASSERT_VALUES_EQUAL(
            E_FS_XDEV,
            tablet.AssertRenameNodeFailed(dir1Id, "file", dir2Id, "file")
                ->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(
            E_FS_XDEV,
            tablet
                .AssertCreateNodeFailed(
                    TCreateNodeArgs::Link(dir2Id, "link", fileId))
                ->GetStatus());
    }

    Y_UNIT_TEST(ShouldAttachEmptyDirectoryOfDeletedQuotaToAnotherQuota)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        tablet.CreateQuota("quota1", 1_GB, 100);

        auto emptyDirId =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, "empty"));
        tablet.SetNodeAttr(TSetNodeAttrArgs(emptyDirId).SetQuotaId(1));

        auto dirId =
            CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, "dir"));
        tablet.SetNodeAttr(TSetNodeAttrArgs(dirId).SetQuotaId(1));
        CreateNode(tablet, TCreateNodeArgs::File(dirId, "file"));

        tablet.DeleteQuota("quota1");
        tablet.CreateQuota("quota2", 1_GB, 100);

        tablet.SetNodeAttr(TSetNodeAttrArgs(emptyDirId).SetQuotaId(2));
        CreateNode(tablet, TCreateNodeArgs::File(emptyDirId, "file"));

        // the directory and the new file are charged to the new quota
        auto usages = tablet.ListQuotas()->Record.GetUsages();
        UNIT_ASSERT_VALUES_EQUAL(1, usages.size());
        UNIT_ASSERT_VALUES_EQUAL(2u, usages[0].GetQuotaId());
        UNIT_ASSERT_VALUES_EQUAL(2u, usages[0].GetUsedNodes());

        UNIT_ASSERT_VALUES_EQUAL(
            E_FS_NOTEMPTY,
            tablet
                .AssertSetNodeAttrFailed(TSetNodeAttrArgs(dirId).SetQuotaId(2))
                ->GetStatus());
    }

    Y_UNIT_TEST(ShouldReportQuotasHashInStorageStats)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        auto getHash = [&]()
        {
            return tablet.GetStorageStats()->Record.GetStats().GetQuotasHash();
        };

        UNIT_ASSERT_VALUES_EQUAL(0u, getHash());

        tablet.CreateQuota("quota", 1_GB, 100);
        const ui64 hash = getHash();
        UNIT_ASSERT_VALUES_UNEQUAL(0u, hash);

        tablet.UpdateQuota("quota", 2_GB, 100);
        UNIT_ASSERT_VALUES_UNEQUAL(hash, getHash());

        tablet.DeleteQuota("quota");
        UNIT_ASSERT_VALUES_EQUAL(0u, getHash());
    }
}

}   // namespace NCloud::NFileStore::NStorage
