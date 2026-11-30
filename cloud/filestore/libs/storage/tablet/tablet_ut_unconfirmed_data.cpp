#include "model/profile_log_events.h"
#include "tablet_schema.h"
#include "tablet_tx.h"

#include <cloud/filestore/libs/service/error.h>
#include <cloud/filestore/libs/service/request.h>
#include <cloud/filestore/libs/storage/core/tablet_tx_rescheduler.h>
#include <cloud/filestore/libs/storage/testlib/tablet_client.h>
#include <cloud/filestore/libs/storage/testlib/test_env.h>

#include <contrib/ydb/core/base/blobstorage.h>
#include <contrib/ydb/core/base/logoblob.h>
#include <contrib/ydb/core/mind/local.h>
#include <contrib/ydb/core/tablet_flat/shared_cache_events.h>
#include <contrib/ydb/core/testlib/basics/storage.h>
#include <contrib/ydb/core/testlib/tx_helpers.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/random/fast.h>
#include <util/random/random.h>

#include <algorithm>
#include <initializer_list>

namespace NCloud::NFileStore::NStorage {

using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

class TTestProfileLog: public IProfileLog
{
public:
    TMap<ui32, TVector<TRecord>> Requests;

    void Start() override
    {}

    void Stop() override
    {}

    void Write(TRecord record) override
    {
        UNIT_ASSERT(record.Request.HasRequestType());
        Requests[record.Request.GetRequestType()].push_back(std::move(record));
    }

    void RegisterCounters(NMonitoring::TDynamicCounters& root) override
    {
        Y_UNUSED(root);
    }
};

////////////////////////////////////////////////////////////////////////////////

ui64 GenerateBlobIdsAndPutBlob(
    TTestEnv& env,
    const TEvIndexTablet::TEvGenerateBlobIdsResponse& gbi,
    TStringBuf data)
{
    UNIT_ASSERT_VALUES_EQUAL(1, gbi.Record.BlobsSize());

    const auto blobId =
        LogoBlobIDFromLogoBlobID(gbi.Record.GetBlobs(0).GetBlobId());
    const ui64 commitId = gbi.Record.GetCommitId();
    const ui32 bsGroupId = gbi.Record.GetBlobs(0).GetBSGroupId();

    const TString buffer(data);
    auto evPut = std::make_unique<TEvBlobStorage::TEvPut>(
        blobId,
        buffer,
        TInstant::Max(),
        NKikimrBlobStorage::UserData);

    const auto proxy = MakeBlobStorageProxyID(bsGroupId);
    auto evPutSender = env.GetRuntime().AllocateEdgeActor(proxy.NodeId());
    env.GetRuntime().Send(CreateEventForBSProxy(
        evPutSender,
        proxy,
        evPut.release(),
        blobId.Cookie()));
    env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));

    return commitId;
}

ui64 GenerateBlobIdsAndPutBlob(
    TTestEnv& env,
    TIndexTabletClient& tablet,
    ui64 nodeId,
    ui64 handle,
    ui64 offset,
    ui32 blockSize,
    char fillChar)
{
    auto gbi = tablet.GenerateBlobIds(nodeId, handle, offset, blockSize);
    const TString data(blockSize, fillChar);
    return GenerateBlobIdsAndPutBlob(env, *gbi, data);
}

ui64 GenerateBlobIdsPutBlobAndConfirm(
    TTestEnv& env,
    TIndexTabletClient& tablet,
    const TEvIndexTablet::TEvGenerateBlobIdsResponse& gbi,
    TStringBuf data)
{
    const ui64 commitId = GenerateBlobIdsAndPutBlob(env, gbi, data);
    tablet.SendConfirmAddDataRequest(commitId);
    tablet.AssertConfirmAddDataResponse(S_OK);
    return commitId;
}

void WaitForTabletCommit(TTestEnv& env)
{
    NActors::TDispatchOptions options;
    options.FinalEvents.emplace_back(TEvTablet::EvCommitResult);
    env.GetRuntime().DispatchEvents(options, TDuration::MilliSeconds(1000));
}

ui64 GenerateBlobIdsPutBlobAndConfirm(
    TTestEnv& env,
    TIndexTabletClient& tablet,
    ui64 nodeId,
    ui64 handle,
    ui64 offset,
    ui32 blockSize,
    char fillChar)
{
    const auto statsBefore = GetStorageStats(tablet);
    const ui32 expectedUnconfirmedDataCount =
        statsBefore.GetUnconfirmedDataCount() + 1;

    auto gbi = tablet.GenerateBlobIds(nodeId, handle, offset, blockSize);
    const TString data(blockSize, fillChar);
    const ui64 commitId = GenerateBlobIdsAndPutBlob(env, *gbi, data);
    WaitForTabletCommit(env);
    const auto statsAfterGenerate = GetStorageStats(tablet);
    UNIT_ASSERT_VALUES_EQUAL(
        expectedUnconfirmedDataCount,
        statsAfterGenerate.GetUnconfirmedDataCount());
    tablet.SendConfirmAddDataRequest(commitId);
    tablet.AssertConfirmAddDataResponse(S_OK);
    return commitId;
}

void AssertStorageStats(
    TIndexTabletClient& tablet,
    ui32 expectedUnconfirmedDataCount,
    ui32 expectedConfirmedDataCount = 0)
{
    const auto stats = GetStorageStats(tablet);
    UNIT_ASSERT_VALUES_EQUAL(
        expectedUnconfirmedDataCount,
        stats.GetUnconfirmedDataCount());
    UNIT_ASSERT_VALUES_EQUAL(
        expectedConfirmedDataCount,
        stats.GetConfirmedDataCount());
}

struct TExpectedDataPart
{
    ui64 Length;
    char Fill;
};

TString BuildExpectedData(std::initializer_list<TExpectedDataPart> parts)
{
    TString data;
    for (const auto& part: parts) {
        data += TString(part.Length, part.Fill);
    }
    return data;
}

ui64 RebootTabletAndCreateHandle(TIndexTabletClient& tablet, ui64 nodeId)
{
    tablet.RebootTablet();
    tablet.InitSession("client", "session");
    return CreateHandle(tablet, nodeId);
}

// Moves the Nodes table from the executor memtable into an SST and shrinks
// the private cache so that subsequent node reads page-fault (the shared
// cache is expected to be disabled via TSharedCacheConfig). The generations
// must stay in sync with CreateIndexTablePolicy: the executor forbids
// decreasing the level count.
void CompactNodesTable(
    TTestEnv& env,
    TIndexTabletClient& tablet,
    ui64 tabletId,
    ui64 nodeId)
{
    auto& runtime = env.GetRuntime();

    NTabletFlatScheme::TSchemeChanges scheme;
    TString err;
    const TString policyChange = Sprintf(R"___(
        Delta {
            DeltaType: SetCompactionPolicy
            TableId: %u
            CompactionPolicy {
                InMemSizeToSnapshot: 1
                InMemStepsToSnapshot: 1
                InMemForceStepsToSnapshot: 1
                InMemForceSizeToSnapshot: 1
                Generation {
                    GenerationId: 0
                    SizeToCompact: 67108864
                    CountToCompact: 8
                    ForceCountToCompact: 24
                    ForceSizeToCompact: 134217728
                    ResourceBrokerTask: "compaction_gen1"
                    KeepInCache: false
                }
                Generation {
                    GenerationId: 1
                    SizeToCompact: 335544320
                    CountToCompact: 5
                    ForceCountToCompact: 15
                    ForceSizeToCompact: 671088640
                    ResourceBrokerTask: "compaction_gen2"
                    KeepInCache: false
                }
                Generation {
                    GenerationId: 2
                    SizeToCompact: 1677721600
                    CountToCompact: 5
                    ForceCountToCompact: 10
                    ForceSizeToCompact: 3355443200
                    ResourceBrokerTask: "compaction_gen3"
                    KeepInCache: false
                }
            }
        }
    )___", TIndexTabletSchema::Nodes::TableId);
    const auto status = NKikimr::LocalSchemeTx(
        runtime,
        tabletId,
        policyChange,
        false,
        scheme,
        err);
    UNIT_ASSERT_VALUES_EQUAL_C(NKikimrProto::OK, status, err);

    env.UpdatePrivateCacheSize(tabletId, 1);

    // Touch the Nodes table to trigger the memtable snapshot
    tablet.SetNodeAttr(TSetNodeAttrArgs(nodeId).SetUid(1));
    runtime.DispatchEvents({}, TDuration::MilliSeconds(100));
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TIndexTabletTest_UnconfirmedData)
{
    using namespace NActors;
    using namespace NCloud::NStorage;

    Y_UNIT_TEST(ShouldPreserveConfirmedDataRefCommitIdAcrossAddBlobClear)
    {
        constexpr ui64 confirmedCommitId = 42;

        TTxIndexTablet::TAddBlob args(
            {},   // requestInfo
            EAddBlobMode::Write,
            {},   // srcBlobs
            {},   // srcBlocks
            {},   // mixedBlobs
            {},   // mergedBlobs
            {},   // writeRanges
            {},   // unalignedDataParts
            confirmedCommitId);

        args.CommitId = 100;
        args.Clear();

        UNIT_ASSERT_VALUES_EQUAL(InvalidCommitId, args.CommitId);
        UNIT_ASSERT_VALUES_EQUAL(
            confirmedCommitId,
            args.ConfirmedDataRefCommitId);
    }

    Y_UNIT_TEST(ShouldWriteUnconfirmedDataInParallel)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);
        const TString expectedFirst = BuildExpectedData({{4_KB, 'a'}});
        const TString expected = BuildExpectedData({{4_KB, 'a'}, {4_KB, 'b'}});

        AssertStorageStats(tablet, 0, 0);
        GenerateBlobIdsPutBlobAndConfirm(env, tablet, id, handle, 0, 4_KB, 'a');
        AssertStorageStats(tablet, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(
            expectedFirst,
            ReadData(tablet, handle, expectedFirst.size(), 0));
        GenerateBlobIdsPutBlobAndConfirm(
            env,
            tablet,
            id,
            handle,
            4_KB,
            4_KB,
            'b');
        AssertStorageStats(tablet, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(
            expected,
            ReadData(tablet, handle, expected.size(), 0));
        handle = RebootTabletAndCreateHandle(tablet, id);
        AssertStorageStats(tablet, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(
            expected,
            ReadData(tablet, handle, expected.size(), 0));
    }

    Y_UNIT_TEST(ShouldNotEnableUnconfirmedFlowUnlessRequested)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        auto gbi = tablet.GenerateBlobIds(
            id,
            handle,
            0,
            block,
            false /* unconfirmedFlowRequested */);

        UNIT_ASSERT(!gbi->Record.GetUnconfirmedFlowEnabled());
        AssertStorageStats(tablet, 0, 0);
    }

    Y_UNIT_TEST(ShouldNotEnableUnconfirmedFlowWhenTabletIsOverloaded)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);
        storageConfig.SetCpuLackOverloadThreshold(50);

        TTestEnv env({}, std::move(storageConfig));
        auto systemCounters = env.GetSystemCounters();

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        systemCounters->CpuLack.store(60);
        auto gbi = tablet.GenerateBlobIds(id, handle, 0, block);
        UNIT_ASSERT(!gbi->Record.GetUnconfirmedFlowEnabled());
        AssertStorageStats(tablet, 0, 0);

        systemCounters->CpuLack.store(30);
        gbi = tablet.GenerateBlobIds(id, handle, 0, block);
        UNIT_ASSERT(gbi->Record.GetUnconfirmedFlowEnabled());
        GenerateBlobIdsPutBlobAndConfirm(
            env,
            tablet,
            *gbi,
            TString(block, 'a'));

        UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(
            ReadData(tablet, handle, block, 0),
            block,
            'a');
    }

    Y_UNIT_TEST(ShouldEnableUnconfirmedFlowOnOverloadIfTabletOverloadAllowed)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);
        storageConfig.SetCpuLackOverloadThreshold(50);
        storageConfig.SetAllowTabletOverload(true);

        TTestEnv env({}, std::move(storageConfig));
        env.GetSystemCounters()->CpuLack.store(60);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        auto gbi = tablet.GenerateBlobIds(id, handle, 0, block);
        UNIT_ASSERT(gbi->Record.GetUnconfirmedFlowEnabled());
        GenerateBlobIdsPutBlobAndConfirm(
            env,
            tablet,
            *gbi,
            TString(block, 'a'));

        UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(
            ReadData(tablet, handle, block, 0),
            block,
            'a');
    }

    Y_UNIT_TEST(ShouldConfirmUnalignedHeadAndTailData)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        const auto profileLog = std::make_shared<TTestProfileLog>();

        TTestEnv env({}, std::move(storageConfig), {}, profileLog);
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        auto& runtime = env.GetRuntime();

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        constexpr ui64 writeOffset = 100;
        constexpr ui64 alignedOffset = block;
        constexpr ui64 alignedLength = block;
        constexpr ui64 tailOffset = alignedOffset + alignedLength;
        constexpr ui64 headLength = alignedOffset - writeOffset;
        constexpr ui64 tailLength = 300;
        constexpr ui64 writeLength = headLength + alignedLength + tailLength;

        TString headData(headLength, 'h');
        TString alignedData(alignedLength, 'a');
        TString tailData(tailLength, 't');

        auto request = tablet.CreateGenerateBlobIdsRequest(
            id,
            handle,
            alignedOffset,
            alignedLength);
        auto* head = request->Record.AddUnalignedDataRanges();
        head->SetOffset(writeOffset);
        head->SetContent(headData);

        auto* tail = request->Record.AddUnalignedDataRanges();
        tail->SetOffset(tailOffset);
        tail->SetContent(tailData);

        tablet.SendRequest(std::move(request));
        auto gbi = tablet.RecvGenerateBlobIdsResponse();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, gbi->GetStatus());
        UNIT_ASSERT(gbi->Record.GetUnconfirmedFlowEnabled());
        UNIT_ASSERT_VALUES_EQUAL(1, gbi->Record.BlobsSize());

        GenerateBlobIdsPutBlobAndConfirm(env, tablet, *gbi, alignedData);

        const auto& addData = profileLog->Requests[static_cast<ui32>(
            EFileStoreSystemRequest::AddDataUnconfirmed)];
        UNIT_ASSERT_VALUES_EQUAL(1, addData.size());
        const auto& loggedRange = addData[0].Request.GetRanges(0);
        UNIT_ASSERT_VALUES_EQUAL(id, loggedRange.GetNodeId());
        UNIT_ASSERT_VALUES_EQUAL(handle, loggedRange.GetHandle());
        UNIT_ASSERT_VALUES_EQUAL(writeOffset, loggedRange.GetOffset());
        UNIT_ASSERT_VALUES_EQUAL(writeLength, loggedRange.GetBytes());

        TString expected = headData + alignedData + tailData;

        UNIT_ASSERT_VALUES_EQUAL(
            expected,
            ReadData(tablet, handle, writeLength, writeOffset));

        auto firstBlock = tablet.ReadData(handle, 0, block);
        UNIT_ASSERT_VALUES_EQUAL(
            TString(writeOffset, '\0'),
            TString(firstBlock->Record.GetBuffer().substr(0, writeOffset)));
        UNIT_ASSERT_VALUES_EQUAL(
            headData,
            TString(TStringBuf(firstBlock->Record.GetBuffer())
                        .SubStr(writeOffset, headLength)));

        AssertStorageStats(tablet, 0, 0);
    }

    Y_UNIT_TEST(ShouldLimitUnconfirmedDataCount)
    {
        const ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(3);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);
        AssertStorageStats(tablet, 0, 0);

        auto writeViaThreeStage = [&](ui64 offset, char fillChar) -> ui64
        {
            auto commitId = GenerateBlobIdsAndPutBlob(
                env,
                tablet,
                id,
                handle,
                offset,
                block,
                fillChar);
            env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));
            return commitId;
        };

        auto commitId1 = writeViaThreeStage(0, 'a');
        AssertStorageStats(tablet, 1, 0);
        auto commitId2 = writeViaThreeStage(block, 'b');
        AssertStorageStats(tablet, 2, 0);
        auto commitId3 = writeViaThreeStage(2 * block, 'c');
        AssertStorageStats(tablet, 3, 0);

        auto gbiFourth = tablet.GenerateBlobIds(id, handle, 3 * block, block);
        UNIT_ASSERT(!gbiFourth->Record.GetUnconfirmedFlowEnabled());
        const ui64 commitId4 =
            GenerateBlobIdsAndPutBlob(env, *gbiFourth, TString(block, 'd'));
        TVector<TLogoBlobID> blobIds = {LogoBlobIDFromLogoBlobID(
            gbiFourth->Record.GetBlobs(0).GetBlobId())};
        tablet.AddData(id, handle, 3 * block, block, blobIds, commitId4);
        AssertStorageStats(tablet, 3, 0);
        UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(
            ReadData(tablet, handle, block, 3 * block),
            block,
            'd');

        tablet.ConfirmAddData(commitId1);
        tablet.ConfirmAddData(commitId2);
        tablet.ConfirmAddData(commitId3);
        AssertStorageStats(tablet, 0, 0);

        UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(
            ReadData(tablet, handle, block, 0),
            block,
            'a');
        UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(
            ReadData(tablet, handle, block, block),
            block,
            'b');
        UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(
            ReadData(tablet, handle, block, 2 * block),
            block,
            'c');
        UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(
            ReadData(tablet, handle, block, 3 * block),
            block,
            'd');
    }

    Y_UNIT_TEST(ShouldMakeFirstConfirmedWriteVisibleFirst)
    {
        const ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        // Two overlapping writes to the same range.
        const ui64 olderCommitId =
            GenerateBlobIdsAndPutBlob(env, tablet, id, handle, 0, block, 'a');
        const TString expected_a = BuildExpectedData({{block, 'a'}});
        const ui64 newerCommitId =
            GenerateBlobIdsAndPutBlob(env, tablet, id, handle, 0, block, 'b');
        const TString expected_b = BuildExpectedData({{block, 'b'}});
        UNIT_ASSERT_GT(newerCommitId, olderCommitId);

        AssertStorageStats(tablet, 2, 0);

        tablet.ConfirmAddData(newerCommitId);
        UNIT_ASSERT_VALUES_EQUAL(
            expected_b,
            ReadData(tablet, handle, expected_b.size(), 0));

        tablet.ConfirmAddData(olderCommitId);
        UNIT_ASSERT_VALUES_EQUAL(
            expected_a,
            ReadData(tablet, handle, expected_a.size(), 0));

        AssertStorageStats(tablet, 0, 0);
    }

    Y_UNIT_TEST(ShouldKeepPendingConfirmUntilAddDataUnconfirmedCompletes)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        auto& runtime = env.GetRuntime();
        TAutoPtr<IEventHandle> addDataUnconfirmedCommitResult;

        runtime.SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);
                if (event->GetTypeRewrite() == TEvTablet::EvCommitResult &&
                    !addDataUnconfirmedCommitResult)
                {
                    addDataUnconfirmedCommitResult = event.Release();
                    return true;
                }
                return false;
            });

        auto gbi = tablet.GenerateBlobIds(id, handle, 0, block);
        const ui64 commitId = gbi->Record.GetCommitId();

        tablet.SendConfirmAddDataRequest(commitId);

        runtime.DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&]()
                { return !!addDataUnconfirmedCommitResult; }},
            TDuration::Seconds(1));

        // ConfirmAddData stays pending while AddDataUnconfirmed commit is held.
        tablet.AssertConfirmAddDataNoResponse();
        AssertStorageStats(tablet, 1, 0);

        // Pending confirmation is not cleaned up by timeout.
        tablet.AssertConfirmAddDataNoResponse();

        runtime.SetEventFilter(TTestActorRuntimeBase::DefaultFilterFunc);
        runtime.Send(addDataUnconfirmedCommitResult.Release(), nodeIdx);
        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));

        // AddDataUnconfirmed eventually completed, so deferred confirm
        // succeeds.
        tablet.AssertConfirmAddDataResponse(S_OK);

        AssertStorageStats(tablet, 0, 0);
    }

    Y_UNIT_TEST(ShouldDeferDuplicatePendingConfirmAddData)
    {
        // Writing-data scenario: duplicate ConfirmAddData requests wait for
        // the same commit and are completed together after data is indexed.
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        auto& runtime = env.GetRuntime();
        TVector<TAutoPtr<IEventHandle>> heldCommitResults;

        runtime.SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);
                if (event->GetTypeRewrite() == TEvTablet::EvCommitResult) {
                    heldCommitResults.push_back(event.Release());
                    return true;
                }
                return false;
            });

        auto gbi = tablet.GenerateBlobIds(id, handle, 0, block);
        const ui64 commitId = gbi->Record.GetCommitId();

        runtime.DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&]()
                { return !heldCommitResults.empty(); }},
            TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL_C(
            1,
            heldCommitResults.size(),
            "Expected AddDataUnconfirmed commit result to be held");

        tablet.SendConfirmAddDataRequest(commitId);
        tablet.AssertConfirmAddDataNoResponse();

        tablet.SendConfirmAddDataRequest(commitId);
        tablet.AssertConfirmAddDataNoResponse();

        runtime.SetEventFilter(TTestActorRuntimeBase::DefaultFilterFunc);
        for (auto it = heldCommitResults.rbegin();
             it != heldCommitResults.rend();
             ++it)
        {
            runtime.PushFront(*it);
        }
        heldCommitResults.clear();
        runtime.DispatchEvents({}, TDuration::Seconds(1));

        tablet.AssertConfirmAddDataResponse(S_OK);
        tablet.AssertConfirmAddDataResponse(S_OK);

        AssertStorageStats(tablet, 0, 0);
    }

    Y_UNIT_TEST(ShouldDeferDuplicatePendingConfirmAddDataDuringDeletion)
    {
        // Deleting-data scenario: duplicate ConfirmAddData requests wait for
        // the same commit and are completed together after deletion finishes.
        constexpr ui32 block = 4_KB;
        const auto unconfirmedDataTimeout = TDuration::Seconds(50);

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);
        storageConfig.SetGenerateBlobIdsReleaseCollectBarrierTimeout(
            unconfirmedDataTimeout.MilliSeconds());

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        auto& runtime = env.GetRuntime();

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        runtime.CaptureScheduledEvents();

        TVector<TAutoPtr<IEventHandle>> heldCommitResults;
        runtime.SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);
                if (event->GetTypeRewrite() == TEvTablet::EvCommitResult) {
                    heldCommitResults.push_back(event.Release());
                    return true;
                }
                return false;
            });

        auto gbi = tablet.GenerateBlobIds(id, handle, 0, block);
        const ui64 commitId = gbi->Record.GetCommitId();

        runtime.DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&]()
                { return !heldCommitResults.empty(); }},
            TDuration::MilliSeconds(100));

        UNIT_ASSERT_VALUES_EQUAL_C(
            1,
            heldCommitResults.size(),
            "Expected AddDataUnconfirmed commit result to be held");

        runtime.AdvanceCurrentTime(unconfirmedDataTimeout);
        runtime.DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&]()
                { return heldCommitResults.size() >= 2; }},
            TDuration::Seconds(1));

        UNIT_ASSERT_C(
            heldCommitResults.size() >= 2,
            "Expected DeleteUnconfirmedData commit result to be held");

        tablet.SendConfirmAddDataRequest(commitId);
        tablet.AssertConfirmAddDataNoResponse();

        tablet.SendConfirmAddDataRequest(commitId);
        tablet.AssertConfirmAddDataNoResponse();

        runtime.SetEventFilter(TTestActorRuntimeBase::DefaultFilterFunc);
        for (auto it = heldCommitResults.rbegin();
             it != heldCommitResults.rend();
             ++it)
        {
            runtime.PushFront(*it);
        }
        heldCommitResults.clear();
        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));

        tablet.AssertConfirmAddDataResponse(E_REJECTED);
        tablet.AssertConfirmAddDataResponse(E_REJECTED);

        AssertStorageStats(tablet, 0, 0);
    }

    Y_UNIT_TEST(ShouldDeleteUnconfirmedDataAfterTimeout)
    {
        constexpr ui32 block = 4_KB;
        const auto unconfirmedDataTimeout = TDuration::Seconds(50);

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);
        storageConfig.SetGenerateBlobIdsReleaseCollectBarrierTimeout(
            unconfirmedDataTimeout.MilliSeconds());

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        auto& runtime = env.GetRuntime();

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        auto gbi = tablet.GenerateBlobIds(id, handle, 0, block);
        const ui64 commitId = gbi->Record.GetCommitId();
        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));

        AssertStorageStats(tablet, 1, 0);

        runtime.AdvanceCurrentTime(unconfirmedDataTimeout);
        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));

        AssertStorageStats(tablet, 0, 0);

        tablet.SendConfirmAddDataRequest(commitId);
        tablet.AssertConfirmAddDataResponse(E_REJECTED);
    }

    Y_UNIT_TEST(ShouldDeleteUnconfirmedDataInProgressAfterTimeout)
    {
        constexpr ui32 block = 4_KB;
        const auto unconfirmedDataTimeout = TDuration::Seconds(50);

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);
        storageConfig.SetGenerateBlobIdsReleaseCollectBarrierTimeout(
            unconfirmedDataTimeout.MilliSeconds());

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        auto& runtime = env.GetRuntime();

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        runtime.CaptureScheduledEvents();

        TVector<TAutoPtr<IEventHandle>> heldCommitResults;
        runtime.SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);
                if (event->GetTypeRewrite() == TEvTablet::EvCommitResult) {
                    heldCommitResults.push_back(event.Release());
                    return true;
                }
                return false;
            });

        auto gbi = tablet.GenerateBlobIds(id, handle, 0, block);
        const ui64 commitId = gbi->Record.GetCommitId();

        runtime.DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&]()
                { return !heldCommitResults.empty(); }},
            TDuration::MilliSeconds(100));

        UNIT_ASSERT_VALUES_EQUAL_C(
            1,
            heldCommitResults.size(),
            "Expected AddDataUnconfirmed commit result to be held");

        runtime.AdvanceCurrentTime(unconfirmedDataTimeout);
        runtime.DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&]()
                { return heldCommitResults.size() >= 2; }},
            TDuration::Seconds(1));

        UNIT_ASSERT_C(
            heldCommitResults.size() >= 2,
            "Expected DeleteUnconfirmedData commit result to be held");

        tablet.SendConfirmAddDataRequest(commitId);
        tablet.AssertConfirmAddDataNoResponse();

        runtime.SetEventFilter(TTestActorRuntimeBase::DefaultFilterFunc);
        for (auto it = heldCommitResults.rbegin();
             it != heldCommitResults.rend();
             ++it)
        {
            runtime.PushFront(*it);
        }
        heldCommitResults.clear();
        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));

        tablet.AssertConfirmAddDataResponse(E_REJECTED);

        AssertStorageStats(tablet, 0, 0);
    }

    // AddDataUnconfirmed prepares after the commitId got into DeletionQueue
    // (rejected as already deleted) and completes after DeleteUnconfirmedData
    // has both released the collect barrier and erased the commitId from
    // DeletionQueue. CompleteTx must not release the barrier again.
    Y_UNIT_TEST(ShouldNotReleaseCollectBarrierTwiceWhenRejectedAsAlreadyDeleted)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        NKikimr::NSharedCache::TSharedCacheConfig sharedCacheConfig;
        sharedCacheConfig.SetMemoryLimit(0);

        TTestEnv env({}, std::move(storageConfig), &sharedCacheConfig);
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        auto& runtime = env.GetRuntime();

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        // Force the Nodes table into an SST and keep both caches cold so
        // that ReadNode in PrepareTx_AddDataUnconfirmed page-faults
        CompactNodesTable(env, tablet, tabletId, id);

        TVector<TAutoPtr<IEventHandle>> heldPageLoads;
        TVector<TAutoPtr<IEventHandle>> heldCommitResults;
        bool holdPageLoads = true;
        runtime.SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);
                switch (event->GetTypeRewrite()) {
                    case TEvTablet::EvCommitResult:
                        heldCommitResults.push_back(event.Release());
                        return true;
                    case NKikimr::NSharedCache::TEvResult::EventType:
                        if (holdPageLoads) {
                            heldPageLoads.push_back(event.Release());
                            return true;
                        }
                        break;
                }
                return false;
            });

        // AddDataUnconfirmed parks in PrepareTx waiting for the held page
        // load
        auto gbi = tablet.GenerateBlobIds(id, handle, 0, block);
        UNIT_ASSERT(gbi->Record.GetUnconfirmedFlowEnabled());

        runtime.DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&]()
                { return !heldPageLoads.empty(); }},
            TDuration::Seconds(1));
        UNIT_ASSERT_C(
            !heldPageLoads.empty(),
            "Expected AddDataUnconfirmed to page-fault on Nodes read");

        // The disconnect handler puts the commitId into DeletionQueue and
        // runs DeleteUnconfirmedData, which releases the collect barrier.
        // Its CompleteTx (DeletionQueue cleanup) is blocked on the held
        // commit result.
        tablet.DisconnectPipe();
        runtime.DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&]()
                { return !heldCommitResults.empty(); }},
            TDuration::Seconds(1));
        UNIT_ASSERT_C(
            !heldCommitResults.empty(),
            "Expected DeleteUnconfirmedData commit result to be held");

        // AddDataUnconfirmed now prepares and gets rejected: the commitId is
        // still in DeletionQueue
        holdPageLoads = false;
        for (auto it = heldPageLoads.rbegin(); it != heldPageLoads.rend();
             ++it)
        {
            runtime.PushFront(*it);
        }
        heldPageLoads.clear();
        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));

        // DeleteUnconfirmedData completes and erases the commitId from
        // DeletionQueue, then the rejected AddDataUnconfirmed completes
        runtime.SetEventFilter(TTestActorRuntimeBase::DefaultFilterFunc);
        for (auto it = heldCommitResults.rbegin();
             it != heldCommitResults.rend();
             ++it)
        {
            runtime.PushFront(*it);
        }
        heldCommitResults.clear();
        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));

        tablet.ReconnectPipe();
        AssertStorageStats(tablet, 0, 0);
    }

    Y_UNIT_TEST(ShouldIgnoreUnconfirmedDataTimeoutAfterConfirm)
    {
        constexpr ui32 block = 4_KB;
        const auto unconfirmedDataTimeout = TDuration::Seconds(50);

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);
        storageConfig.SetGenerateBlobIdsReleaseCollectBarrierTimeout(
            unconfirmedDataTimeout.MilliSeconds());

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        auto& runtime = env.GetRuntime();

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        const TString expected(block, 'a');
        auto gbi = tablet.GenerateBlobIds(id, handle, 0, block);
        GenerateBlobIdsPutBlobAndConfirm(env, tablet, *gbi, expected);
        AssertStorageStats(tablet, 0, 0);

        runtime.AdvanceCurrentTime(
            unconfirmedDataTimeout + TDuration::MilliSeconds(1));
        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));

        AssertStorageStats(tablet, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(expected, ReadData(tablet, handle, block, 0));
    }

    // We emulate situation, where under high load, we received confirmation
    // for previously triggered AddDataUnconfirmed from GenerateBlobsIdRequest
    // before ExecuteTx even started. Later during ExecuteTx we face some error
    // condition and should correctly report it back as ConfirmAddData response.
    Y_UNIT_TEST(ShouldReplyToPendingConfirmOnAddDataUnconfirmedValidationError)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        auto& runtime = env.GetRuntime();
        TAutoPtr<IEventHandle> blockedRwPut;

        runtime.SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);
                switch (event->GetTypeRewrite()) {
                    case TEvBlobStorage::EvPut: {
                        if (!blockedRwPut) {
                            blockedRwPut = event.Release();
                            return true;
                        }
                        break;
                    }
                }

                return false;
            });

        tablet.SendSetNodeAttrRequest(TSetNodeAttrArgs(RootNodeId).SetUid(1));
        runtime.DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&]() { return !!blockedRwPut; }},
            TDuration::Seconds(1));

        tablet.AssertSetNodeAttrNoResponse();

        tablet.SendRequest(tablet.CreateUpdateConfigRequest(
            TFileSystemConfig{.BlockCount = 1}));

        auto gbi = tablet.GenerateBlobIds(id, handle, 0, 2 * block);
        const ui64 commitId = gbi->Record.GetCommitId();

        tablet.SendConfirmAddDataRequest(commitId);

        tablet.AssertConfirmAddDataNoResponse();

        runtime.SetEventFilter(TTestActorRuntimeBase::DefaultFilterFunc);
        runtime.Send(blockedRwPut.Release(), nodeIdx);
        runtime.DispatchEvents({}, TDuration::Seconds(1));

        auto setNodeAttrResponse = tablet.RecvSetNodeAttrResponse();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, setNodeAttrResponse->GetStatus());

        auto updateConfigResponse =
            tablet
                .RecvResponse<NKikimr::TEvFileStore::TEvUpdateConfigResponse>();
        UNIT_ASSERT_C(
            updateConfigResponse->Record.GetStatus() == NKikimrFileStore::OK,
            updateConfigResponse->Record.ShortDebugString());

        tablet.AssertConfirmAddDataResponse(ErrorNoSpaceLeft().GetCode());

        AssertStorageStats(tablet, 0, 0);
    }

    // We emulate situation, where under high load, we received cancellation
    // for previously triggered AddDataUnconfirmed from GenerateBlobsIdRequest
    // before ExecuteTx even started. For such cancel request we reply
    // immediately. Later during ExecuteTx we face some error condition and
    // check if deletion in progress. This test checks that we clean
    // UnconfirmedData.
    Y_UNIT_TEST(
        ShouldReplyToPendingConfirmOnAddDataUnconfirmedValidationErrorAfterCancel)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        auto& runtime = env.GetRuntime();
        TAutoPtr<IEventHandle> blockedRwPut;

        runtime.SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);
                switch (event->GetTypeRewrite()) {
                    case TEvBlobStorage::EvPut: {
                        if (!blockedRwPut) {
                            blockedRwPut = event.Release();
                            return true;
                        }
                        break;
                    }
                }

                return false;
            });

        tablet.SendSetNodeAttrRequest(TSetNodeAttrArgs(RootNodeId).SetUid(1));
        runtime.DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&]() { return !!blockedRwPut; }},
            TDuration::Seconds(1));

        tablet.AssertSetNodeAttrNoResponse();

        tablet.SendRequest(tablet.CreateUpdateConfigRequest(
            TFileSystemConfig{.BlockCount = 1}));

        auto gbi = tablet.GenerateBlobIds(id, handle, 0, 2 * block);
        const ui64 commitId = gbi->Record.GetCommitId();

        tablet.SendCancelAddDataRequest(commitId);
        tablet.AssertCancelAddDataResponse(S_OK);

        runtime.SetEventFilter(TTestActorRuntimeBase::DefaultFilterFunc);
        runtime.Send(blockedRwPut.Release(), nodeIdx);
        runtime.DispatchEvents({}, TDuration::Seconds(1));

        auto setNodeAttrResponse = tablet.RecvSetNodeAttrResponse();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, setNodeAttrResponse->GetStatus());

        auto updateConfigResponse =
            tablet
                .RecvResponse<NKikimr::TEvFileStore::TEvUpdateConfigResponse>();
        UNIT_ASSERT_C(
            updateConfigResponse->Record.GetStatus() == NKikimrFileStore::OK,
            updateConfigResponse->Record.ShortDebugString());

        AssertStorageStats(tablet, 0, 0);
    }

    // We emulate situation, where we face some error condition during
    // AddUnconfirmedData and check if we successfully clear the barrier if no
    // deletion in progress for that UnconfirmedData.
    Y_UNIT_TEST(ShouldReleaseCollectBarrierOnAddDataUnconfirmedValidationError)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            TFileSystemConfig{.BlockCount = 1});
        tablet.InitSession("client", "session");

        UNIT_ASSERT_EQUAL(
            tablet.GetStorageStats()
                ->Record.GetStats()
                .GetLastCollectCommitId(),
            0);

        auto id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "overflow"));
        ui64 handle = CreateHandle(tablet, id);

        const ui64 commitId = tablet.GenerateBlobIds(id, handle, 0, 2 * block)
                                  ->Record.GetCommitId();
        WaitForTabletCommit(env);

        AssertStorageStats(tablet, 0, 0);

        auto moveBarrier = [&]
        {
            auto node =
                CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "gc"));
            ui64 handle = CreateHandle(tablet, node);
            tablet.WriteData(handle, 0, block, 'a');
            tablet.Flush();
            tablet.DestroyHandle(handle);
            tablet.UnlinkNode(RootNodeId, "gc", false);
            tablet.CollectGarbage();
        };

        moveBarrier();

        UNIT_ASSERT_GT(
            tablet.GetStorageStats()
                ->Record.GetStats()
                .GetLastCollectCommitId(),
            commitId);
    }

    Y_UNIT_TEST(ShouldRejectConfirmAddDataForUnknownCommit)
    {
        const auto profileLog = std::make_shared<TTestProfileLog>();

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({}, std::move(storageConfig), {}, profileLog);
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        constexpr ui64 unknownCommitId = 424242;
        tablet.SendConfirmAddDataRequest(unknownCommitId);
        auto confirmResponse = tablet.AssertConfirmAddDataResponse(E_REJECTED);
        UNIT_ASSERT_C(
            confirmResponse->GetErrorReason().find(
                "unconfirmed data not found") != TString::npos,
            confirmResponse->GetErrorReason());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            profileLog
                ->Requests[static_cast<ui32>(EFileStoreRequest::ConfirmAddData)]
                .size());
    }

    Y_UNIT_TEST(ShouldCancelAddDataWhileAddDataUnconfirmedInProgress)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        auto& runtime = env.GetRuntime();

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        TVector<TAutoPtr<IEventHandle>> heldCommitResults;
        runtime.SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);
                if (event->GetTypeRewrite() == TEvTablet::EvCommitResult) {
                    heldCommitResults.push_back(event.Release());
                    return true;
                }
                return false;
            });

        auto gbi = tablet.GenerateBlobIds(id, handle, 0, block);
        const ui64 commitId = gbi->Record.GetCommitId();

        tablet.SendCancelAddDataRequest(commitId);
        tablet.AssertCancelAddDataResponse(S_OK);

        // The first cancellation may enqueue delete while AddDataUnconfirmed
        // is still in progress; repeated cancellation should still be accepted.
        tablet.SendCancelAddDataRequest(commitId);
        tablet.AssertCancelAddDataResponse(S_OK);

        UNIT_ASSERT_C(
            !heldCommitResults.empty(),
            "Expected commit results to be held by the test");

        std::sort(
            heldCommitResults.begin(),
            heldCommitResults.end(),
            [](const auto& lhs, const auto& rhs)
            {
                return lhs->template Get<TEvTablet::TEvCommitResult>()->Step <
                       rhs->template Get<TEvTablet::TEvCommitResult>()->Step;
            });

        runtime.SetEventFilter(TTestActorRuntimeBase::DefaultFilterFunc);
        for (auto& commitResult: heldCommitResults) {
            runtime.Send(commitResult.Release(), nodeIdx);
        }
        heldCommitResults.clear();
        runtime.DispatchEvents({}, TDuration::Seconds(1));

        AssertStorageStats(tablet, 0, 0);

        tablet.SendCancelAddDataRequest(commitId);
        auto finalCancelResponse =
            tablet.AssertCancelAddDataResponse(E_REJECTED);
        UNIT_ASSERT_C(
            finalCancelResponse->GetErrorReason().find(
                "unconfirmed data not found") != TString::npos,
            finalCancelResponse->GetErrorReason());
    }

    Y_UNIT_TEST(ShouldRejectCancelAddDataForUnknownCommit)
    {
        const auto profileLog = std::make_shared<TTestProfileLog>();

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({}, std::move(storageConfig), {}, profileLog);
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        constexpr ui64 unknownCommitId = 424242;
        tablet.SendCancelAddDataRequest(unknownCommitId);
        auto response = tablet.AssertCancelAddDataResponse(E_REJECTED);
        UNIT_ASSERT_C(
            response->GetErrorReason().find("unconfirmed data not found") !=
                TString::npos,
            response->GetErrorReason());
        const auto& cancel =
            profileLog
                ->Requests[static_cast<ui32>(EFileStoreRequest::CancelAddData)];
        UNIT_ASSERT_VALUES_EQUAL(1, cancel.size());
        UNIT_ASSERT_VALUES_EQUAL(
            unknownCommitId,
            cancel[0].Request.GetCommitId());
    }

    Y_UNIT_TEST(ShouldReplyToRepeatedCancelAddDataWhileDeleteInProgress)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        auto& runtime = env.GetRuntime();

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        const ui64 commitId =
            GenerateBlobIdsAndPutBlob(env, tablet, id, handle, 0, block, 'a');

        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));

        AssertStorageStats(tablet, 1, 0);

        TAutoPtr<IEventHandle> deleteUnconfirmedCommitResult;
        runtime.SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);
                if (event->GetTypeRewrite() == TEvTablet::EvCommitResult &&
                    !deleteUnconfirmedCommitResult)
                {
                    deleteUnconfirmedCommitResult = event.Release();
                    return true;
                }
                return false;
            });

        tablet.SendCancelAddDataRequest(commitId);
        auto firstCancelResponse = tablet.RecvCancelAddDataResponse();
        UNIT_ASSERT(firstCancelResponse);
        UNIT_ASSERT_VALUES_EQUAL(S_OK, firstCancelResponse->GetStatus());

        runtime.DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&]()
                { return !!deleteUnconfirmedCommitResult; }},
            TDuration::Seconds(1));

        UNIT_ASSERT(deleteUnconfirmedCommitResult);

        tablet.SendCancelAddDataRequest(commitId);
        auto secondCancelResponse = tablet.RecvCancelAddDataResponse();
        UNIT_ASSERT(secondCancelResponse);
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, secondCancelResponse->GetStatus());

        runtime.SetEventFilter(TTestActorRuntimeBase::DefaultFilterFunc);
        runtime.Send(deleteUnconfirmedCommitResult.Release(), nodeIdx);
        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));

        AssertStorageStats(tablet, 0, 0);
    }

    Y_UNIT_TEST(ShouldConfirmData)
    {
        const ui32 block = 4_KB;
        const TString expectedFirst = BuildExpectedData({{block, 'a'}});
        const TString expected =
            BuildExpectedData({{block, 'a'}, {block, 'b'}});

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);
        AssertStorageStats(tablet, 0, 0);

        bool dropConfirmAddData = false;

        env.GetRuntime().SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev)
            {
                switch (ev->GetTypeRewrite()) {
                    case TEvIndexTablet::EvConfirmAddDataRequest: {
                        if (dropConfirmAddData) {
                            return true;
                        }
                        break;
                    }
                }
                return false;
            });

        auto commitId =
            GenerateBlobIdsAndPutBlob(env, tablet, id, handle, 0, block, 'a');

        AssertStorageStats(tablet, 1, 0);
        tablet.ConfirmAddData(commitId);
        AssertStorageStats(tablet, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(
            expectedFirst,
            ReadData(tablet, handle, expectedFirst.size(), 0));

        dropConfirmAddData = true;
        auto commitId2 = GenerateBlobIdsAndPutBlob(
            env,
            tablet,
            id,
            handle,
            block,
            block,
            'b');

        AssertStorageStats(tablet, 1, 0);
        tablet.SendConfirmAddDataRequest(commitId2);
        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));
        AssertStorageStats(tablet, 1, 0);

        dropConfirmAddData = false;
        env.GetRuntime().SetEventFilter(
            [](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>&)
            { return false; });

        handle = RebootTabletAndCreateHandle(tablet, id);
        AssertStorageStats(tablet, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(
            expected,
            ReadData(tablet, handle, expected.size(), 0));
    }

    Y_UNIT_TEST(ShouldConfirmOverlappingUnconfirmedWritesInOrderAfterRestart)
    {
        const ui32 block = 4_KB;
        const ui32 cycleCount = 15;

        for (ui32 cycle = 0; cycle < cycleCount; ++cycle) {
            NProto::TStorageConfig storageConfig;
            storageConfig.SetWriteBlobThreshold(1);
            storageConfig.SetAddingUnconfirmedDataEnabled(true);
            storageConfig.SetUnconfirmedDataCountHardLimit(10);

            TTestEnv env({.FakePageFaultsProbability = 0.05}, std::move(storageConfig));
            ui32 nodeIdx = env.AddDynamicNode();
            ui64 tabletId = env.BootIndexTablet(nodeIdx);

            TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
            tablet.InitSession("client", "session");

            auto id =
                CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
            ui64 handle = CreateHandle(tablet, id);
            AssertStorageStats(tablet, 0, 0);

            // Three overlapping writes to block 0 (oldest -> newest)
            ui64 prevCommitId = 0;
            for (char fill: {'a', 'b', 'c'}) {
                const ui64 commitId = GenerateBlobIdsAndPutBlob(
                    env,
                    tablet,
                    id,
                    handle,
                    0,
                    block,
                    fill);
                WaitForTabletCommit(env);
                UNIT_ASSERT_GT(commitId, prevCommitId);
                prevCommitId = commitId;
            }
            AssertStorageStats(tablet, 3, 0);

            handle = RebootTabletAndCreateHandle(tablet, id);
            AssertStorageStats(tablet, 0, 0);

            UNIT_ASSERT_VALUES_EQUAL_C(
                BuildExpectedData({{block, 'c'}}),
                ReadData(tablet, handle, block, 0),
                "cycle=" << cycle);
        }
    }

    Y_UNIT_TEST(ShouldLogRecoveryAddBlobsToProfileLog)
    {
        const ui32 block = 4_KB;
        const auto profileLog = std::make_shared<TTestProfileLog>();

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({}, std::move(storageConfig), {}, profileLog);
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        const ui64 commitId =
            GenerateBlobIdsAndPutBlob(env, tablet, id, handle, 0, block, 'a');
        WaitForTabletCommit(env);
        AssertStorageStats(tablet, 1, 0);

        const auto recoverType =
            static_cast<ui32>(EFileStoreSystemRequest::RecoverUnconfirmedData);
        UNIT_ASSERT(profileLog->Requests[recoverType].empty());

        RebootTabletAndCreateHandle(tablet, id);

        const auto& recovered = profileLog->Requests[recoverType];
        UNIT_ASSERT_VALUES_EQUAL(1, recovered.size());

        const auto& request = recovered[0].Request;
        UNIT_ASSERT_VALUES_EQUAL(commitId, request.GetCommitId());
        UNIT_ASSERT_VALUES_EQUAL(1, request.RangesSize());

        const auto& range = request.GetRanges(0);
        UNIT_ASSERT_VALUES_EQUAL(id, range.GetNodeId());
        UNIT_ASSERT_VALUES_EQUAL(0, range.GetOffset());
        UNIT_ASSERT_VALUES_EQUAL(block, range.GetBytes());
    }

    Y_UNIT_TEST(ShouldLogAddDataUnconfirmedAndConfirmAddDataDetails)
    {
        const ui32 block = 4_KB;
        const auto profileLog = std::make_shared<TTestProfileLog>();

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({}, std::move(storageConfig), {}, profileLog);
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        const ui64 commitId =
            GenerateBlobIdsAndPutBlob(env, tablet, id, handle, 0, block, 'a');
        WaitForTabletCommit(env);

        tablet.SendConfirmAddDataRequest(commitId);
        tablet.AssertConfirmAddDataResponse(S_OK);

        const auto& addData = profileLog->Requests[static_cast<ui32>(
            EFileStoreSystemRequest::AddDataUnconfirmed)];
        UNIT_ASSERT_VALUES_EQUAL(1, addData.size());
        const auto& addReq = addData[0].Request;
        UNIT_ASSERT_VALUES_EQUAL(commitId, addReq.GetCommitId());
        UNIT_ASSERT_VALUES_EQUAL(1, addReq.RangesSize());
        UNIT_ASSERT_VALUES_EQUAL(id, addReq.GetRanges(0).GetNodeId());
        UNIT_ASSERT_VALUES_EQUAL(handle, addReq.GetRanges(0).GetHandle());
        UNIT_ASSERT_VALUES_EQUAL(0, addReq.GetRanges(0).GetOffset());
        UNIT_ASSERT_VALUES_EQUAL(block, addReq.GetRanges(0).GetBytes());

        const auto& confirm = profileLog->Requests[static_cast<ui32>(
            EFileStoreRequest::ConfirmAddData)];
        UNIT_ASSERT_VALUES_EQUAL(1, confirm.size());
        UNIT_ASSERT_VALUES_EQUAL(commitId, confirm[0].Request.GetCommitId());
        UNIT_ASSERT_VALUES_EQUAL(0, confirm[0].Request.RangesSize());
    }

    Y_UNIT_TEST(ShouldHandleCommitIdOverflowInAddDataUnconfirmed)
    {
        const ui32 block = 4_KB;
        const ui32 maxTabletStep = 40;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);
        storageConfig.SetMaxTabletStep(maxTabletStep);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();

        TTabletRebootTracker rebootTracker;
        auto rebootFilter = rebootTracker.GetEventFilter();
        bool confirmBlobsCompletedObserved = false;
        env.GetRuntime().SetEventFilter(
            [&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event)
            {
                rebootFilter(runtime, event);

                if (event->GetTypeRewrite() ==
                    TEvIndexTabletPrivate::EvConfirmBlobsCompleted)
                {
                    confirmBlobsCompletedObserved = true;
                }

                return false;
            });

        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        // Force the next GenerateBlobIds to consume the last valid step.
        ui32 currentStep = 0;
        do {
            auto response = tablet.GenerateCommitId();
            const auto [generation, step] = ParseCommitId(response->CommitId);
            Y_UNUSED(generation);
            currentStep = step;
        } while (currentStep + 1 < maxTabletStep);
        UNIT_ASSERT_VALUES_EQUAL(maxTabletStep - 1, currentStep);

        // GenerateBlobIds uses the last available commit step.
        const ui64 commitId =
            GenerateBlobIdsAndPutBlob(env, tablet, id, handle, 0, block, 'a');
        {
            const auto [generation, step] = ParseCommitId(commitId);
            Y_UNUSED(generation);
            UNIT_ASSERT_VALUES_EQUAL(maxTabletStep, step);
        }

        // ConfirmAddData triggers AddBlobWriteUnconfirmed, which now overflows
        // its own GenerateCommitId and reboots the tablet.
        tablet.ConfirmAddData(commitId);
        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));

        UNIT_ASSERT_C(
            rebootTracker.IsPipeDestroyed(),
            "Expected tablet reboot on AddBlobWriteUnconfirmed commit "
            "overflow");

        tablet.ReconnectPipe();
        tablet.WaitReady();
        tablet.RecoverSession();
        handle = CreateHandle(tablet, id);
        rebootTracker.ClearPipeDestroyed();

        // Startup recovery should run blob confirmation on reboot.
        env.GetRuntime().DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&]()
                { return confirmBlobsCompletedObserved; }},
            TDuration::Seconds(5));

        UNIT_ASSERT_C(
            confirmBlobsCompletedObserved,
            "Expected ConfirmBlobsCompleted during startup recovery");

        AssertStorageStats(tablet, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(
            TString(block, 'a'),
            ReadData(tablet, handle, block, 0));
    }

    Y_UNIT_TEST(ShouldLoadUnconfirmedDataAfterRestart)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);
        const TString expected = BuildExpectedData({{4_KB, 'a'}});

        AssertStorageStats(tablet, 0, 0);
        GenerateBlobIdsAndPutBlob(env, tablet, id, handle, 0, 4_KB, 'a');
        WaitForTabletCommit(env);
        AssertStorageStats(tablet, 1, 0);
        handle = RebootTabletAndCreateHandle(tablet, id);
        AssertStorageStats(tablet, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(
            expected,
            ReadData(tablet, handle, expected.size(), 0));
    }

    Y_UNIT_TEST(ShouldRestartTabletOnConfirmBlobsError)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        auto& runtime = env.GetRuntime();

        TTabletRebootTracker rebootTracker;
        auto rebootFilter = rebootTracker.GetEventFilter();

        bool injectConfirmBlobsError = false;
        bool recoveryConfirmStarted = false;
        ui32 injectedGetErrors = 0;
        ui32 confirmBlobsCompleted = 0;
        ui32 failedConfirmBlobsCompleted = 0;

        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& ev)
            {
                rebootFilter(runtime, ev);

                switch (ev->GetTypeRewrite()) {
                    case TEvIndexTabletPrivate::
                        EvLoadCompactionMapChunkResponse: {
                        if (!injectConfirmBlobsError) {
                            return false;
                        }

                        const auto* msg =
                            ev->Get<TEvIndexTabletPrivate::
                                        TEvLoadCompactionMapChunkResponse>();
                        if (msg->LastRangeId == 0) {
                            recoveryConfirmStarted = true;
                        }
                        return false;
                    }
                    case TEvBlobStorage::EvGetResult: {
                        if (!recoveryConfirmStarted || injectedGetErrors != 0) {
                            return false;
                        }

                        auto* msg = ev->Get<TEvBlobStorage::TEvGetResult>();
                        msg->Status = NKikimrProto::ERROR;
                        msg->ErrorReason = "injected ConfirmBlobs failure";
                        ++injectedGetErrors;
                        return false;
                    }
                    case TEvIndexTabletPrivate::EvConfirmBlobsCompleted: {
                        const auto* msg = ev->Get<
                            TEvIndexTabletPrivate::TEvConfirmBlobsCompleted>();
                        ++confirmBlobsCompleted;
                        if (HasError(msg->GetError())) {
                            ++failedConfirmBlobsCompleted;
                        }
                        return false;
                    }
                }

                return false;
            });

        ui64 tabletId = env.BootIndexTablet(nodeIdx);
        TIndexTabletClient tablet(runtime, nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        GenerateBlobIdsAndPutBlob(env, tablet, id, handle, 0, block, 'a');
        WaitForTabletCommit(env);
        AssertStorageStats(tablet, 1, 0);

        injectConfirmBlobsError = true;
        recoveryConfirmStarted = false;

        tablet.RebootTablet();

        runtime.DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition =
                    [&]()
                {
                    return injectedGetErrors == 1 &&
                           failedConfirmBlobsCompleted == 1 &&
                           confirmBlobsCompleted >= 2 &&
                           rebootTracker.GetGenerationCount() >= 3;
                }},
            TDuration::Seconds(5));

        UNIT_ASSERT_VALUES_EQUAL(1, injectedGetErrors);
        UNIT_ASSERT_VALUES_EQUAL(1, failedConfirmBlobsCompleted);
        UNIT_ASSERT_C(
            rebootTracker.GetGenerationCount() >= 3,
            TStringBuilder()
                << "Expected tablet to restart after ConfirmBlobs failure, "
                << "generation count: " << rebootTracker.GetGenerationCount());

        tablet.ReconnectPipe();
        tablet.WaitReady();
        tablet.RecoverSession();
        handle = CreateHandle(tablet, id);

        AssertStorageStats(tablet, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(
            TString(block, 'a'),
            ReadData(tablet, handle, block, 0));
    }

    Y_UNIT_TEST(ShouldDropAllConfirmedDataWhenUnrecoverableBlobExists)
    {
        const ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);
        AssertStorageStats(tablet, 0, 0);

        GenerateBlobIdsPutBlobAndConfirm(
            env,
            tablet,
            id,
            handle,
            0,
            block,
            'a');
        AssertStorageStats(tablet, 0, 0);

        auto writeUnconfirmed = [&](ui64 offset, char fillChar)
        {
            GenerateBlobIdsAndPutBlob(
                env,
                tablet,
                id,
                handle,
                offset,
                block,
                fillChar);
        };

        writeUnconfirmed(0, 'b');
        AssertStorageStats(tablet, 1, 0);
        writeUnconfirmed(0, 'c');
        AssertStorageStats(tablet, 2, 0);

        bool recoveryConfirmStarted = false;
        bool confirmBlobsCompleted = false;
        ui32 nodataInjected = 0;

        env.GetRuntime().SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev)
            {
                switch (ev->GetTypeRewrite()) {
                    case TEvIndexTabletPrivate::
                        EvLoadCompactionMapChunkResponse: {
                        const auto* msg =
                            ev->Get<TEvIndexTabletPrivate::
                                        TEvLoadCompactionMapChunkResponse>();
                        if (msg->LastRangeId == 0) {
                            recoveryConfirmStarted = true;
                        }
                        return false;
                    }
                    case TEvBlobStorage::EvGetResult: {
                        if (recoveryConfirmStarted && nodataInjected < 2) {
                            auto* msg = ev->Get<TEvBlobStorage::TEvGetResult>();
                            auto* mutableMsg =
                                const_cast<TEvBlobStorage::TEvGetResult*>(msg);

                            if (mutableMsg->ResponseSz > 0) {
                                mutableMsg->Responses[0].Status =
                                    NKikimrProto::NODATA;
                                ++nodataInjected;
                            }
                        }
                        return false;
                    }
                    case TEvIndexTabletPrivate::EvConfirmBlobsCompleted: {
                        confirmBlobsCompleted = true;
                        return false;
                    }
                }
                return false;
            });

        handle = RebootTabletAndCreateHandle(tablet, id);
        env.GetRuntime().DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&]
                { return confirmBlobsCompleted && nodataInjected >= 2; }},
            TDuration::Seconds(5));
        UNIT_ASSERT(confirmBlobsCompleted);
        UNIT_ASSERT_VALUES_EQUAL(2, nodataInjected);
        AssertStorageStats(tablet, 0, 0);
        env.GetRuntime().SetEventFilter(
            TTestActorRuntimeBase::DefaultFilterFunc);
        UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(
            ReadData(tablet, handle, block, 0),
            block,
            'a');
    }

    Y_UNIT_TEST(ShouldNotAllowWritingIfConfirmationNotReady)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);
        auto& runtime = env.GetRuntime();

        ui32 blockedConfirmBlobsCompleted = 0;
        bool holdBlockedConfirmBlobsCompleted = true;
        TAutoPtr<IEventHandle> heldConfirmBlobsCompleted;
        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev)
            {
                if (ev->GetTypeRewrite() !=
                        TEvIndexTabletPrivate::EvConfirmBlobsCompleted ||
                    blockedConfirmBlobsCompleted >= 3)
                {
                    return false;
                }

                ++blockedConfirmBlobsCompleted;
                if (holdBlockedConfirmBlobsCompleted) {
                    heldConfirmBlobsCompleted = ev.Release();
                    holdBlockedConfirmBlobsCompleted = false;
                }

                return true;
            });

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        GenerateBlobIdsAndPutBlob(env, tablet, id, handle, 0, 4_KB, 'a');
        WaitForTabletCommit(env);
        GenerateBlobIdsAndPutBlob(env, tablet, id, handle, block, block, 'b');
        WaitForTabletCommit(env);
        AssertStorageStats(tablet, 2, 0);

        handle = RebootTabletAndCreateHandle(tablet, id);
        runtime.DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&]()
                { return !!heldConfirmBlobsCompleted; }},
            TDuration::Seconds(1));
        UNIT_ASSERT(heldConfirmBlobsCompleted);
        AssertStorageStats(tablet, 2, 0);

        // ConfirmBlobsCompleted is blocked, so writes must be rejected until
        // confirmation recovery is ready.
        tablet.SendWriteDataRequest(handle, 0, block, 'c', id);
        auto writeResponse = tablet.AssertWriteDataResponse(E_REJECTED);
        UNIT_ASSERT_C(
            writeResponse->GetErrorReason().find(
                "write overlaps with unconfirmed recovery data") !=
                TString::npos,
            writeResponse->GetErrorReason());

        runtime.SetEventFilter(TTestActorRuntimeBase::DefaultFilterFunc);
    }

    Y_UNIT_TEST(ShouldNotAllowReadingIfConfirmationNotReady)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);
        auto& runtime = env.GetRuntime();

        ui32 blockedConfirmBlobsCompleted = 0;
        bool holdBlockedConfirmBlobsCompleted = true;
        TAutoPtr<IEventHandle> heldConfirmBlobsCompleted;
        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev)
            {
                if (ev->GetTypeRewrite() !=
                        TEvIndexTabletPrivate::EvConfirmBlobsCompleted ||
                    blockedConfirmBlobsCompleted >= 3)
                {
                    return false;
                }

                ++blockedConfirmBlobsCompleted;
                if (holdBlockedConfirmBlobsCompleted) {
                    heldConfirmBlobsCompleted = ev.Release();
                    holdBlockedConfirmBlobsCompleted = false;
                }

                return true;
            });

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        GenerateBlobIdsAndPutBlob(env, tablet, id, handle, 0, 4_KB, 'a');
        WaitForTabletCommit(env);
        GenerateBlobIdsAndPutBlob(env, tablet, id, handle, block, block, 'b');
        WaitForTabletCommit(env);
        AssertStorageStats(tablet, 2, 0);

        handle = RebootTabletAndCreateHandle(tablet, id);
        runtime.DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&]()
                { return !!heldConfirmBlobsCompleted; }},
            TDuration::Seconds(1));
        UNIT_ASSERT(heldConfirmBlobsCompleted);
        AssertStorageStats(tablet, 2, 0);

        // ConfirmBlobsCompleted is blocked, so overlapping reads must be
        // rejected until confirmation recovery is ready.
        tablet.SendReadDataRequest(handle, 0, block);
        auto readResponse = tablet.AssertReadDataResponse(E_REJECTED);
        UNIT_ASSERT_C(
            readResponse->GetErrorReason().find(
                "read overlaps with unconfirmed recovery data") !=
                TString::npos,
            readResponse->GetErrorReason());
    }

    Y_UNIT_TEST(ShouldUseRegularFlowIfConfirmationNotReady)
    {
        constexpr ui32 block = 4_KB;
        const TString expected =
            BuildExpectedData({{block, 'a'}, {block, 'b'}, {block, 'c'}});

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);
        auto& runtime = env.GetRuntime();

        TAutoPtr<IEventHandle> heldConfirmBlobsCompleted;
        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev)
            {
                if (ev->GetTypeRewrite() !=
                        TEvIndexTabletPrivate::EvConfirmBlobsCompleted ||
                    heldConfirmBlobsCompleted)
                {
                    return false;
                }

                heldConfirmBlobsCompleted = ev.Release();
                return true;
            });

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        GenerateBlobIdsAndPutBlob(env, tablet, id, handle, 0, block, 'a');
        WaitForTabletCommit(env);
        GenerateBlobIdsAndPutBlob(env, tablet, id, handle, block, block, 'b');
        WaitForTabletCommit(env);
        AssertStorageStats(tablet, 2, 0);

        handle = RebootTabletAndCreateHandle(tablet, id);
        runtime.DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&]()
                { return !!heldConfirmBlobsCompleted; }},
            TDuration::Seconds(1));
        UNIT_ASSERT(heldConfirmBlobsCompleted);
        AssertStorageStats(tablet, 2, 0);

        // ConfirmBlobsCompleted is blocked, so a write to a non-overlapping
        // range must degrade to the confirmed flow instead of being rejected.
        auto gbi = tablet.GenerateBlobIds(id, handle, 2 * block, block);
        UNIT_ASSERT(!gbi->Record.GetUnconfirmedFlowEnabled());
        AssertStorageStats(tablet, 2, 0);

        const ui64 commitId =
            GenerateBlobIdsAndPutBlob(env, *gbi, TString(block, 'c'));
        const TVector<NKikimr::TLogoBlobID> blobIds{
            LogoBlobIDFromLogoBlobID(gbi->Record.GetBlobs(0).GetBlobId())};
        tablet.AddData(id, handle, 2 * block, block, blobIds, commitId);
        AssertStorageStats(tablet, 2, 0);

        runtime.SetEventFilter(TTestActorRuntimeBase::DefaultFilterFunc);
        runtime.Send(heldConfirmBlobsCompleted.Release(), nodeIdx);
        runtime.DispatchEvents({}, TDuration::Seconds(1));

        AssertStorageStats(tablet, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(
            expected,
            ReadData(tablet, handle, expected.size(), 0));
    }

    Y_UNIT_TEST(ShouldRejectAddDataForUnloadedRangeDuringCompactionMapLoading)
    {
        constexpr ui32 block = 4_KB;
        constexpr ui64 loadedOffset = 0;
        constexpr ui64 unloadedOffset = BlockGroupSize * block;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);
        auto& runtime = env.GetRuntime();

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        // The in-order load stops right after the only range with data, the
        // range with the greater id stays unloaded.
        UNIT_ASSERT_LT(
            GetMixedRangeIndex(id, loadedOffset / block),
            GetMixedRangeIndex(id, unloadedOffset / block));
        tablet.WriteData(handle, loadedOffset, block, 'a');

        ui32 loadChunkCount = 0;
        TAutoPtr<IEventHandle> heldLoadChunk;
        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev)
            {
                if (ev->GetTypeRewrite() != TEvIndexTabletPrivate::
                            EvLoadCompactionMapChunkRequest ||
                    ++loadChunkCount != 2)
                {
                    return false;
                }

                heldLoadChunk = ev.Release();
                return true;
            });

        handle = RebootTabletAndCreateHandle(tablet, id);
        runtime.DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&]() { return !!heldLoadChunk; }},
            TDuration::Seconds(1));
        UNIT_ASSERT(heldLoadChunk);

        auto gbi = tablet.GenerateBlobIds(
            id,
            handle,
            loadedOffset,
            block,
            false /* unconfirmedFlowRequested */);
        const ui64 commitId =
            GenerateBlobIdsAndPutBlob(env, *gbi, TString(block, 'b'));
        const TVector<NKikimr::TLogoBlobID> blobIds{
            LogoBlobIDFromLogoBlobID(gbi->Record.GetBlobs(0).GetBlobId())};

        tablet.SendAddDataRequest(
            id,
            handle,
            unloadedOffset,
            block,
            blobIds,
            commitId);
        auto response = tablet.AssertAddDataResponse(E_REJECTED);
        UNIT_ASSERT_VALUES_EQUAL(
            "compaction state not loaded yet",
            response->GetErrorReason());

        runtime.Send(heldLoadChunk.Release(), nodeIdx);
        runtime.DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(3, loadChunkCount);
        runtime.SetEventFilter(TTestActorRuntimeBase::DefaultFilterFunc);

        tablet.AddData(id, handle, unloadedOffset, block, blobIds, commitId);
        UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(
            ReadData(tablet, handle, block, unloadedOffset),
            block,
            'b');
    }

    Y_UNIT_TEST(
        ShouldDeleteUnconfirmedDataOnSessionInterruptionDuringCreateSession)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        auto& runtime = env.GetRuntime();

        TIndexTabletClient client1(runtime, nodeIdx, tabletId);
        client1.InitSession("client", "session");

        auto id =
            CreateNode(client1, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(client1, id);

        auto gbi = client1.GenerateBlobIds(id, handle, 0, block);
        Y_UNUSED(gbi);
        runtime.DispatchEvents({}, TDuration::Seconds(1));

        AssertStorageStats(client1, 1, 0);

        // Different owner recovers the same session => SessionInterrupted path.
        TIndexTabletClient client2(runtime, nodeIdx, tabletId);
        client2.InitSession("client", "session");
        runtime.DispatchEvents({}, TDuration::Seconds(1));

        AssertStorageStats(client2, 0, 0);
    }

    Y_UNIT_TEST(ShouldKeepUnconfirmedDataUponCreateSessionsForExistingSession)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        auto& runtime = env.GetRuntime();

        TIndexTabletClient client(runtime, nodeIdx, tabletId);
        client.InitSession("client", "session");

        auto id =
            CreateNode(client, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(client, id);

        // the client is writing
        const ui64 commitId =
            GenerateBlobIdsAndPutBlob(env, client, id, handle, 0, block, 'a');
        WaitForTabletCommit(env);
        AssertStorageStats(client, 1, 0);

        // The sync of the main tablet sends the session which the tablet
        // already has. The sender is another one, but it's not the client
        // which has connected anew: the session shouldn't be interrupted.
        NProtoPrivate::TCreateSessionRequest request;
        request.MutableHeaders()->SetClientId("client");
        request.MutableHeaders()->SetSessionId("session");

        TIndexTabletClient syncClient(
            runtime,
            nodeIdx,
            tabletId,
            {},
            false /* updateConfig */);
        syncClient.CreateSessions(
            TVector<NProtoPrivate::TCreateSessionRequest>{request});
        runtime.DispatchEvents({}, TDuration::Seconds(1));
        AssertStorageStats(client, 1, 0);

        // the write can be completed
        client.ConfirmAddData(commitId);
        AssertStorageStats(client, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(
            TString(block, 'a'),
            ReadData(client, handle, block, 0));

        // A session which is not the way the sync wants it to be is changed,
        // i.e. it's interrupted.
        GenerateBlobIdsAndPutBlob(env, client, id, handle, block, block, 'b');
        WaitForTabletCommit(env);
        AssertStorageStats(client, 1, 0);

        request.SetReadOnly(true);
        syncClient.CreateSessions(
            TVector<NProtoPrivate::TCreateSessionRequest>{request});
        runtime.DispatchEvents({}, TDuration::Seconds(1));
        AssertStorageStats(client, 0, 0);
    }

    Y_UNIT_TEST(ShardShouldNotInterruptSessionWhichAlreadyHasSubSession)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);
        storageConfig.SetLazyShardSessionsEnabled(true);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        auto& runtime = env.GetRuntime();

        TIndexTabletClient oldMount(runtime, nodeIdx, tabletId);

        const ui32 shardNo = 222;
        const TString mainFsId = "main_fs";
        const TString shardId = TStringBuilder() << mainFsId << "_s" << shardNo;
        oldMount.ConfigureAsShard(shardNo, mainFsId, shardId);

        // a VM is being migrated: its session has two mounts
        oldMount.InitSession("client", "session", {}, 1);

        TIndexTabletClient newMount(
            runtime,
            nodeIdx,
            tabletId,
            {},
            false /* updateConfig */);
        newMount.InitSession("client", "session", {}, 2);

        auto id =
            CreateNode(oldMount, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(oldMount, id);

        // both of them are writing
        const ui64 oldMountCommitId =
            GenerateBlobIdsAndPutBlob(env, oldMount, id, handle, 0, block, 'a');
        const ui64 newMountCommitId = GenerateBlobIdsAndPutBlob(
            env,
            newMount,
            id,
            handle,
            block,
            block,
            'b');
        runtime.DispatchEvents({}, TDuration::Seconds(1));
        AssertStorageStats(oldMount, 2, 0);

        // The main tablet sends the new mount once more, e.g. a request of
        // its client has failed in this shard before the shard got the mount.
        // The shard already has the mount, so the session is not recovered
        // and nothing is dropped.
        newMount.CreateSession("client", "session", TString(), 2);
        runtime.DispatchEvents({}, TDuration::Seconds(1));
        AssertStorageStats(oldMount, 2, 0);

        // both writes can be completed
        newMount.ConfirmAddData(newMountCommitId);
        oldMount.ConfirmAddData(oldMountCommitId);
        AssertStorageStats(oldMount, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(
            TString(block, 'a'),
            ReadData(oldMount, handle, block, 0));
        UNIT_ASSERT_VALUES_EQUAL(
            TString(block, 'b'),
            ReadData(oldMount, handle, block, block));
    }

    Y_UNIT_TEST(ShouldRejectStaleConfirmAddDataAfterSessionRecovery)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        auto& runtime = env.GetRuntime();

        TIndexTabletClient oldClient(runtime, nodeIdx, tabletId);
        oldClient.InitSession("client", "session");

        auto id =
            CreateNode(oldClient, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 oldHandle = CreateHandle(oldClient, id);

        // Old incarnation gets as far as PutBlob but never confirms.
        const ui64 staleCommitId = GenerateBlobIdsAndPutBlob(
            env,
            oldClient,
            id,
            oldHandle,
            0,
            block,
            'a');
        WaitForTabletCommit(env);
        AssertStorageStats(oldClient, 1, 0);

        // New incarnation on another pipe recovers the session, and its
        // write to the same range must not be superseded by the stale one.
        TIndexTabletClient newClient(runtime, nodeIdx, tabletId);
        newClient.InitSession("client", "session");
        AssertStorageStats(newClient, 0, 0);

        ui64 newHandle = CreateHandle(newClient, id);
        newClient.WriteData(newHandle, 0, block, 'b');

        oldClient.SendConfirmAddDataRequest(staleCommitId);
        auto confirmResponse =
            oldClient.AssertConfirmAddDataResponse(E_REJECTED);
        UNIT_ASSERT_C(
            confirmResponse->GetErrorReason().find(
                "unconfirmed data not found") != TString::npos,
            confirmResponse->GetErrorReason());

        UNIT_ASSERT_VALUES_EQUAL(
            TString(block, 'b'),
            ReadData(newClient, newHandle, block, 0));
        AssertStorageStats(newClient, 0, 0);
    }

    Y_UNIT_TEST(ShouldDeleteUnconfirmedDataOnDestroySession)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        auto& runtime = env.GetRuntime();

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        auto gbi = tablet.GenerateBlobIds(id, handle, 0, block);
        Y_UNUSED(gbi);
        runtime.DispatchEvents({}, TDuration::Seconds(1));

        AssertStorageStats(tablet, 1, 0);

        tablet.DestroySession();
        runtime.DispatchEvents({}, TDuration::Seconds(1));

        AssertStorageStats(tablet, 0, 0);
    }

    Y_UNIT_TEST(ShouldDeleteUnconfirmedDataOnPipeDisconnection)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        auto& runtime = env.GetRuntime();

        TIndexTabletClient sessionClient(runtime, nodeIdx, tabletId);
        sessionClient.InitSession("client", "session");

        auto id = CreateNode(
            sessionClient,
            TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(sessionClient, id);

        auto gbi = sessionClient.GenerateBlobIds(id, handle, 0, block);
        Y_UNUSED(gbi);
        runtime.DispatchEvents({}, TDuration::Seconds(1));

        AssertStorageStats(sessionClient, 1, 0);

        sessionClient.DisconnectPipe();
        runtime.DispatchEvents({}, TDuration::Seconds(1));

        TIndexTabletClient observer(runtime, nodeIdx, tabletId);
        AssertStorageStats(observer, 0, 0);
    }

    Y_UNIT_TEST(ShouldDeleteUnconfirmedDataOnWritePipeDisconnection)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        auto& runtime = env.GetRuntime();

        TIndexTabletClient sessionClient(runtime, nodeIdx, tabletId);
        sessionClient.InitSession("client", "session");

        auto id = CreateNode(
            sessionClient,
            TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(sessionClient, id);

        TIndexTabletClient writeClient(
            runtime,
            nodeIdx,
            tabletId,
            {},
            false /* updateConfig */);
        writeClient.SetHeaders("client", "session", 0 /* sessionSeqNo */);

        auto gbi = writeClient.GenerateBlobIds(id, handle, 0, block);
        Y_UNUSED(gbi);
        runtime.DispatchEvents({}, TDuration::Seconds(1));

        AssertStorageStats(sessionClient, 1, 0);

        writeClient.DisconnectPipe();
        runtime.DispatchEvents({}, TDuration::Seconds(1));

        TIndexTabletClient observer(runtime, nodeIdx, tabletId);
        AssertStorageStats(observer, 0, 0);
    }

    Y_UNIT_TEST(ShouldKeepUnconfirmedDataOnSessionPipeDisconnection)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        auto& runtime = env.GetRuntime();

        TIndexTabletClient sessionClient(runtime, nodeIdx, tabletId);
        sessionClient.InitSession("client", "session");

        auto id = CreateNode(
            sessionClient,
            TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(sessionClient, id);

        TIndexTabletClient writeClient(
            runtime,
            nodeIdx,
            tabletId,
            {},
            false /* updateConfig */);
        writeClient.SetHeaders("client", "session", 0 /* sessionSeqNo */);

        auto gbi = writeClient.GenerateBlobIds(id, handle, 0, block);
        Y_UNUSED(gbi);
        runtime.DispatchEvents({}, TDuration::Seconds(1));

        AssertStorageStats(writeClient, 1, 0);

        // The pipe that created the session goes away, the pipe that issued
        // GenerateBlobIds is still alive: its unconfirmed data must survive.
        sessionClient.DisconnectPipe();
        runtime.DispatchEvents({}, TDuration::Seconds(1));

        AssertStorageStats(writeClient, 1, 0);

        writeClient.DisconnectPipe();
        runtime.DispatchEvents({}, TDuration::Seconds(1));

        TIndexTabletClient observer(runtime, nodeIdx, tabletId);
        AssertStorageStats(observer, 0, 0);
    }

    Y_UNIT_TEST(ShouldDeleteUnconfirmedDataOnlyForDisconnectedPipe)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        auto& runtime = env.GetRuntime();

        TIndexTabletClient sessionClient(runtime, nodeIdx, tabletId);
        sessionClient.InitSession("client", "session");

        auto id = CreateNode(
            sessionClient,
            TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(sessionClient, id);

        TIndexTabletClient writeClient1(
            runtime,
            nodeIdx,
            tabletId,
            {},
            false /* updateConfig */);
        writeClient1.SetHeaders("client", "session", 0 /* sessionSeqNo */);

        TIndexTabletClient writeClient2(
            runtime,
            nodeIdx,
            tabletId,
            {},
            false /* updateConfig */);
        writeClient2.SetHeaders("client", "session", 0 /* sessionSeqNo */);

        auto gbi1 = writeClient1.GenerateBlobIds(id, handle, 0, block);
        Y_UNUSED(gbi1);
        auto gbi2 = writeClient2.GenerateBlobIds(id, handle, block, block);
        Y_UNUSED(gbi2);
        runtime.DispatchEvents({}, TDuration::Seconds(1));

        AssertStorageStats(sessionClient, 2, 0);

        writeClient1.DisconnectPipe();
        runtime.DispatchEvents({}, TDuration::Seconds(1));

        AssertStorageStats(sessionClient, 1, 0);

        writeClient2.DisconnectPipe();
        runtime.DispatchEvents({}, TDuration::Seconds(1));

        AssertStorageStats(sessionClient, 0, 0);
    }

    Y_UNIT_TEST(ShouldReleaseCollectBarrierOnGenerateBlobIdsChannelError)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({.ChannelCount = 4}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            TFileSystemConfig{.ChannelCount = 4});
        tablet.InitSession("client", "session");

        auto& runtime = env.GetRuntime();

        bool yellowStopInjected = false;
        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() != TEvBlobStorage::EvPutResult) {
                    return false;
                }

                auto* msg = event->Get<TEvBlobStorage::TEvPutResult>();
                if (msg->Id.TabletID() != tabletId ||
                    msg->Id.Channel() < TIndexTabletSchema::DataChannel)
                {
                    return false;
                }

                const auto flags =
                    ui32(NKikimrBlobStorage::StatusIsValid) |
                    ui32(NKikimrBlobStorage::StatusDiskSpaceYellowStop);
                const_cast<TStorageStatusFlags&>(msg->StatusFlags).Merge(flags);
                yellowStopInjected = true;
                return false;
            });

        auto gcNode =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "gc"));
        ui64 gcHandle = CreateHandle(tablet, gcNode);
        tablet.WriteData(gcHandle, 0, block, 'a');
        UNIT_ASSERT(yellowStopInjected);

        auto id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "target"));
        ui64 handle = CreateHandle(tablet, id);

        auto failedGenerateBlobIds =
            tablet.AssertGenerateBlobIdsFailed(id, handle, 0, block);
        UNIT_ASSERT_VALUES_EQUAL(
            E_FS_OUT_OF_SPACE,
            failedGenerateBlobIds->GetStatus());

        const ui64 commitIdAfterFailedGenerateBlobIds =
            tablet.GenerateCommitId()->CommitId;

        tablet.DestroyHandle(gcHandle);
        tablet.UnlinkNode(RootNodeId, "gc", false);
        tablet.CollectGarbage();

        UNIT_ASSERT_GT(
            tablet.GetStorageStats()
                ->Record.GetStats()
                .GetLastCollectCommitId(),
            commitIdAfterFailedGenerateBlobIds);
    }

    Y_UNIT_TEST(ShouldBlockGetNodeAttrUntilAddBlobUnconfirmedCommits)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);
        storageConfig.SetInMemoryIndexCacheEnabled(true);
        storageConfig.SetInMemoryIndexCacheNodesCapacity(2);
        storageConfig.SetInMemoryIndexCacheNodeRefsCapacity(1);
        storageConfig.SetInMemoryIndexCacheNodeAttrsCapacity(2);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        auto& runtime = env.GetRuntime();

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        const ui64 initialCommitId =
            GenerateBlobIdsAndPutBlob(env, tablet, id, handle, 0, block, 'a');
        WaitForTabletCommit(env);
        tablet.ConfirmAddData(initialCommitId);
        WaitForTabletCommit(env);
        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));
        UNIT_ASSERT_VALUES_EQUAL(
            block,
            tablet.GetNodeAttr(id)->Record.GetNode().GetSize());

        const ui64 commitId = GenerateBlobIdsAndPutBlob(
            env,
            tablet,
            id,
            handle,
            block,
            block,
            'b');
        WaitForTabletCommit(env);
        AssertStorageStats(tablet, 1, 0);

        TAutoPtr<IEventHandle> addBlobCommitResult;
        runtime.SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);
                if (event->GetTypeRewrite() == TEvTablet::EvCommitResult &&
                    !addBlobCommitResult)
                {
                    addBlobCommitResult = event.Release();
                    return true;
                }
                return false;
            });

        tablet.SendConfirmAddDataRequest(commitId);
        runtime.DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&]()
                { return !!addBlobCommitResult; }},
            TDuration::Seconds(1));

        UNIT_ASSERT_C(
            addBlobCommitResult,
            "Expected AddBlob commit result to be held by the test");

        tablet.AssertConfirmAddDataResponse(S_OK);

        tablet.SendGetNodeAttrRequest(id);

        // With cache bypass we will not receive response until release of
        // Commit event
        tablet.AssertGetNodeAttrNoResponse();

        runtime.SetEventFilter(TTestActorRuntimeBase::DefaultFilterFunc);
        runtime.Send(addBlobCommitResult.Release(), nodeIdx);
        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));

        UNIT_ASSERT_VALUES_EQUAL(
            2 * block,
            tablet.GetNodeAttr(id)->Record.GetNode().GetSize());
        AssertStorageStats(tablet, 0, 0);
    }

    Y_UNIT_TEST(ShouldNotUseReadAheadCacheUntilAddBlobUnconfirmedCommits)
    {
        constexpr ui32 block = 4_KB;
        constexpr ui64 readAheadStep = 128_KB;
        constexpr ui64 writeOffset = 1_MB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);
        storageConfig.SetReadAheadCacheRangeSize(1_MB);
        storageConfig.SetReadAheadCacheMaxResultsPerNode(32);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        auto& runtime = env.GetRuntime();

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        tablet.WriteData(handle, 0, 2_MB, 'a');

        for (ui32 i = 0; i < 7; ++i) {
            tablet.DescribeData(handle, i * readAheadStep, readAheadStep);
        }

        const ui64 commitId = GenerateBlobIdsAndPutBlob(
            env,
            tablet,
            id,
            handle,
            writeOffset,
            block,
            'b');
        WaitForTabletCommit(env);
        AssertStorageStats(tablet, 1, 0);

        TAutoPtr<IEventHandle> blockedRwPut;
        runtime.SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);
                if (event->GetTypeRewrite() == TEvBlobStorage::EvPut &&
                    !blockedRwPut)
                {
                    blockedRwPut = event.Release();
                    return true;
                }
                return false;
            });

        tablet.SendSetNodeAttrRequest(TSetNodeAttrArgs(RootNodeId).SetUid(2));
        runtime.DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&]() { return !!blockedRwPut; }},
            TDuration::Seconds(1));

        UNIT_ASSERT_C(blockedRwPut, "Expected blocked RW tx put");
        tablet.AssertSetNodeAttrNoResponse();

        TAutoPtr<IEventHandle> addBlobCommitResult;
        bool confirmResponseSeen = false;
        ui32 commitResultsAfterConfirm = 0;
        runtime.SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);
                if (event->GetTypeRewrite() ==
                    TEvIndexTablet::EvConfirmAddDataResponse)
                {
                    confirmResponseSeen = true;
                    return false;
                }

                if (confirmResponseSeen &&
                    event->GetTypeRewrite() == TEvTablet::EvCommitResult)
                {
                    ++commitResultsAfterConfirm;
                    if (commitResultsAfterConfirm == 2 &&
                        !addBlobCommitResult) {
                        addBlobCommitResult = event.Release();
                        return true;
                    }
                }

                return false;
            });

        // This request is prepared before AddBlob is executed and can
        // repopulate read-ahead with the old blob mapping after AddBlob has
        // already invalidated it in ExecuteTx.
        tablet.SendDescribeDataRequest(
            handle,
            writeOffset - readAheadStep,
            readAheadStep);

        tablet.SendConfirmAddDataRequest(commitId);

        runtime.Send(blockedRwPut.Release(), nodeIdx);
        runtime.DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&]()
                { return !!addBlobCommitResult; }},
            TDuration::Seconds(1));

        UNIT_ASSERT_C(
            addBlobCommitResult,
            "Expected AddBlob commit result to be held by the test");

        tablet.AssertSetNodeAttrResponse(S_OK);
        tablet.AssertConfirmAddDataResponse(S_OK);
        tablet.AssertDescribeDataResponse(S_OK);

        tablet.SendDescribeDataRequest(handle, writeOffset, block);

        // A stale read-ahead hit would answer immediately here, before
        // CompleteTx_AddBlob gets a chance to invalidate the cache again.
        tablet.AssertDescribeDataNoResponse();

        runtime.SetEventFilter(TTestActorRuntimeBase::DefaultFilterFunc);
        runtime.Send(addBlobCommitResult.Release(), nodeIdx);
        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));

        tablet.AssertDescribeDataResponse(S_OK);
        UNIT_ASSERT_VALUES_EQUAL(
            TString(block, 'b'),
            ReadData(tablet, handle, block, writeOffset));
        AssertStorageStats(tablet, 0, 0);
    }

    Y_UNIT_TEST(ShouldSkipAddBlobForNodeRemovedDuringUnconfirmedWrite)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        // Blob ids are generated and the blob is written, but the write is
        // not confirmed yet
        const ui64 commitId =
            GenerateBlobIdsAndPutBlob(env, tablet, id, handle, 0, block, 'a');
        AssertStorageStats(tablet, 1, 0);

        // The file is removed while the write is still in flight
        tablet.UnlinkNode(RootNodeId, "test", false);
        tablet.DestroyHandle(handle);

        // ConfirmAddData must not crash the tablet - the data is dropped
        // together with the node
        tablet.SendConfirmAddDataRequest(commitId);
        tablet.AssertConfirmAddDataResponse(S_OK);
        AssertStorageStats(tablet, 0, 0);

        // The unconfirmed data entry is deleted and is not replayed after a
        // restart
        tablet.RebootTablet();
        tablet.InitSession("client", "session");
        AssertStorageStats(tablet, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(0, GetStorageStats(tablet).GetUsedNodesCount());
    }

    Y_UNIT_TEST(ShouldSkipFreshBytesForNodeRemovedDuringUnconfirmedWrite)
    {
        constexpr ui32 block = 4_KB;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env({}, std::move(storageConfig));
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        constexpr ui64 writeOffset = 100;
        constexpr ui64 alignedOffset = block;
        constexpr ui64 alignedLength = block;
        constexpr ui64 tailOffset = alignedOffset + alignedLength;

        auto request = tablet.CreateGenerateBlobIdsRequest(
            id,
            handle,
            alignedOffset,
            alignedLength);
        auto* head = request->Record.AddUnalignedDataRanges();
        head->SetOffset(writeOffset);
        head->SetContent(TString(alignedOffset - writeOffset, 'h'));

        auto* tail = request->Record.AddUnalignedDataRanges();
        tail->SetOffset(tailOffset);
        tail->SetContent(TString(300, 't'));

        tablet.SendRequest(std::move(request));
        auto gbi = tablet.RecvGenerateBlobIdsResponse();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, gbi->GetStatus());
        UNIT_ASSERT(gbi->Record.GetUnconfirmedFlowEnabled());

        const ui64 commitId =
            GenerateBlobIdsAndPutBlob(env, *gbi, TString(alignedLength, 'a'));
        AssertStorageStats(tablet, 1, 0);

        tablet.UnlinkNode(RootNodeId, "test", false);
        tablet.DestroyHandle(handle);

        tablet.SendConfirmAddDataRequest(commitId);
        tablet.AssertConfirmAddDataResponse(S_OK);
        AssertStorageStats(tablet, 0, 0);

        // Neither the aligned part nor the unaligned head/tail must leave
        // anything behind for the removed node
        const auto stats = GetStorageStats(tablet);
        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetFreshBytesCount());
        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());
        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetUsedNodesCount());
    }
}

}   // namespace NCloud::NFileStore::NStorage
