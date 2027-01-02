#include <cloud/fastshard/libs/filesystem/iface/fs.h>
#include <cloud/fastshard/libs/filesystem/impl/factory/group_factory.h>
#include <cloud/fastshard/libs/filesystem/impl/hash_table_index/shard.h>
#include <cloud/fastshard/libs/filesystem/impl/hash_table_index/shard_ut_helpers.h>
#include <cloud/fastshard/libs/filesystem/impl/model/component.h>
#include <cloud/fastshard/libs/filesystem/impl/model/dup_cache_table.h>
#include <cloud/fastshard/libs/filesystem/impl/model/handle_table.h>
#include <cloud/fastshard/libs/filesystem/impl/model/hash_table_page_index.h>
#include <cloud/fastshard/libs/filesystem/impl/model/lock_table.h>
#include <cloud/fastshard/libs/filesystem/impl/model/name_table.h>
#include <cloud/fastshard/libs/filesystem/impl/model/node_table.h>
#include <cloud/fastshard/libs/filesystem/impl/model/session_table.h>
#include <cloud/fastshard/libs/filesystem/impl/model/superblock.h>

#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/storage/core/libs/common/error.h>

#include <library/cpp/json/json_reader.h>

#include <util/generic/size_literals.h>
#include <util/stream/str.h>
#include <util/string/cast.h>

#include <gtest/gtest.h>

using namespace NCloud;
using namespace NFileStore;
using namespace NCloud::NFastShard;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 ShardNo = 1;
constexpr size_t NodesPerGroup = 64;
constexpr size_t SessionsPerGroup = 512;

////////////////////////////////////////////////////////////////////////////////
// The layout dump does no IO, so a storage group whose methods do
// nothing is enough.

struct TNullStorageGroup: IStorageGroup
{
    TResultOrError<ui64> Init(ui64 generation) override
    {
        Y_UNUSED(generation);

        return {0};
    }

    void TearDown() override
    {}

    NCloud::NProto::TError WriteLogRecord(
        NCloud::NProto::TDeviceRequestHeaders headers,
        TVector<TPageGroup> pageGroups,
        TLsnLink link) override
    {
        Y_UNUSED(headers, pageGroups, link);

        return {};
    }

    NCloud::NProto::TError ReadPages(
        NCloud::NProto::TDeviceRequestHeaders headers,
        const TVector<TPageGroupRef>& pageGroupRefs,
        TVector<TPageGroup>* pageGroups) override
    {
        Y_UNUSED(headers);

        for (const auto& pgr: pageGroupRefs) {
            auto& pg = pageGroups->emplace_back();
            pg.FirstPageNo = pgr.FirstPageNo;
            for (ui64 i = 0; i < pgr.PageCount; ++i) {
                TBuffer page;
                page.Resize(4_KB);
                memset(page.Data(), 0, 4_KB);
                pg.Content.push_back(std::move(page));
            }
        }

        return {};
    }

    TResultOrError<EDeviceReplicationState> MigrateDevice(
        const TString& sourceUUID,
        TStorageDevice target) override
    {
        Y_UNUSED(sourceUUID, target);
        return MakeError(E_NOT_IMPLEMENTED);
    }

    NCloud::NProto::TError CompleteMigration(
        const TString& targetUUID) override
    {
        Y_UNUSED(targetUUID);
        return MakeError(E_NOT_IMPLEMENTED);
    }

    NCloud::NProto::TError AbortMigration(const TString& targetUUID) override
    {
        Y_UNUSED(targetUUID);
        return MakeError(E_NOT_IMPLEMENTED);
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TStorageFixture
{
    NCloud::NProto::NFastShard::TPersistentFastShardConfig Config;
    std::shared_ptr<TNullStorageGroup> Group =
        std::make_shared<TNullStorageGroup>();

    TStorageFixture()
    {
        Config.SetNodesPerGroup(NodesPerGroup);
        Config.SetSessionsPerGroup(SessionsPerGroup);
        Config.SetExpectedGroupCapacity(64_MB);
        Config.SetPageSize(4_KB);

        //
        // The null storage group ignores the devices; they are
        // here so that the layout dump has something to display.
        //

        auto* group = Config.AddStorageGroups();
        group->SetType(
            NCloud::NProto::NFastShard::FAST_SHARD_STORAGE_QUORUM_MIRROR);
        for (ui32 i = 1; i <= 3; ++i) {
            auto* device = group->AddDevices();
            device->SetHost("host-" + ToString(i));
            device->SetPort(29900 + i);
            device->SetDeviceId("device-" + ToString(i));
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

template <typename TLayout>
TLayout ParseLayout(const TFormatPageSlot& slot)
{
    TLayout layout;
    memcpy(&layout, slot.ComponentLayout, sizeof(layout));
    return layout;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TEST(HashTableIndexShardLayoutTest, DumpsLayout)
{
    TStorageFixture fx;
    auto shard = CreateHashTableIndexFileSystemShard(
        "fs0",
        ShardNo,
        1 /* generation */,
        fx.Group,
        fx.Config);
    {
        auto e = shard->Init().GetValueSync();
        ASSERT_EQ(S_OK, e.GetCode()) << e.GetMessage();
    }

    //
    // Json test.
    //

    TStringStream json;
    shard->DumpLayoutJson(json);

    NJson::TJsonValue parsed;
    ASSERT_TRUE(NJson::ReadJsonTree(json.Str(), &parsed)) << json.Str();
    const auto& components = parsed["components"].GetArray();
    ASSERT_EQ(10u, components.size()) << json.Str();

    //
    // The components must cover the group contiguously in the
    // documented order, starting at offset 0.
    //

    ui64 offset = 0;
    {
        const ui64 sz = 8_KB;
        const auto& c = components[0];
        EXPECT_EQ("SuperBlock", c["name"].GetString());
        EXPECT_EQ(offset, c["offsetBytes"].GetUInteger());
        EXPECT_EQ(sz, c["sizeBytes"].GetUInteger());
        EXPECT_EQ(1ULL, c["slotCount"].GetUInteger());
        offset += sz;
    }

    {
        const ui64 sz = 12_KB;
        const auto& c = components[1];
        EXPECT_EQ("NodeTable", c["name"].GetString());
        EXPECT_EQ(offset, c["offsetBytes"].GetUInteger());
        EXPECT_EQ(sz, c["sizeBytes"].GetUInteger());
        EXPECT_EQ(84ULL, c["slotCount"].GetUInteger());
        offset += sz;
    }

    {
        const ui64 sz = 8_KB;
        const auto& c = components[2];
        EXPECT_EQ("NameTable", c["name"].GetString());
        EXPECT_EQ(offset, c["offsetBytes"].GetUInteger());
        EXPECT_EQ(sz, c["sizeBytes"].GetUInteger());
        EXPECT_EQ(85ULL, c["slotCount"].GetUInteger());
        offset += sz;
    }

    {
        const ui64 sz = 44_KB;
        const auto& c = components[3];
        EXPECT_EQ("HandleTable", c["name"].GetString());
        EXPECT_EQ(offset, c["offsetBytes"].GetUInteger());
        EXPECT_EQ(sz, c["sizeBytes"].GetUInteger());
        EXPECT_EQ(1174ULL, c["slotCount"].GetUInteger());
        offset += sz;
    }

    {
        const ui64 sz = 32_KB;
        const auto& c = components[4];
        EXPECT_EQ("LockTable", c["name"].GetString());
        EXPECT_EQ(offset, c["offsetBytes"].GetUInteger());
        EXPECT_EQ(sz, c["sizeBytes"].GetUInteger());
        EXPECT_EQ(7ULL, c["slotCount"].GetUInteger());
        offset += sz;
    }

    {
        const ui64 sz = 512_KB + 4_KB;
        const auto& c = components[5];
        EXPECT_EQ("SessionTable", c["name"].GetString());
        EXPECT_EQ(offset, c["offsetBytes"].GetUInteger());
        EXPECT_EQ(sz, c["sizeBytes"].GetUInteger());
        EXPECT_EQ(512ULL, c["slotCount"].GetUInteger());
        offset += sz;
    }

    {
        const ui64 sz = 16_MB + 4_KB;
        const auto& c = components[6];
        EXPECT_EQ("DupCacheTable", c["name"].GetString());
        EXPECT_EQ(offset, c["offsetBytes"].GetUInteger());
        EXPECT_EQ(sz, c["sizeBytes"].GetUInteger());
        EXPECT_EQ(65536ULL, c["slotCount"].GetUInteger());
        offset += sz;
    }

    {
        const ui64 sz = 40_KB + 4_KB;
        const auto& c = components[7];
        EXPECT_EQ("PageIndex", c["name"].GetString());
        EXPECT_EQ(offset, c["offsetBytes"].GetUInteger());
        EXPECT_EQ(sz, c["sizeBytes"].GetUInteger());
        EXPECT_EQ(1700ULL, c["slotCount"].GetUInteger());
        offset += sz;
    }

    {
        const ui64 sz = 8_KB;
        const auto& c = components[8];
        EXPECT_EQ("PageAllocatorBitmap", c["name"].GetString());
        EXPECT_EQ(offset, c["offsetBytes"].GetUInteger());
        EXPECT_EQ(sz, c["sizeBytes"].GetUInteger());
        EXPECT_EQ(1512ULL, c["slotCount"].GetUInteger());
        offset += sz;
    }

    //
    // The data area takes the rest of the expected group capacity: 1019
    // page clusters fit, aligned down to 1016.
    //

    {
        const ui64 pageClusterSz = 32_KB;
        const ui64 sz = 1512 * pageClusterSz;
        offset = AlignUp(offset, pageClusterSz);
        const auto& c = components[9];
        EXPECT_EQ("DataPages", c["name"].GetString());
        EXPECT_EQ(offset, c["offsetBytes"].GetUInteger());
        EXPECT_EQ(sz, c["sizeBytes"].GetUInteger());
        EXPECT_EQ(1512ULL, c["slotCount"].GetUInteger());
        EXPECT_EQ(
            fx.Config.GetExpectedGroupCapacity() - 2 * pageClusterSz,
            c["offsetBytes"].GetUInteger() + c["sizeBytes"].GetUInteger());
    }

    //
    // Storage groups mirror the config, with every device field.
    //

    {
        const auto& groups = parsed["storageGroups"].GetArray();
        ASSERT_EQ(1u, groups.size()) << json.Str();
        EXPECT_EQ("FAST_SHARD_STORAGE_QUORUM_MIRROR", groups[0]["type"].GetString());

        const auto& devices = groups[0]["devices"].GetArray();
        ASSERT_EQ(3u, devices.size()) << json.Str();
        for (ui32 i = 1; i <= 3; ++i) {
            const auto& d = devices[i - 1];
            EXPECT_EQ("host-" + ToString(i), d["host"].GetString());
            EXPECT_EQ(29900 + i, d["port"].GetUInteger());
            EXPECT_EQ("device-" + ToString(i), d["deviceId"].GetString());
        }
    }

    //
    // Html test.
    //

    const TVector<TString> expectedNames = {
        "SuperBlock",
        "NodeTable",
        "NameTable",
        "HandleTable",
        "LockTable",
        "SessionTable",
        "DupCacheTable",
        "PageIndex",
        "PageAllocatorBitmap",
        "DataPages",
    };

    TStringStream html;
    shard->DumpLayoutHtml(html);

    EXPECT_TRUE(html.Str().Contains("Fast Shard Layout")) << html.Str();
    for (const auto& name: expectedNames) {
        EXPECT_TRUE(html.Str().Contains("<td>" + name + "</td>"))
            << html.Str();
    }

    //
    // The stats section: the collect button, the loader and the script
    // driving them must make it into the page.
    //

    EXPECT_TRUE(html.Str().Contains("fsl-stats-btn")) << html.Str();
    EXPECT_TRUE(html.Str().Contains("fsl-stats-loader")) << html.Str();
    EXPECT_TRUE(html.Str().Contains("function fslCollectStats()"))
        << html.Str();
    EXPECT_TRUE(html.Str().Contains("action=fastShardStatsJson")
        || html.Str().Contains("fastShardStatsJson")) << html.Str();

    EXPECT_TRUE(html.Str().Contains("Storage Groups")) << html.Str();
    EXPECT_TRUE(html.Str().Contains("<td>FAST_SHARD_STORAGE_QUORUM_MIRROR</td>")) << html.Str();
    for (ui32 i = 1; i <= 3; ++i) {
        EXPECT_TRUE(
            html.Str().Contains("<td>host-" + ToString(i) + "</td>"))
            << html.Str();
        EXPECT_TRUE(
            html.Str().Contains("<td>" + ToString(29900 + i) + "</td>"))
            << html.Str();
        EXPECT_TRUE(
            html.Str().Contains("<td>device-" + ToString(i) + "</td>"))
            << html.Str();
    }

    //
    // Every template variable must have been substituted.
    //

    EXPECT_FALSE(html.Str().Contains("{{")) << html.Str();

    shard->TearDown().Wait();
}

TEST(HashTableIndexShardLayoutTest, StoresLayoutInFormatPages)
{
    TStorageFixture fx;
    auto group = std::make_shared<TInMemoryStorageGroup>(
        4_KB,
        fx.Config.GetExpectedGroupCapacity() / 4_KB);

    auto shard = CreateHashTableIndexFileSystemShard(
        "fs0",
        ShardNo,
        1 /* generation */,
        group,
        fx.Config);
    {
        auto e = shard->Init().GetValueSync();
        ASSERT_EQ(S_OK, e.GetCode()) << e.GetMessage();
    }

    TStringStream json;
    shard->DumpLayoutJson(json);
    shard->TearDown().Wait();

    NJson::TJsonValue parsed;
    ASSERT_TRUE(NJson::ReadJsonTree(json.Str(), &parsed)) << json.Str();
    const auto& components = parsed["components"].GetArray();

    //
    // Every component but the data pages starts with its format page. The
    // components follow each other, the page allocator ends with the data
    // pages.
    //

    const EComponentId ids[] = {
        EComponentId::SuperBlock,
        EComponentId::NodeTable,
        EComponentId::NameTable,
        EComponentId::HandleTable,
        EComponentId::LockTable,
        EComponentId::SessionTable,
        EComponentId::DupCacheTable,
        EComponentId::PageIndex,
        EComponentId::PageAllocator,
    };
    ASSERT_EQ(std::size(ids) + 1, components.size()) << json.Str();

    const auto& data = components.back();
    const ui64 dataEndPageNo = (data["offsetBytes"].GetUInteger()
        + data["sizeBytes"].GetUInteger()) / 4_KB;

    TVector<TFormatPageSlot> slots(std::size(ids));
    for (ui64 i = 0; i < std::size(ids); ++i) {
        const ui64 pageNo = components[i]["offsetBytes"].GetUInteger() / 4_KB;
        const ui64 nextPageNo = i + 1 < std::size(ids)
            ? components[i + 1]["offsetBytes"].GetUInteger() / 4_KB
            : dataEndPageNo;

        auto& slot = slots[i];
        memcpy(&slot, group->Pages[pageNo].Data(), sizeof(slot));
        EXPECT_EQ(ids[i], slot.ComponentId) << i;
        EXPECT_EQ(pageNo, slot.PageNo) << i;
        EXPECT_EQ(nextPageNo - pageNo, slot.PageCount) << i;
        EXPECT_EQ(nextPageNo, slot.NextComponentPageNo) << i;
    }

    //
    // Each component parses its layout by copying it into its own struct.
    // The page ranges of the persistent structures follow the format page
    // one after another up to the end of the component.
    //

    const auto expectRanges =
        [&](ui64 i, std::initializer_list<TComponentPageRange> ranges)
    {
        ui64 pageNo = slots[i].PageNo + 1;
        for (const auto& range: ranges) {
            EXPECT_EQ(pageNo, range.FirstPageNo) << i;
            EXPECT_LT(0U, range.PageCount) << i;
            pageNo = range.FirstPageNo + range.PageCount;
        }

        EXPECT_EQ(slots[i].NextComponentPageNo, pageNo) << i;
    };

    expectRanges(0, {ParseLayout<TSuperBlockLayout>(slots[0]).Content});
    expectRanges(1, {ParseLayout<TNodeTableLayout>(slots[1]).Slots});
    expectRanges(2, {ParseLayout<TNameTableLayout>(slots[2]).Slots});
    const auto handles = ParseLayout<THandleTableLayout>(slots[3]);
    expectRanges(3, {handles.Handles, handles.NodeId2HandleCount});
    expectRanges(4, {ParseLayout<TLockTableLayout>(slots[4]).Slots});
    expectRanges(5, {ParseLayout<TSessionTableLayout>(slots[5]).Slots});
    expectRanges(6, {ParseLayout<TDupCacheTableLayout>(slots[6]).Slots});
    expectRanges(7, {ParseLayout<TPageIndexLayout>(slots[7]).Slots});

    //
    // The data pages of the page allocator are aligned to the page cluster
    // size, so they don't follow the bitmap immediately.
    //

    const auto allocator = ParseLayout<TPageAllocatorLayout>(slots[8]);
    EXPECT_EQ(slots[8].PageNo + 1, allocator.Bitmap.FirstPageNo);
    EXPECT_LT(0U, allocator.Bitmap.PageCount);
    EXPECT_EQ(
        data["offsetBytes"].GetUInteger() / 4_KB,
        allocator.Data.FirstPageNo);
    EXPECT_EQ(data["sizeBytes"].GetUInteger() / 4_KB, allocator.Data.PageCount);
    EXPECT_EQ(
        slots[8].NextComponentPageNo,
        allocator.Data.FirstPageNo + allocator.Data.PageCount);
}

TEST(HashTableIndexShardLayoutTest, RejectsLayoutChange)
{
    TStorageFixture fx;

    auto shard = CreateHashTableIndexFileSystemShard(
        "fs0",
        ShardNo,
        1 /* generation */,
        fx.Group,
        fx.Config);

    NCloud::NProto::NFastShard::TFastShardConfig config;
    *config.MutablePersistentConfig() = fx.Config;
    EXPECT_EQ(S_OK, shard->ValidateConfigUpdate(config, config).GetCode());

    auto nodes = config;
    nodes.MutablePersistentConfig()->SetNodesPerGroup(NodesPerGroup / 2);
    EXPECT_EQ(E_ARGUMENT, shard->ValidateConfigUpdate(config, nodes).GetCode());

    auto capacity = config;
    capacity.MutablePersistentConfig()->SetExpectedGroupCapacity(128_MB);
    EXPECT_EQ(E_ARGUMENT, shard->ValidateConfigUpdate(config, capacity).GetCode());

    shard->TearDown().Wait();
}

TEST(StorageGroupFactoryTest, ChecksDeviceCount)
{
    NCloud::NProto::NFastShard::TPersistentFastShardConfig config;
    EXPECT_EQ(
        E_ARGUMENT,
        CreateStorageGroup("fs0", config).GetError().GetCode());

    // A non-replicated group takes exactly one device.
    auto* group = config.AddStorageGroups();
    group->SetType(NCloud::NProto::NFastShard::FAST_SHARD_STORAGE_NONREPL);
    for (const ui32 code: {E_ARGUMENT, S_OK, E_ARGUMENT}) {
        const auto result = CreateStorageGroup("fs0", config);
        EXPECT_EQ(code, result.GetError().GetCode())
            << group->DevicesSize() << " devices";

        auto* device = group->AddDevices();
        device->SetHost("localhost");
        device->SetPort(29900 + group->DevicesSize());
        device->SetDeviceId("device");
    }

    // A quorum group takes any number of them.
    group->SetType(
        NCloud::NProto::NFastShard::FAST_SHARD_STORAGE_QUORUM_MIRROR);
    EXPECT_EQ(S_OK, CreateStorageGroup("fs0", config).GetError().GetCode());
}
