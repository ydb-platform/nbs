#include <cloud/fastshard/libs/filesystem/iface/fs.h>
#include <cloud/fastshard/libs/filesystem/impl/hash_table_index/shard.h>
#include <cloud/fastshard/libs/filesystem/impl/hash_table_index/shard_ut_helpers.h>
#include <cloud/fastshard/libs/filesystem/impl/model/hash_table_page_index.h>

#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/helpers.h>
#include <cloud/storage/core/libs/filesystem/ids.h>

#include <silk/fibers/event.h>
#include <silk/util/logger.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/threading/future/future.h>

#include <util/stream/str.h>

#include <gtest/gtest.h>

#include <atomic>

using namespace NCloud;
using namespace NFileStore;
using namespace NFileStore::NProto;
using namespace NCloud::NFastShard;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 ShardNo = 1;
constexpr size_t PageSize = 4_KB;
constexpr size_t PageCount = 128_MB / PageSize;
constexpr size_t NodesPerGroup = 64;
constexpr ui64 PageClusterSize = PageClusterPageCount * PageSize;

////////////////////////////////////////////////////////////////////////////////

//
// Blocks the first storage request which passes it until Release. Passed in
// the fiber of the request, released from the test thread.
//

class TGate
{
private:
    NThreading::TPromise<void> Entered = NThreading::NewPromise<void>();
    silk::FiberEvent Released;
    std::atomic<bool> Armed = true;

public:
    ~TGate()
    {
        Release();
    }

    void Pass()
    {
        if (Armed.exchange(false)) {
            Entered.SetValue();
            Released.wait();
        }
    }

    void WaitEntered()
    {
        Entered.GetFuture().Wait();
    }

    void Release()
    {
        Released.set();
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TFile
{
    ui64 Handle = 0;
    ui64 NodeId = 0;
};

struct TShardFixture
{
    NCloud::NProto::NFastShard::TPersistentFastShardConfig Config;
    std::shared_ptr<TInMemoryStorageGroup> Group =
        std::make_shared<TInMemoryStorageGroup>(PageSize, PageCount);
    IFileSystemShardPtr Shard;
    ui64 Generation = 0;

    TShardFixture()
    {
        Config.SetNodesPerGroup(NodesPerGroup);
        Config.SetExpectedGroupCapacity(64_MB);
        Config.SetPageSize(PageSize);

        Start();
        InitSession(*Shard);
    }

    ~TShardFixture()
    {
        Shard->TearDown();
    }

    void Start()
    {
        Shard = CreateHashTableIndexFileSystemShard(
            "fs0",
            ShardNo,
            ++Generation,
            Group,
            Config);
        auto error = Shard->Init().GetValueSync();
        Y_ABORT_UNLESS(!HasError(error), "%s", FormatError(error).c_str());
    }

    void Restart()
    {
        Shard->TearDown();
        Shard.reset();
        Group->LastLsn = Group->WriteLinks.back().Lsn;
        Start();
    }

    TFile CreateFile(const TString& name)
    {
        TCreateHandleRequest request;
        SetSession(*request.MutableHeaders());
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(name);
        request.SetMode(0644);
        request.SetFlags(
            ProtoFlag(TCreateHandleRequest::E_CREATE) |
            ProtoFlag(TCreateHandleRequest::E_READ) |
            ProtoFlag(TCreateHandleRequest::E_WRITE));
        auto response = Shard->CreateHandle(request).GetValueSync();
        Y_ABORT_UNLESS(
            !HasError(response.GetError()),
            "%s",
            FormatError(response.GetError()).c_str());
        return {
            .Handle = response.GetHandle(),
            .NodeId = response.GetNodeAttr().GetId(),
        };
    }

    NCloud::NProto::TError Write(const TFile& file, char c)
    {
        TWriteDataRequest request;
        request.SetHandle(file.Handle);
        request.SetOffset(0);
        *request.MutableBuffer() = TString(PageClusterSize, c);
        return Shard->WriteData(request).GetValueSync().GetError();
    }

    NThreading::TFuture<TSetNodeAttrResponse> Truncate(const TFile& file)
    {
        TSetNodeAttrRequest request;
        request.SetNodeId(file.NodeId);
        request.SetFlags(ProtoFlag(TSetNodeAttrRequest::F_SET_ATTR_SIZE));
        request.MutableUpdate()->SetSize(0);
        return Shard->SetNodeAttr(request);
    }

    NThreading::TFuture<TCreateHandleResponse> OpenWithTruncate(
        const TFile& file)
    {
        TCreateHandleRequest request;
        SetSession(*request.MutableHeaders());
        request.SetNodeId(file.NodeId);
        request.SetFlags(
            ProtoFlag(TCreateHandleRequest::E_WRITE) |
            ProtoFlag(TCreateHandleRequest::E_TRUNCATE));
        return Shard->CreateHandle(request);
    }

    NThreading::TFuture<TReadDataResponse> Read(const TFile& file)
    {
        TReadDataRequest request;
        request.SetHandle(file.Handle);
        request.SetOffset(0);
        request.SetLength(PageClusterSize);
        return Shard->ReadData(request);
    }

    ui64 GetFirstDataPageNo()
    {
        TStringStream json;
        Shard->DumpLayoutJson(json);

        NJson::TJsonValue parsed;
        Y_ABORT_UNLESS(NJson::ReadJsonTree(json.Str(), &parsed));
        for (const auto& c: parsed["components"].GetArray()) {
            if (c["name"].GetString() == "DataPages") {
                return c["offsetBytes"].GetUInteger() / PageSize;
            }
        }

        Y_ABORT("no DataPages in the layout");
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TEST(HashTableIndexShardRaceTest, DoesNotReuseClustersOfReadBlockedInStorage)
{
    TShardFixture fx;

    const auto a = fx.CreateFile("a");
    auto error = fx.Write(a, 'a');
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    //
    // After a restart the data pages are not cached: the read of A goes to
    // the storage and gets blocked there, after its page cluster has been
    // looked up. The metadata reads are not blocked - some of them are done
    // under the shard lock.
    //

    fx.Restart();
    const ui64 firstDataPageNo = fx.GetFirstDataPageNo();

    TGate gate;
    fx.Group->OnReadPages = [&](const TVector<TPageGroupRef>& refs)
    {
        for (const auto& ref: refs) {
            if (ref.FirstPageNo >= firstDataPageNo) {
                gate.Pass();
                return;
            }
        }
    };

    auto read = fx.Read(a);
    gate.WaitEntered();

    //
    // The page cluster of A gets deallocated, then B gets a page cluster.
    // B must not get the one being read.
    //

    auto truncate = fx.Truncate(a).GetValueSync();
    ASSERT_EQ(S_OK, truncate.GetError().GetCode())
        << FormatError(truncate.GetError());

    const auto b = fx.CreateFile("b");
    error = fx.Write(b, 'b');
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    gate.Release();
    auto response = read.GetValueSync();
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    ASSERT_EQ(TString(PageClusterSize, 'a'), response.GetBuffer());
}

TEST(HashTableIndexShardRaceTest, DoesNotReuseClustersOfUncommittedTruncate)
{
    TShardFixture fx;

    const auto a = fx.CreateFile("a");
    auto error = fx.Write(a, 'a');
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    const auto b = fx.CreateFile("b");

    //
    // The log record of the truncate of A is not acknowledged until the
    // log record of the write to B is. Meanwhile the page cluster of A is
    // free in the latest version of the bitmap, but the committed version of
    // the page index still maps A to it.
    //

    TGate gate;
    fx.Group->OnWriteLogRecord = [&](const TLsnLink&) { gate.Pass(); };

    auto truncate = fx.Truncate(a);
    gate.WaitEntered();

    error = fx.Write(b, 'b');
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    //
    // The read of A sees either the data of A or the truncated range,
    // depending on whether the committed page index already reflects the
    // truncate, but never the data of B.
    //

    auto response = fx.Read(a).GetValueSync();
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    ASSERT_EQ(TString::npos, response.GetBuffer().find('b'));

    gate.Release();
    const auto truncateResponse = truncate.GetValueSync();
    ASSERT_EQ(S_OK, truncateResponse.GetError().GetCode())
        << FormatError(truncateResponse.GetError());
}

TEST(
    HashTableIndexShardRaceTest,
    DoesNotReuseClustersOfUncommittedCreateHandleWithTruncate)
{
    TShardFixture fx;

    const auto a = fx.CreateFile("a");
    auto error = fx.Write(a, 'a');
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    const auto b = fx.CreateFile("b");

    //
    // Same as above, but A is truncated by CreateHandle.
    //

    TGate gate;
    fx.Group->OnWriteLogRecord = [&](const TLsnLink&) { gate.Pass(); };

    auto open = fx.OpenWithTruncate(a);
    gate.WaitEntered();

    error = fx.Write(b, 'b');
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    auto response = fx.Read(a).GetValueSync();
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    ASSERT_EQ(TString::npos, response.GetBuffer().find('b'));

    gate.Release();
    const auto openResponse = open.GetValueSync();
    ASSERT_EQ(S_OK, openResponse.GetError().GetCode())
        << FormatError(openResponse.GetError());
}

TEST(
    HashTableIndexShardRaceTest,
    ReusesClustersOfCommittedCreateHandleWithTruncate)
{
    silk::Logger::setLevel(silk::LogLevel::INFO);

    TShardFixture fx;

    const auto a = fx.CreateFile("a");

    //
    // Writes more than the shard can hold in total: the page clusters must
    // become available once the truncate is committed.
    //

    const ui64 fileSize = 1_MB;
    const ui64 iterations = 2 * fx.Config.GetExpectedGroupCapacity() / fileSize;
    for (ui64 i = 0; i < iterations; ++i) {
        TWriteDataRequest request;
        request.SetHandle(a.Handle);
        request.SetOffset(0);
        *request.MutableBuffer() = TString(fileSize, 'a');
        const auto error =
            fx.Shard->WriteData(request).GetValueSync().GetError();
        ASSERT_EQ(S_OK, error.GetCode()) << i << ": " << FormatError(error);

        const auto response = fx.OpenWithTruncate(a).GetValueSync();
        ASSERT_EQ(S_OK, response.GetError().GetCode())
            << i << ": " << FormatError(response.GetError());
    }
}
