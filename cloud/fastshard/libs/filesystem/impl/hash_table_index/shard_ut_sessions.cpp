#include <cloud/fastshard/libs/filesystem/iface/fs.h>
#include <cloud/fastshard/libs/filesystem/impl/hash_table_index/shard.h>
#include <cloud/fastshard/libs/filesystem/impl/hash_table_index/shard_ut_helpers.h>
#include <cloud/fastshard/libs/filesystem/impl/model/session_table.h>

#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/helpers.h>
#include <cloud/storage/core/libs/filesystem/ids.h>

#include <silk/util/logger.h>

#include <library/cpp/json/json_reader.h>

#include <util/digest/city.h>
#include <util/string/cast.h>

#include <gtest/gtest.h>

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
constexpr size_t SessionsPerGroup = 256;

////////////////////////////////////////////////////////////////////////////////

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
        Config.SetSessionsPerGroup(SessionsPerGroup);
        Config.SetExpectedGroupCapacity(PageCount * PageSize);
        Config.SetPageSize(PageSize);
    }

    ~TShardFixture()
    {
        if (Shard) {
            Shard->TearDown().Wait();
        }
    }

    void CreateShard()
    {
        Shard = CreateHashTableIndexFileSystemShard(
            "fs0",
            ShardNo,
            ++Generation,
            Group,
            Config);
    }

    NCloud::NProto::TError Start()
    {
        CreateShard();
        return Shard->Init().GetValueSync();
    }

    NCloud::NProto::TError Restart()
    {
        Shard->TearDown().Wait();
        Shard.reset();

        if (!Group->WriteLinks.empty()) {
            Group->LastLsn = Group->WriteLinks.back().Lsn;
        }

        return Start();
    }

    TCreateSessionInternalResponse Create(
        const TString& clientId,
        const TString& sessionId)
    {
        TCreateSessionInternalRequest request;
        request.MutableHeaders()->SetClientId(clientId);
        request.MutableHeaders()->SetSessionId(sessionId);
        return Shard->CreateSessionInternal(request).GetValueSync();
    }

    TCreateSessionInternalResponse Restore(
        const TString& clientId,
        const TString& sessionId)
    {
        TCreateSessionInternalRequest request;
        request.MutableHeaders()->SetClientId(clientId);
        request.MutableHeaders()->SetSessionId(sessionId);
        request.SetRestoreClientSession(true);
        return Shard->CreateSessionInternal(request).GetValueSync();
    }

    NCloud::NProto::TError Reset(
        const TString& clientId,
        const TString& sessionId)
    {
        TResetSessionRequest request;
        request.MutableHeaders()->SetClientId(clientId);
        request.MutableHeaders()->SetSessionId(sessionId);
        return Shard->ResetSession(request).GetValueSync().GetError();
    }

    NCloud::NProto::TError Destroy(
        const TString& clientId,
        const TString& sessionId)
    {
        TDestroySessionInternalRequest request;
        request.MutableHeaders()->SetClientId(clientId);
        request.MutableHeaders()->SetSessionId(sessionId);
        return Shard->DestroySessionInternal(request).GetValueSync().GetError();
    }

    TCreateHandleResponse CreateHandle(
        const TString& clientId,
        const TString& sessionId,
        const TString& name)
    {
        TCreateHandleRequest request;
        request.MutableHeaders()->SetClientId(clientId);
        request.MutableHeaders()->SetSessionId(sessionId);
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(name);
        request.SetMode(0644);
        request.SetFlags(
            ProtoFlag(TCreateHandleRequest::E_CREATE) |
            ProtoFlag(TCreateHandleRequest::E_WRITE));
        return Shard->CreateHandle(request).GetValueSync();
    }

    NCloud::NProto::TError DestroyHandle(
        const TString& clientId,
        const TString& sessionId,
        ui64 handle)
    {
        TDestroyHandleRequest request;
        request.MutableHeaders()->SetClientId(clientId);
        request.MutableHeaders()->SetSessionId(sessionId);
        request.SetHandle(handle);
        return Shard->DestroyHandle(request).GetValueSync().GetError();
    }

    TFileSystemShardStats Stats()
    {
        TFileSystemShardStats stats;
        auto error = Shard->CollectStats(&stats).GetValueSync();
        Y_ABORT_UNLESS(!HasError(error), "%s", FormatError(error).c_str());
        return stats;
    }
};

////////////////////////////////////////////////////////////////////////////////

TString TombstoneClientId()
{
    return TString(ClientIdCapacity - 1, 1);
}

ui64 HomeSlotNo(TStringBuf clientId, ui64 slotCount)
{
    return CityHash64(clientId.data(), clientId.size()) % slotCount;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TEST(HashTableIndexShardSessionsTest, CreatesResetsAndDestroysSessions)
{
    silk::Logger::setLevel(silk::LogLevel::DEBUG);

    TShardFixture fx;
    auto error = fx.Start();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    //
    // All the pages of the table except its format page hold slots.
    //

    const ui64 slotPageCount =
        TSessionTable::CalcRequiredPageCount(SessionsPerGroup, PageSize) - 1;
    EXPECT_EQ(
        slotPageCount * (PageSize / SessionSlotSize),
        fx.Stats().TotalSessionCount);
    EXPECT_EQ(0U, fx.Stats().UsedSessionCount);

    auto response = fx.Create("client1", "session1");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    EXPECT_EQ("session1", response.GetSessionId());

    response = fx.Create("client2", "session2");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    EXPECT_EQ("session2", response.GetSessionId());
    EXPECT_EQ(2U, fx.Stats().UsedSessionCount);

    //
    // Each successful request is exactly one log record, and the records form
    // an unbroken chain.
    //

    const ui64 linksBefore = fx.Group->WriteLinks.size();

    error = fx.Reset("client1", "session1");
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    error = fx.Destroy("client1", "session1");
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    EXPECT_EQ(1U, fx.Stats().UsedSessionCount);

    const auto& links = fx.Group->WriteLinks;
    ASSERT_EQ(linksBefore + 2, links.size());
    EXPECT_EQ(links[links.size() - 2].Lsn, links.back().PrevLsn);

    //
    // The destroyed session is gone; the other one is untouched.
    //

    error = fx.Destroy("client1", "session1");
    EXPECT_EQ(S_ALREADY, error.GetCode()) << FormatError(error);
    error = fx.Reset("client1", "session1");
    EXPECT_EQ(E_FS_INVALID_SESSION, error.GetCode()) << FormatError(error);
    EXPECT_EQ(linksBefore + 2, links.size());

    error = fx.Reset("client2", "session2");
    EXPECT_EQ(S_OK, error.GetCode()) << FormatError(error);
}

TEST(HashTableIndexShardSessionsTest, RecreatingSessionDoesNotDuplicateIt)
{
    TShardFixture fx;
    auto error = fx.Start();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    for (ui32 i = 0; i < 3; ++i) {
        auto response = fx.Create("client", "session");
        ASSERT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        EXPECT_EQ("session", response.GetSessionId());
    }

    EXPECT_EQ(1U, fx.Stats().UsedSessionCount);

    error = fx.Destroy("client", "session");
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    EXPECT_EQ(0U, fx.Stats().UsedSessionCount);
    error = fx.Destroy("client", "session");
    EXPECT_EQ(S_ALREADY, error.GetCode()) << FormatError(error);
}

TEST(HashTableIndexShardSessionsTest, ReportsLastSessionKey)
{
    TShardFixture fx;
    auto error = fx.Start();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    for (ui32 i = 1; i <= 3; ++i) {
        auto response = fx.Create("client" + ToString(i), "session");
        ASSERT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        EXPECT_EQ(i, fx.Stats().LastSessionKey);
    }

    //
    // Recovering an existing session doesn't allocate a key, a failed create
    // doesn't leak one, and a client coming back after destroy gets a new one.
    //

    auto response = fx.Create("client1", "session");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    EXPECT_EQ(3U, fx.Stats().LastSessionKey);

    fx.Group->WriteError.Set(MakeError(E_REJECTED), 1 /* ttl */);
    response = fx.Create("client4", "session");
    ASSERT_EQ(E_REJECTED, response.GetError().GetCode())
        << FormatError(response.GetError());
    EXPECT_EQ(3U, fx.Stats().LastSessionKey);

    error = fx.Destroy("client1", "session");
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    response = fx.Create("client1", "session");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    EXPECT_EQ(4U, fx.Stats().LastSessionKey);

    //
    // The counter is persistent: keys are not reused after a restart.
    //

    error = fx.Restart();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    response = fx.Create("client5", "session");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    EXPECT_EQ(5U, fx.Stats().LastSessionKey);
}

TEST(HashTableIndexShardSessionsTest, ValidatesIds)
{
    TShardFixture fx;
    auto error = fx.Start();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    const TString maxClientId(ClientIdCapacity - 1, 'c');
    const TString maxSessionId(SessionIdCapacity - 1, 's');
    const TString longClientId(ClientIdCapacity, 'c');
    const TString longSessionId(SessionIdCapacity, 's');

    struct TCase
    {
        TString ClientId;
        TString SessionId;
    };

    const TVector<TCase> invalid = {
        {"", "session"},
        {"client", ""},
        {"", ""},
        {longClientId, "session"},
        {"client", longSessionId},
        {longClientId, longSessionId},
        {TString(10_KB, 'c'), "session"},
        {TString("client\0", 7), "session"},
        {"client", TString("session\0", 8)},
        {TString(ClientIdCapacity - 1, 1), "session"},
    };

    const ui64 linksBefore = fx.Group->WriteLinks.size();
    for (const auto& c: invalid) {
        const TString what = TStringBuilder() << "client id of "
            << c.ClientId.size() << " bytes, session id of "
            << c.SessionId.size() << " bytes";

        auto response = fx.Create(c.ClientId, c.SessionId);
        EXPECT_EQ(E_ARGUMENT, response.GetError().GetCode()) << what;

        error = fx.Reset(c.ClientId, c.SessionId);
        EXPECT_EQ(E_ARGUMENT, error.GetCode()) << what;

        error = fx.Destroy(c.ClientId, c.SessionId);
        EXPECT_EQ(E_ARGUMENT, error.GetCode()) << what;
    }

    //
    // Rejected requests write nothing.
    //

    EXPECT_EQ(linksBefore, fx.Group->WriteLinks.size());
    EXPECT_EQ(0U, fx.Stats().UsedSessionCount);

    //
    // The longest valid ids are stored without truncation, and the shorter
    // client id is a different client.
    //

    auto response = fx.Create(maxClientId, maxSessionId);
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    EXPECT_EQ(maxSessionId, response.GetSessionId());

    response = fx.Create(maxClientId.substr(1), "other");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    EXPECT_EQ("other", response.GetSessionId());
    EXPECT_EQ(2U, fx.Stats().UsedSessionCount);

    error = fx.Reset(maxClientId, maxSessionId);
    EXPECT_EQ(S_OK, error.GetCode()) << FormatError(error);
    error = fx.Destroy(maxClientId, maxSessionId);
    EXPECT_EQ(S_OK, error.GetCode()) << FormatError(error);
    EXPECT_EQ(1U, fx.Stats().UsedSessionCount);
}

TEST(HashTableIndexShardSessionsTest, RejectsIdsWithEmbeddedNul)
{
    TShardFixture fx;
    auto error = fx.Start();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    //
    // The ids are stored as C strings, so an id with a NUL inside can't be
    // stored as is: it must be rejected rather than silently truncated.
    //

    const TString clientWithNul("a\0b", 3);
    const TString sessionWithNul("s\0t", 3);

    auto response = fx.Create(clientWithNul, "session");
    EXPECT_EQ(E_ARGUMENT, response.GetError().GetCode())
        << FormatError(response.GetError());

    response = fx.Create("client", sessionWithNul);
    EXPECT_EQ(E_ARGUMENT, response.GetError().GetCode())
        << "session id returned: " << response.GetSessionId().Quote();

    //
    // A truncated id must not reach the session of another client: "a\0b"
    // is not "a".
    //

    response = fx.Create("a", "session-of-a");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());

    error = fx.Destroy(clientWithNul, "session-of-a");
    EXPECT_EQ(E_ARGUMENT, error.GetCode()) << FormatError(error);
    error = fx.Reset(clientWithNul, "session-of-a");
    EXPECT_EQ(E_ARGUMENT, error.GetCode()) << FormatError(error);
    response = fx.Create(clientWithNul, "session-of-a");
    EXPECT_EQ(E_ARGUMENT, response.GetError().GetCode())
        << FormatError(response.GetError());

    error = fx.Reset("a", "session-of-a");
    EXPECT_EQ(S_OK, error.GetCode())
        << "the session of client \"a\" was destroyed by client \"a\\0b\": "
        << FormatError(error);
}

TEST(HashTableIndexShardSessionsTest, AdoptsNewSessionIdOfKnownClient)
{
    TShardFixture fx;
    auto error = fx.Start();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    auto response = fx.Create("client", "old-session");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());

    //
    // The main tablet creates the session in the shards with the session id
    // it has, and never asks the shard to restore by client id. A client which
    // has got a new session must get it in the shard as well.
    //

    response = fx.Create("client", "new-session");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    EXPECT_EQ("new-session", response.GetSessionId());
    EXPECT_EQ(1U, fx.Stats().UsedSessionCount);

    //
    // A late destroy of the old session must not take the new one with it.
    //

    error = fx.Destroy("client", "old-session");
    EXPECT_EQ(S_ALREADY, error.GetCode()) << FormatError(error);
    error = fx.Reset("client", "old-session");
    EXPECT_EQ(E_FS_INVALID_SESSION, error.GetCode()) << FormatError(error);

    error = fx.Reset("client", "new-session");
    EXPECT_EQ(S_OK, error.GetCode()) << FormatError(error);
    EXPECT_EQ(1U, fx.Stats().UsedSessionCount);

    //
    // The replacement is persistent.
    //

    error = fx.Restart();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    error = fx.Reset("client", "new-session");
    EXPECT_EQ(S_OK, error.GetCode()) << FormatError(error);
    error = fx.Reset("client", "old-session");
    EXPECT_EQ(E_FS_INVALID_SESSION, error.GetCode()) << FormatError(error);

    error = fx.Destroy("client", "new-session");
    EXPECT_EQ(S_OK, error.GetCode()) << FormatError(error);
    EXPECT_EQ(0U, fx.Stats().UsedSessionCount);
}

TEST(HashTableIndexShardSessionsTest, FailedReplacementKeepsOldSession)
{
    TShardFixture fx;
    auto error = fx.Start();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    auto response = fx.Create("client", "old-session");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());

    fx.Group->WriteError.Set(MakeError(E_REJECTED), 1 /* ttl */);
    response = fx.Create("client", "new-session");
    ASSERT_EQ(E_REJECTED, response.GetError().GetCode())
        << FormatError(response.GetError());

    error = fx.Reset("client", "old-session");
    EXPECT_EQ(S_OK, error.GetCode()) << FormatError(error);
    error = fx.Reset("client", "new-session");
    EXPECT_EQ(E_FS_INVALID_SESSION, error.GetCode()) << FormatError(error);
    EXPECT_EQ(1U, fx.Stats().UsedSessionCount);

    response = fx.Create("client", "new-session");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    EXPECT_EQ("new-session", response.GetSessionId());
    EXPECT_EQ(1U, fx.Stats().UsedSessionCount);
}

TEST(HashTableIndexShardSessionsTest, IgnoresDestroyOfAnotherSessionOfClient)
{
    TShardFixture fx;
    auto error = fx.Start();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    auto response = fx.Create("client", "session");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());

    //
    // The tablet looks a session up by its id: a destroy with an unknown
    // session id is a no-op there. The shard must not destroy the session of
    // the client because the client ids match.
    //

    const ui64 linksBefore = fx.Group->WriteLinks.size();
    error = fx.Destroy("client", "stale-session");
    EXPECT_EQ(S_ALREADY, error.GetCode()) << FormatError(error);
    EXPECT_EQ(1U, fx.Stats().UsedSessionCount)
        << "the session was destroyed by a request for another session";
    EXPECT_EQ(linksBefore, fx.Group->WriteLinks.size());

    error = fx.Reset("client", "session");
    EXPECT_EQ(S_OK, error.GetCode()) << FormatError(error);
}

TEST(HashTableIndexShardSessionsTest, DestroysOnlyHandlesOfItsSession)
{
    TShardFixture fx;
    auto error = fx.Start();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    for (const auto& [clientId, sessionId]: {
        std::pair{"client1", "session1"},
        std::pair{"client2", "session2"}})
    {
        auto response = fx.Create(clientId, sessionId);
        ASSERT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    auto response = fx.CreateHandle("client1", "session1", "file");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    ui64 handle = response.GetHandle();

    //
    // Same as in the tablet: a request without a session is rejected, a
    // handle of another session is left intact.
    //

    error = fx.DestroyHandle("client3", "session3", handle);
    EXPECT_EQ(E_FS_INVALID_SESSION, error.GetCode()) << FormatError(error);
    error = fx.DestroyHandle("client2", "session2", handle);
    EXPECT_EQ(S_FALSE, error.GetCode()) << FormatError(error);
    EXPECT_EQ(1U, fx.Stats().UsedHandleCount);

    error = fx.DestroyHandle("client1", "session1", handle);
    EXPECT_EQ(S_OK, error.GetCode()) << FormatError(error);
    EXPECT_EQ(0U, fx.Stats().UsedHandleCount);

    //
    // A retry of the request: nothing to destroy, nothing is written.
    //

    const ui64 linksBefore = fx.Group->WriteLinks.size();
    error = fx.DestroyHandle("client1", "session1", handle);
    EXPECT_EQ(S_FALSE, error.GetCode()) << FormatError(error);
    EXPECT_EQ(linksBefore, fx.Group->WriteLinks.size());

    //
    // A handle of a previous generation of the session is destroyed.
    //

    response = fx.CreateHandle("client1", "session1", "file");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    handle = response.GetHandle();

    error = fx.Reset("client1", "session1");
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    error = fx.DestroyHandle("client1", "session1", handle);
    EXPECT_EQ(S_OK, error.GetCode()) << FormatError(error);
    EXPECT_EQ(0U, fx.Stats().UsedHandleCount);
}

TEST(HashTableIndexShardSessionsTest, RejectsResetOfAnotherSessionOfClient)
{
    TShardFixture fx;
    auto error = fx.Start();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    auto response = fx.Create("client", "session");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());

    const ui64 linksBefore = fx.Group->WriteLinks.size();

    error = fx.Reset("client", "stale-session");
    EXPECT_EQ(E_FS_INVALID_SESSION, error.GetCode()) << FormatError(error);
    EXPECT_EQ(linksBefore, fx.Group->WriteLinks.size());

    error = fx.Reset("client", "session");
    EXPECT_EQ(S_OK, error.GetCode()) << FormatError(error);
}

TEST(HashTableIndexShardSessionsTest, RejectsTombstoneClientId)
{
    TShardFixture fx;
    auto error = fx.Start();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    //
    // The session table marks deleted slots with a slot whose client id is
    // 255 bytes equal to 1. Putting a tombstone into the home slot of that id
    // so that a lookup by it would reach the tombstone: two clients with that
    // home slot, the first one is destroyed while the second one occupies the
    // next slot.
    //

    const ui64 slotCount = fx.Stats().TotalSessionCount;
    const TString tombstoneId = TombstoneClientId();
    const ui64 homeSlotNo = HomeSlotNo(tombstoneId, slotCount);

    TVector<TString> ids;
    for (ui64 i = 0; ids.size() < 2; ++i) {
        TString id = "client-" + ToString(i);
        if (HomeSlotNo(id, slotCount) == homeSlotNo) {
            ids.push_back(std::move(id));
        }
    }

    for (const auto& id: ids) {
        auto response = fx.Create(id, "session-" + id);
        ASSERT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    error = fx.Destroy(ids[0], "session-" + ids[0]);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    ASSERT_EQ(1U, fx.Stats().UsedSessionCount);

    //
    // Every request for the tombstone id is rejected and writes nothing.
    //

    const ui64 linksBefore = fx.Group->WriteLinks.size();

    auto response = fx.Create(tombstoneId, "session");
    EXPECT_EQ(E_ARGUMENT, response.GetError().GetCode())
        << "session id returned: " << response.GetSessionId().Quote();

    error = fx.Reset(tombstoneId, "session");
    EXPECT_EQ(E_ARGUMENT, error.GetCode()) << FormatError(error);

    error = fx.Destroy(tombstoneId, "session");
    EXPECT_EQ(E_ARGUMENT, error.GetCode()) << FormatError(error);

    EXPECT_EQ(linksBefore, fx.Group->WriteLinks.size());

    //
    // The client behind the tombstone is still reachable.
    //

    error = fx.Reset(ids[1], "session-" + ids[1]);
    EXPECT_EQ(S_OK, error.GetCode()) << FormatError(error);
    EXPECT_EQ(1U, fx.Stats().UsedSessionCount);
}

TEST(HashTableIndexShardSessionsTest, FailedWritesLeaveNoTrace)
{
    TShardFixture fx;
    auto error = fx.Start();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    //
    // Create of a new session.
    //

    fx.Group->WriteError.Set(MakeError(E_REJECTED), 1 /* ttl */);
    auto response = fx.Create("client", "session");
    ASSERT_EQ(E_REJECTED, response.GetError().GetCode())
        << FormatError(response.GetError());
    EXPECT_EQ(0U, fx.Stats().UsedSessionCount);
    error = fx.Destroy("client", "session");
    EXPECT_EQ(S_ALREADY, error.GetCode()) << FormatError(error);

    response = fx.Create("client", "session");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());

    //
    // Destroy and reset of an existing session.
    //

    fx.Group->WriteError.Set(MakeError(E_REJECTED), 1 /* ttl */);
    error = fx.Destroy("client", "session");
    ASSERT_EQ(E_REJECTED, error.GetCode()) << FormatError(error);
    EXPECT_EQ(1U, fx.Stats().UsedSessionCount);

    fx.Group->WriteError.Set(MakeError(E_REJECTED), 1 /* ttl */);
    error = fx.Reset("client", "session");
    ASSERT_EQ(E_REJECTED, error.GetCode()) << FormatError(error);

    //
    // Recovery of an existing session.
    //

    fx.Group->WriteError.Set(MakeError(E_REJECTED), 1 /* ttl */);
    response = fx.Create("client", "session");
    ASSERT_EQ(E_REJECTED, response.GetError().GetCode())
        << FormatError(response.GetError());

    error = fx.Reset("client", "session");
    EXPECT_EQ(S_OK, error.GetCode()) << FormatError(error);

    //
    // The state survives a restart as is.
    //

    error = fx.Restart();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    EXPECT_EQ(1U, fx.Stats().UsedSessionCount);
    error = fx.Destroy("client", "session");
    EXPECT_EQ(S_OK, error.GetCode()) << FormatError(error);
    EXPECT_EQ(0U, fx.Stats().UsedSessionCount);
}

TEST(HashTableIndexShardSessionsTest, FailedReadsLeaveNoTrace)
{
    TShardFixture fx;
    auto error = fx.Start();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    auto response = fx.Create("client", "session");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());

    //
    // A restart drops the page cache, so the requests have to read the
    // session table and the superblock from the group.
    //

    error = fx.Restart();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    const ui64 linksBefore = fx.Group->WriteLinks.size();

    fx.Group->ReadError.Set(MakeError(E_REJECTED), 1 /* ttl */);
    response = fx.Create("client2", "session");
    EXPECT_EQ(E_REJECTED, response.GetError().GetCode())
        << FormatError(response.GetError());

    fx.Group->ReadError.Set(MakeError(E_REJECTED), 1 /* ttl */);
    error = fx.Destroy("client", "session");
    EXPECT_EQ(E_REJECTED, error.GetCode()) << FormatError(error);

    EXPECT_EQ(linksBefore, fx.Group->WriteLinks.size());
    EXPECT_EQ(1U, fx.Stats().UsedSessionCount);

    response = fx.Create("client2", "session");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    error = fx.Destroy("client", "session");
    EXPECT_EQ(S_OK, error.GetCode()) << FormatError(error);
    EXPECT_EQ(1U, fx.Stats().UsedSessionCount);
}

TEST(HashTableIndexShardSessionsTest, SessionsSurviveRestart)
{
    TShardFixture fx;
    auto error = fx.Start();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    for (ui32 i = 1; i <= 3; ++i) {
        auto response =
            fx.Create("client" + ToString(i), "session" + ToString(i));
        ASSERT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    error = fx.Destroy("client2", "session2");
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    error = fx.Reset("client1", "session1");
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    error = fx.Restart();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    EXPECT_EQ(2U, fx.Stats().UsedSessionCount);
    error = fx.Reset("client1", "session1");
    EXPECT_EQ(S_OK, error.GetCode()) << FormatError(error);
    error = fx.Reset("client3", "session3");
    EXPECT_EQ(S_OK, error.GetCode()) << FormatError(error);
    error = fx.Destroy("client2", "session2");
    EXPECT_EQ(S_ALREADY, error.GetCode()) << FormatError(error);

    auto response = fx.Create("client3", "session3");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    EXPECT_EQ("session3", response.GetSessionId());

    response = fx.Create("client2", "session2");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    EXPECT_EQ(3U, fx.Stats().UsedSessionCount);
}

TEST(HashTableIndexShardSessionsTest, ReportsOutOfSpaceWhenFull)
{
    silk::Logger::setLevel(silk::LogLevel::INFO);

    TShardFixture fx;
    auto error = fx.Start();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    const ui64 slotCount = fx.Stats().TotalSessionCount;
    ASSERT_EQ(256U, slotCount);
    for (ui64 i = 0; i < slotCount; ++i) {
        auto response = fx.Create("client" + ToString(i), "session");
        ASSERT_EQ(S_OK, response.GetError().GetCode())
            << i << " " << FormatError(response.GetError());
    }

    EXPECT_EQ(slotCount, fx.Stats().UsedSessionCount);

    const ui64 linksBefore = fx.Group->WriteLinks.size();
    auto response = fx.Create("extra", "session");
    EXPECT_EQ(E_FS_OUT_OF_SPACE, response.GetError().GetCode())
        << FormatError(response.GetError());
    EXPECT_EQ(linksBefore, fx.Group->WriteLinks.size());

    //
    // Requests for the missing client terminate and do nothing.
    //

    error = fx.Reset("extra", "session");
    EXPECT_EQ(E_FS_INVALID_SESSION, error.GetCode()) << FormatError(error);
    error = fx.Destroy("extra", "session");
    EXPECT_EQ(S_ALREADY, error.GetCode()) << FormatError(error);

    //
    // Existing sessions can still be recovered in a full table, and a freed
    // slot can be taken by a new session.
    //

    response = fx.Create("client0", "session");
    EXPECT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());

    error = fx.Destroy("client42", "session");
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    response = fx.Create("extra", "session");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    EXPECT_EQ(slotCount, fx.Stats().UsedSessionCount);
}

TEST(HashTableIndexShardSessionsTest, RejectsRequestsBeforeInit)
{
    TShardFixture fx;
    fx.CreateShard();

    auto response = fx.Create("client", "session");
    EXPECT_EQ(E_REJECTED, response.GetError().GetCode())
        << FormatError(response.GetError());

    auto error = fx.Reset("client", "session");
    EXPECT_EQ(E_REJECTED, error.GetCode()) << FormatError(error);

    error = fx.Destroy("client", "session");
    EXPECT_EQ(E_REJECTED, error.GetCode()) << FormatError(error);

    EXPECT_TRUE(fx.Group->WriteLinks.empty());
}

TEST(HashTableIndexShardSessionsTest, RestoresSessionOfClient)
{
    TShardFixture fx;
    auto error = fx.Start();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    auto response = fx.Create("client", "session");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    const ui64 sessionKey = fx.Stats().LastSessionKey;

    //
    // A restore returns the session the client has, whatever session id the
    // request carries, and neither replaces it nor allocates a new key.
    //

    for (const TString& sessionId: {
        TString(),
        TString("session"),
        TString("other-session")})
    {
        response = fx.Restore("client", sessionId);
        ASSERT_EQ(S_OK, response.GetError().GetCode())
            << sessionId.Quote() << " " << FormatError(response.GetError());
        EXPECT_EQ("session", response.GetSessionId()) << sessionId.Quote();
    }

    EXPECT_EQ(sessionKey, fx.Stats().LastSessionKey);
    EXPECT_EQ(1U, fx.Stats().UsedSessionCount);

    error = fx.Reset("client", "session");
    EXPECT_EQ(S_OK, error.GetCode()) << FormatError(error);
    error = fx.Reset("client", "other-session");
    EXPECT_EQ(E_FS_INVALID_SESSION, error.GetCode()) << FormatError(error);

    //
    // The session survives a restart and is restored after it as well.
    //

    error = fx.Restart();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    response = fx.Restore("client", "");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    EXPECT_EQ("session", response.GetSessionId());
    EXPECT_EQ(sessionKey, fx.Stats().LastSessionKey);
}

TEST(HashTableIndexShardSessionsTest, RestoreCreatesSessionForNewClient)
{
    TShardFixture fx;
    auto error = fx.Start();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    //
    // There's nothing to restore and no session id to create a session with.
    //

    const ui64 linksBefore = fx.Group->WriteLinks.size();
    auto response = fx.Restore("client", "");
    EXPECT_EQ(E_ARGUMENT, response.GetError().GetCode())
        << FormatError(response.GetError());
    EXPECT_EQ(linksBefore, fx.Group->WriteLinks.size());
    EXPECT_EQ(0U, fx.Stats().UsedSessionCount);
    EXPECT_EQ(0U, fx.Stats().LastSessionKey);

    //
    // With a session id the session is created.
    //

    response = fx.Restore("client", "session");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    EXPECT_EQ("session", response.GetSessionId());
    EXPECT_EQ(1U, fx.Stats().UsedSessionCount);
    EXPECT_EQ(1U, fx.Stats().LastSessionKey);

    error = fx.Reset("client", "session");
    EXPECT_EQ(S_OK, error.GetCode()) << FormatError(error);
}

TEST(HashTableIndexShardSessionsTest, ValidatesIdsOfRestore)
{
    TShardFixture fx;
    auto error = fx.Start();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    auto response = fx.Create("client", "session");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());

    //
    // Only an empty session id is allowed in a restore; an invalid non-empty
    // one is rejected even if the client has a session.
    //

    struct TCase
    {
        TString ClientId;
        TString SessionId;
    };

    const TVector<TCase> invalid = {
        {"", ""},
        {"", "session"},
        {TString("client\0", 7), ""},
        {TString(ClientIdCapacity - 1, 1), ""},
        {TString(ClientIdCapacity, 'c'), ""},
        {"client", TString("session\0", 8)},
        {"client", TString(SessionIdCapacity, 's')},
    };

    const ui64 linksBefore = fx.Group->WriteLinks.size();
    for (const auto& c: invalid) {
        response = fx.Restore(c.ClientId, c.SessionId);
        EXPECT_EQ(E_ARGUMENT, response.GetError().GetCode())
            << c.ClientId.Quote() << " " << c.SessionId.Quote() << " "
            << FormatError(response.GetError());
    }

    EXPECT_EQ(linksBefore, fx.Group->WriteLinks.size());
    EXPECT_EQ(1U, fx.Stats().UsedSessionCount);
}
