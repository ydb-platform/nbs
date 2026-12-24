#include <cloud/fastshard/libs/filesystem/impl/model/session_table.h>

#include <cloud/storage/core/libs/common/error.h>

#include <util/digest/city.h>
#include <util/string/cast.h>

#include <gtest/gtest.h>

using namespace NCloud;
using namespace NFileStore;
using namespace NCloud::NFastShard;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr size_t PageSize = 4_KB;
constexpr ui64 FirstPageNo = 10;
constexpr ui64 SessionCount = 10'000;

////////////////////////////////////////////////////////////////////////////////

TSessionTableSlot MakeSlot(
    const TString& clientId,
    const TString& sessionId,
    ui64 sessionKey,
    ui64 generation)
{
    Y_ABORT_UNLESS(clientId.size() < ClientIdCapacity);
    Y_ABORT_UNLESS(sessionId.size() < SessionIdCapacity);

    TSessionTableSlot slot{};
    memcpy(slot.ClientId, clientId.data(), clientId.size());
    memcpy(slot.SessionId, sessionId.data(), sessionId.size());
    slot.SessionKey = sessionKey;
    slot.RestoreTs = TInstant::MicroSeconds(1000 + sessionKey);
    slot.Generation = generation;
    return slot;
}

TString TombstoneClientId()
{
    return TString(ClientIdCapacity - 1, 1);
}

ui64 HomeSlotNo(TStringBuf clientId, ui64 slotCount)
{
    return CityHash64(clientId.data(), clientId.size()) % slotCount;
}

//
// Generates client ids which hash to the given slot. This lets the tests build
// probe chains without relying on luck.
//

TVector<TString> FindCollidingClientIds(
    ui64 homeSlotNo,
    ui64 slotCount,
    ui32 count,
    const TString& prefix)
{
    TVector<TString> ids;
    for (ui64 i = 0; ids.size() < count; ++i) {
        TString id = prefix + ToString(i);
        if (HomeSlotNo(id, slotCount) == homeSlotNo) {
            ids.push_back(std::move(id));
        }
    }

    return ids;
}

////////////////////////////////////////////////////////////////////////////////

struct TFixture
{
    IPageStorePtr PageStore = CreateMemPageStore({
        .PageSize = PageSize,
        .PinnedPageCount = 0,
        .MaxCachedPageCount = 16384,
    });
    TSessionTable Table;

    TFixture()
    {
        Table.Init(SessionCount, FirstPageNo, PageStore);
    }

    template <typename F>
    NCloud::NProto::TError Write(F f)
    {
        TWriteContext writeContext;
        writeContext.Lsn = PageStore->AllocateLsn();
        auto error = f(writeContext);
        PageStore->CommitPages(writeContext.Lsn, CollectPages(writeContext));
        return error;
    }

    template <typename F>
    NCloud::NProto::TError WriteAndRollback(F f)
    {
        TWriteContext writeContext;
        writeContext.Lsn = PageStore->AllocateLsn();
        auto error = f(writeContext);
        PageStore->RollbackPages(writeContext.Lsn, CollectPages(writeContext));
        return error;
    }

    NCloud::NProto::TError Put(const TSessionTableSlot& slot)
    {
        return Write(
            [&](TWriteContext& wc) { return Table.Put(slot, wc); });
    }

    NCloud::NProto::TError Delete(const TString& clientId)
    {
        return Write(
            [&](TWriteContext& wc) { return Table.Delete(clientId, wc); });
    }

    NCloud::NProto::TError Lookup(
        const TString& clientId,
        const TString& sessionId,
        TSessionTableSlot* slot = nullptr)
    {
        TSessionTableSlot tmp{};
        return Table.GetForLookup(clientId, sessionId, slot ? slot : &tmp);
    }

    TFileSystemShardStats Stats()
    {
        TFileSystemShardStats stats;
        auto error = Table.CollectStats(&stats);
        Y_ABORT_UNLESS(!HasError(error), "%s", FormatError(error).c_str());
        return stats;
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TEST(SessionTableTest, PutsGetsUpdatesAndDeletes)
{
    TFixture fx;

    ASSERT_EQ(E_FS_NOENT, fx.Lookup("client", "session").GetCode());

    auto error = fx.Put(MakeSlot("client", "session", 7, 1));
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    TSessionTableSlot slot{};
    error = fx.Lookup("client", "session", &slot);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    EXPECT_STREQ("client", slot.ClientId);
    EXPECT_STREQ("session", slot.SessionId);
    EXPECT_EQ(7U, slot.SessionKey);
    EXPECT_EQ(TInstant::MicroSeconds(1007), slot.RestoreTs);
    EXPECT_EQ(1U, slot.Generation);

    //
    // Putting the same client again must not create a second slot even if
    // everything except the client id differs.
    //

    error = fx.Put(MakeSlot("client", "other-session", 8, 5));
    EXPECT_EQ(E_FS_EXIST, error.GetCode()) << FormatError(error);

    //
    // Updating the slot found by GetForUpdate.
    //

    error = fx.Write(
        [&](TWriteContext& wc)
        {
            TSessionTableSlot s{};
            ui64 slotNo = 0;
            auto e = fx.Table.GetForUpdate(
                "client",
                "session",
                wc,
                &s,
                &slotNo);
            if (HasError(e)) {
                return e;
            }

            s.Generation = 2;
            s.RestoreTs = TInstant::MicroSeconds(5000);
            return fx.Table.Update(s, slotNo, wc);
        });
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    error = fx.Lookup("client", "session", &slot);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    EXPECT_STREQ("session", slot.SessionId);
    EXPECT_EQ(7U, slot.SessionKey);
    EXPECT_EQ(TInstant::MicroSeconds(5000), slot.RestoreTs);
    EXPECT_EQ(2U, slot.Generation);

    error = fx.Delete("client");
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    EXPECT_EQ(E_FS_NOENT, fx.Lookup("client", "session").GetCode());

    error = fx.Delete("client");
    EXPECT_EQ(E_FS_NOENT, error.GetCode()) << FormatError(error);

    //
    // A deleted client can come back.
    //

    error = fx.Put(MakeSlot("client", "session2", 9, 1));
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    error = fx.Lookup("client", "session2", &slot);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    EXPECT_STREQ("session2", slot.SessionId);
    EXPECT_EQ(9U, slot.SessionKey);
}

TEST(SessionTableTest, KeysByClientIdOnly)
{
    TFixture fx;

    //
    // Prefixes of each other and the same session id for different clients.
    //

    const TVector<TString> clients = {"c", "c1", "c12", "c123"};
    for (ui32 i = 0; i < clients.size(); ++i) {
        auto error = fx.Put(MakeSlot(clients[i], "same-session", i + 1, 1));
        ASSERT_EQ(S_OK, error.GetCode()) << clients[i] << FormatError(error);
    }

    for (ui32 i = 0; i < clients.size(); ++i) {
        TSessionTableSlot slot{};
        auto error = fx.Lookup(clients[i], "same-session", &slot);
        ASSERT_EQ(S_OK, error.GetCode()) << clients[i] << FormatError(error);
        EXPECT_STREQ(clients[i].c_str(), slot.ClientId);
        EXPECT_EQ(i + 1, slot.SessionKey);
    }

    EXPECT_EQ(E_FS_NOENT, fx.Lookup("c1234", "same-session").GetCode());
    EXPECT_EQ(E_FS_NOENT, fx.Lookup("same-session", "same-session").GetCode());

    auto error = fx.Delete("c12");
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    EXPECT_EQ(E_FS_NOENT, fx.Lookup("c12", "same-session").GetCode());
    EXPECT_EQ(S_OK, fx.Lookup("c1", "same-session").GetCode());
    EXPECT_EQ(S_OK, fx.Lookup("c123", "same-session").GetCode());
    EXPECT_EQ(3U, fx.Stats().UsedSessionCount);
}

TEST(SessionTableTest, KeepsMaxLengthIdsIntact)
{
    TFixture fx;

    const TString clientId(ClientIdCapacity - 1, 'c');
    const TString sessionId(SessionIdCapacity - 1, 's');

    auto error = fx.Put(MakeSlot(clientId, sessionId, 1, 1));
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    TSessionTableSlot slot{};
    error = fx.Lookup(clientId, sessionId, &slot);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    EXPECT_EQ(clientId, TString(slot.ClientId));
    EXPECT_EQ(sessionId, TString(slot.SessionId));

    //
    // One char shorter is a different client.
    //

    EXPECT_EQ(
        E_FS_NOENT,
        fx.Lookup(TString(ClientIdCapacity - 2, 'c'), sessionId).GetCode());
}

TEST(SessionTableTest, RejectsIdsWithEmbeddedNul)
{
    TFixture fx;

    auto error = fx.Put(MakeSlot("a", "session", 1, 1));
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    //
    // The ids are stored as C strings, so "a\0b" would be looked up as "a".
    // The table must reject such ids instead of reaching the session of "a".
    //

    const TString withNul("a\0b", 3);
    EXPECT_EQ(E_ARGUMENT, fx.Lookup(withNul, "session").GetCode());
    EXPECT_EQ(E_ARGUMENT, fx.Lookup("a", TString("session\0x", 9)).GetCode());
    EXPECT_EQ(E_ARGUMENT, fx.Delete(withNul).GetCode());

    error = fx.Write(
        [&](TWriteContext& wc)
        {
            TSessionTableSlot slot{};
            ui64 slotNo = 0;
            return fx.Table.GetForUpdate(
                withNul,
                "session",
                wc,
                &slot,
                &slotNo);
        });
    EXPECT_EQ(E_ARGUMENT, error.GetCode()) << FormatError(error);

    EXPECT_EQ(S_OK, fx.Lookup("a", "session").GetCode());
    EXPECT_EQ(1U, fx.Stats().UsedSessionCount);
}

TEST(SessionTableTest, RejectsTombstoneKey)
{
    TFixture fx;

    auto error = fx.Put(MakeSlot(TombstoneClientId(), "session", 1, 1));
    EXPECT_EQ(E_ARGUMENT, error.GetCode()) << FormatError(error);
    EXPECT_EQ(0U, fx.Stats().UsedSessionCount);
}

TEST(SessionTableTest, NeverReturnsTombstoneAsSession)
{
    TFixture fx;

    //
    // Building a tombstone in the home slot of the tombstone key: two clients
    // with that home slot, then the first one is deleted. The second one
    // occupies the next slot, so the first slot becomes a tombstone instead
    // of being cleared.
    //

    const ui64 slotCount = fx.Table.GetSlotCount();
    const TString tombstoneId = TombstoneClientId();
    const auto ids = FindCollidingClientIds(
        HomeSlotNo(tombstoneId, slotCount),
        slotCount,
        2,
        "client-");

    for (ui32 i = 0; i < ids.size(); ++i) {
        auto error = fx.Put(MakeSlot(ids[i], "session", i + 1, 1));
        ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    }

    auto error = fx.Delete(ids[0]);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    //
    // The tombstone id must be rejected for every operation rather than match
    // the tombstone.
    //

    TSessionTableSlot slot{};
    error = fx.Lookup(tombstoneId, "session", &slot);
    EXPECT_EQ(E_ARGUMENT, error.GetCode())
        << "a tombstone was returned as a session";

    error = fx.Write(
        [&](TWriteContext& wc)
        {
            ui64 slotNo = 0;
            return fx.Table.GetForUpdate(
                tombstoneId,
                "session",
                wc,
                &slot,
                &slotNo);
        });
    EXPECT_EQ(E_ARGUMENT, error.GetCode()) << FormatError(error);

    error = fx.Delete(tombstoneId);
    EXPECT_EQ(E_ARGUMENT, error.GetCode()) << FormatError(error);

    //
    // The probe chain must stay intact behind the tombstone.
    //

    error = fx.Lookup(ids[1], "session", &slot);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    EXPECT_EQ(2U, slot.SessionKey);
    EXPECT_EQ(1U, fx.Stats().UsedSessionCount);
}

TEST(SessionTableTest, FindsSessionsPastDeletedOnesInProbeChain)
{
    TFixture fx;

    const ui64 slotCount = fx.Table.GetSlotCount();
    const ui64 homeSlotNo = 12345 % slotCount;
    const auto ids = FindCollidingClientIds(homeSlotNo, slotCount, 5, "c");

    for (ui32 i = 0; i < ids.size(); ++i) {
        auto error = fx.Put(MakeSlot(ids[i], "s" + ToString(i), i + 1, 1));
        ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    }

    //
    // Deleting from the head and the middle of the chain.
    //

    for (ui32 i: {0, 2, 3}) {
        auto error = fx.Delete(ids[i]);
        ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    }

    for (ui32 i: {1, 4}) {
        TSessionTableSlot slot{};
        auto error = fx.Lookup(ids[i], "s" + ToString(i), &slot);
        ASSERT_EQ(S_OK, error.GetCode()) << ids[i] << FormatError(error);
        EXPECT_EQ(i + 1, slot.SessionKey);
    }

    for (ui32 i: {0, 2, 3}) {
        EXPECT_EQ(
            E_FS_NOENT,
            fx.Lookup(ids[i], "s" + ToString(i)).GetCode()) << ids[i];
    }

    //
    // A deleted client is put back into the freed slots, and a live one
    // still can't be duplicated even though a free slot comes before it.
    //

    auto error = fx.Put(MakeSlot(ids[3], "again", 100, 1));
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    error = fx.Put(MakeSlot(ids[4], "dup", 101, 1));
    EXPECT_EQ(E_FS_EXIST, error.GetCode()) << FormatError(error);

    TSessionTableSlot slot{};
    error = fx.Lookup(ids[3], "again", &slot);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    EXPECT_EQ(100U, slot.SessionKey);
    EXPECT_EQ(3U, fx.Stats().UsedSessionCount);
}

TEST(SessionTableTest, FillsUpAndRecovers)
{
    TFixture fx;

    const ui64 slotCount = fx.Table.GetSlotCount();
    ASSERT_EQ(slotCount, fx.Stats().TotalSessionCount);

    for (ui64 i = 0; i < slotCount; ++i) {
        auto error = fx.Put(MakeSlot("c" + ToString(i), "s", i + 1, 1));
        ASSERT_EQ(S_OK, error.GetCode()) << i << FormatError(error);
    }

    EXPECT_EQ(slotCount, fx.Stats().UsedSessionCount);

    auto error = fx.Put(MakeSlot("extra", "s", 0, 1));
    EXPECT_EQ(E_FS_OUT_OF_SPACE, error.GetCode()) << FormatError(error);

    //
    // Lookups of a missing client in a full table must terminate.
    //

    EXPECT_EQ(E_FS_NOENT, fx.Lookup("extra", "s").GetCode());
    EXPECT_EQ(E_FS_NOENT, fx.Delete("extra").GetCode());

    //
    // A live client still can't be duplicated in a full table.
    //

    error = fx.Put(MakeSlot("c0", "s", 0, 1));
    EXPECT_EQ(E_FS_EXIST, error.GetCode()) << FormatError(error);

    error = fx.Delete("c777");
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    error = fx.Put(MakeSlot("extra", "s", 0, 1));
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    for (ui64 i = 0; i < slotCount; ++i) {
        const TString id = "c" + ToString(i);
        EXPECT_EQ(i == 777 ? E_FS_NOENT : S_OK, fx.Lookup(id, "s").GetCode())
            << id;
    }
    EXPECT_EQ(S_OK, fx.Lookup("extra", "s").GetCode());
    EXPECT_EQ(slotCount, fx.Stats().UsedSessionCount);
}

TEST(SessionTableTest, ChurnDoesNotLoseOrExhaustSlots)
{
    TFixture fx;

    const ui64 slotCount = fx.Table.GetSlotCount();
    constexpr ui64 LiveCount = 4096;

    for (ui64 i = 0; i < LiveCount; ++i) {
        auto error = fx.Put(MakeSlot("live" + ToString(i), "s", i + 1, 1));
        ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    }

    //
    // Many more short-lived sessions than there are slots: if deleted slots
    // weren't reusable, the table would run out of space.
    //

    for (ui64 i = 0; i < 2 * slotCount; ++i) {
        const TString id = "tmp" + ToString(i);
        auto error = fx.Put(MakeSlot(id, "s", 0, 1));
        ASSERT_EQ(S_OK, error.GetCode()) << i << FormatError(error);
        error = fx.Delete(id);
        ASSERT_EQ(S_OK, error.GetCode()) << i << FormatError(error);
    }

    for (ui64 i = 0; i < LiveCount; ++i) {
        TSessionTableSlot slot{};
        auto error = fx.Lookup("live" + ToString(i), "s", &slot);
        ASSERT_EQ(S_OK, error.GetCode()) << i << FormatError(error);
        EXPECT_EQ(i + 1, slot.SessionKey);
    }

    EXPECT_EQ(LiveCount, fx.Stats().UsedSessionCount);
}

TEST(SessionTableTest, PersistsCommittedAndDropsRolledBackWrites)
{
    TFixture fx;

    auto error = fx.Put(MakeSlot("committed", "s1", 1, 1));
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    error = fx.WriteAndRollback(
        [&](TWriteContext& wc)
        {
            return fx.Table.Put(MakeSlot("rolled-back", "s2", 2, 1), wc);
        });
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    error = fx.WriteAndRollback(
        [&](TWriteContext& wc) { return fx.Table.Delete("committed", wc); });
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    EXPECT_EQ(S_OK, fx.Lookup("committed", "s1").GetCode());
    EXPECT_EQ(E_FS_NOENT, fx.Lookup("rolled-back", "s2").GetCode());

    //
    // A fresh table over the same page store sees the same state.
    //

    TSessionTable table2;
    table2.Init(SessionCount, FirstPageNo, fx.PageStore);

    TSessionTableSlot slot{};
    error = table2.GetForLookup("committed", "s1", &slot);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    EXPECT_STREQ("s1", slot.SessionId);
    EXPECT_EQ(1U, slot.SessionKey);
    EXPECT_EQ(
        E_FS_NOENT,
        table2.GetForLookup("rolled-back", "s2", &slot).GetCode());
}

TEST(SessionTableTest, ReportsSessionIdMismatch)
{
    TFixture fx;

    auto error = fx.Put(MakeSlot("client", "s1", 1, 3));
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    //
    // A lookup with another session id is an error, and it doesn't hand out
    // the stored session.
    //

    for (const TString& sessionId: {
        TString("s2"),
        TString("s"),
        TString("s12"),
        TString(SessionIdCapacity - 1, 's')})
    {
        TSessionTableSlot slot{};
        error = fx.Lookup("client", sessionId, &slot);
        EXPECT_EQ(E_FS_INVALID_SESSION, error.GetCode())
            << sessionId.Quote() << " " << FormatError(error);
        EXPECT_STREQ("", slot.ClientId) << sessionId.Quote();
        EXPECT_STREQ("", slot.SessionId) << sessionId.Quote();
        EXPECT_EQ(0U, slot.SessionKey) << sessionId.Quote();

        error = fx.Write(
            [&](TWriteContext& wc)
            {
                ui64 slotNo = 0;
                return fx.Table.GetForUpdate(
                    "client",
                    sessionId,
                    wc,
                    &slot,
                    &slotNo);
            });
        EXPECT_EQ(E_FS_INVALID_SESSION, error.GetCode())
            << sessionId.Quote() << " " << FormatError(error);
        EXPECT_STREQ("", slot.SessionId) << sessionId.Quote();
    }

    //
    // An invalid session id is rejected rather than compared: "s1\0x" would
    // match "s1" as a C string.
    //

    EXPECT_EQ(E_ARGUMENT, fx.Lookup("client", "").GetCode());
    EXPECT_EQ(E_ARGUMENT, fx.Lookup("client", TString("s1\0x", 4)).GetCode());

    //
    // A missing client is still E_FS_NOENT whatever the session id.
    //

    EXPECT_EQ(E_FS_NOENT, fx.Lookup("other", "s2").GetCode());
}

TEST(SessionTableTest, GetsSessionByClientIdForUpdate)
{
    TFixture fx;

    auto error = fx.Put(MakeSlot("client", "s1", 1, 3));
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    auto get = [&](const TString& clientId, TSessionTableSlot* slot)
    {
        return fx.Write(
            [&](TWriteContext& wc)
            {
                ui64 slotNo = 0;
                return fx.Table.GetByClientIdForUpdate(
                    clientId,
                    wc,
                    slot,
                    &slotNo);
            });
    };

    TSessionTableSlot slot{};
    error = get("client", &slot);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    EXPECT_STREQ("s1", slot.SessionId);
    EXPECT_EQ(1U, slot.SessionKey);
    EXPECT_EQ(3U, slot.Generation);

    EXPECT_EQ(E_FS_NOENT, get("other", &slot).GetCode());
    EXPECT_EQ(E_FS_NOENT, get("clien", &slot).GetCode());
    EXPECT_EQ(E_ARGUMENT, get("", &slot).GetCode());
    EXPECT_EQ(E_ARGUMENT, get(TString("client\0", 7), &slot).GetCode());
    EXPECT_EQ(E_ARGUMENT, get(TombstoneClientId(), &slot).GetCode());

    //
    // The slot found by the client id can be updated to a new session.
    //

    error = fx.Write(
        [&](TWriteContext& wc)
        {
            TSessionTableSlot s{};
            ui64 slotNo = 0;
            auto e = fx.Table.GetByClientIdForUpdate("client", wc, &s, &slotNo);
            if (HasError(e)) {
                return e;
            }

            memset(s.SessionId, 0, SessionIdCapacity);
            strcpy(s.SessionId, "s2");
            s.SessionKey = 2;
            s.Generation = 1;
            return fx.Table.Update(s, slotNo, wc);
        });
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    error = fx.Lookup("client", "s2", &slot);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    EXPECT_EQ(2U, slot.SessionKey);
    EXPECT_EQ(1U, slot.Generation);
    EXPECT_EQ(E_FS_INVALID_SESSION, fx.Lookup("client", "s1").GetCode());
    EXPECT_EQ(1U, fx.Stats().UsedSessionCount);
}

TEST(SessionTableTest, ValidatesIds)
{
    const TString tombstoneId = TombstoneClientId();
    TString almostTombstoneId = tombstoneId;
    almostTombstoneId.back() = 2;

    struct TCase
    {
        TString ClientId;
        TString SessionId;
        ui32 Code;
    };

    const TVector<TCase> cases = {
        {"client", "session", S_OK},
        {TString(ClientIdCapacity - 1, 'c'), "session", S_OK},
        {"client2", TString(SessionIdCapacity - 1, 's'), S_OK},
        {almostTombstoneId, "session", S_OK},
        {tombstoneId.substr(1), "session", S_OK},
        {tombstoneId + "x", "session", E_ARGUMENT},
        {tombstoneId, "session", E_ARGUMENT},
        {"", "session", E_ARGUMENT},
        {"client", "", E_ARGUMENT},
        {TString(ClientIdCapacity, 'c'), "session", E_ARGUMENT},
        {"client", TString(SessionIdCapacity, 's'), E_ARGUMENT},
        {TString("\0", 1), "session", E_ARGUMENT},
        {TString("client\0", 7), "session", E_ARGUMENT},
        {"client", TString("\0session", 8), E_ARGUMENT},
    };

    for (const auto& c: cases) {
        auto error = TSessionTable::ValidateIds(c.ClientId, c.SessionId);
        EXPECT_EQ(c.Code, error.GetCode())
            << "client id " << c.ClientId.Quote() << ", session id "
            << c.SessionId.Quote() << ": " << FormatError(error);
    }

    //
    // The ids which pass the validation can be stored and found.
    //

    TFixture fx;
    for (const auto& c: cases) {
        if (c.Code != S_OK) {
            continue;
        }

        auto error = fx.Put(MakeSlot(c.ClientId, c.SessionId, 1, 1));
        EXPECT_EQ(S_OK, error.GetCode()) << FormatError(error);
        error = fx.Lookup(c.ClientId, c.SessionId);
        EXPECT_EQ(S_OK, error.GetCode()) << FormatError(error);
    }
}
