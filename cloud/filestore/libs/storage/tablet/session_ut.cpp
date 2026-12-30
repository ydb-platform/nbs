#include "session.h"

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 TabletGeneration = 42;

NProto::TSession SessionProto(ui64 maxSeqNo, ui64 maxRwSeqNo)
{
    NProto::TSession proto;
    proto.SetMaxSeqNo(maxSeqNo);
    proto.SetMaxRwSeqNo(maxRwSeqNo);
    return proto;
}

NProto::TCreateSessionInternalRequest Request(ui64 seqNo, bool readOnly)
{
    NProto::TCreateSessionInternalRequest request;
    request.SetMountSeqNumber(seqNo);
    request.SetReadOnly(readOnly);
    return request;
}

NProtoPrivate::TTabletSessionInfo ShardSession(
    ui64 maxSeqNo,
    ui64 maxRwSeqNo,
    bool isOrphan)
{
    NProtoPrivate::TTabletSessionInfo shardSession;
    shardSession.SetMaxSeqNo(maxSeqNo);
    shardSession.SetMaxRwSeqNo(maxRwSeqNo);
    shardSession.SetIsOrphan(isOrphan);
    return shardSession;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TSessionTest)
{
    Y_UNIT_TEST(ShouldNotSyncNewSeqNoLazily)
    {
        TSession session(
            SessionProto(
                0,      // maxSeqNo
                0),     // maxRwSeqNo
            NProto::TSessionOptions());
        session.UpdateSubSession(
            1,                  // seqNo
            false,              // readOnly
            TActorId(0, 1),     // owner
            TabletGeneration);

        // the same subsession
        UNIT_ASSERT(session.CanBeSyncedLazily(Request(
            1,          // seqNo
            false)));   // readOnly

        // a new seqno, e.g. a VM is being migrated
        UNIT_ASSERT(!session.CanBeSyncedLazily(Request(
            2,          // seqNo
            true)));    // readOnly
        UNIT_ASSERT(!session.CanBeSyncedLazily(Request(
            2,          // seqNo
            false)));   // readOnly

        // a seqno which is not new, though there is no such subsession
        UNIT_ASSERT(session.CanBeSyncedLazily(Request(
            0,          // seqNo
            true)));    // readOnly
        UNIT_ASSERT(session.CanBeSyncedLazily(Request(
            0,          // seqNo
            false)));   // readOnly
    }

    Y_UNIT_TEST(ShouldNotSyncNewModeOfSubSessionLazily)
    {
        TSession session(
            SessionProto(
                0,      // maxSeqNo
                0),     // maxRwSeqNo
            NProto::TSessionOptions());
        session.UpdateSubSession(
            1,                  // seqNo
            false,              // readOnly
            TActorId(0, 1),     // owner
            TabletGeneration);
        session.UpdateSubSession(
            2,                  // seqNo
            true,               // readOnly
            TActorId(1, 1),     // owner
            TabletGeneration);
        UNIT_ASSERT_VALUES_EQUAL(2, session.GetMaxSeqNo());
        UNIT_ASSERT_VALUES_EQUAL(1, session.GetMaxRwSeqNo());

        UNIT_ASSERT(session.CanBeSyncedLazily(Request(
            1,          // seqNo
            false)));   // readOnly
        UNIT_ASSERT(session.CanBeSyncedLazily(Request(
            2,          // seqNo
            true)));    // readOnly

        // the latest subsession starts to write
        UNIT_ASSERT(!session.CanBeSyncedLazily(Request(
            2,          // seqNo
            false)));   // readOnly
        // the other one stops
        UNIT_ASSERT(!session.CanBeSyncedLazily(Request(
            1,          // seqNo
            true)));    // readOnly

        session.UpdateSubSession(
            2,                  // seqNo
            false,              // readOnly
            TActorId(1, 1),     // owner
            TabletGeneration);
        UNIT_ASSERT_VALUES_EQUAL(2, session.GetMaxRwSeqNo());

        UNIT_ASSERT(session.CanBeSyncedLazily(Request(
            2,          // seqNo
            false)));   // readOnly
        // it stops to write: the seqnos are the same, the mode is not
        UNIT_ASSERT(!session.CanBeSyncedLazily(Request(
            2,          // seqNo
            true)));    // readOnly
    }

    Y_UNIT_TEST(ShouldNotSyncNewModeOfSubSessionWithZeroSeqNoLazily)
    {
        TSession session(
            SessionProto(
                0,      // maxSeqNo
                0),     // maxRwSeqNo
            NProto::TSessionOptions());
        session.UpdateSubSession(
            0,                  // seqNo
            true,               // readOnly
            TActorId(0, 1),     // owner
            TabletGeneration);
        UNIT_ASSERT_VALUES_EQUAL(0, session.GetMaxRwSeqNo());

        UNIT_ASSERT(session.CanBeSyncedLazily(Request(
            0,          // seqNo
            true)));    // readOnly
        // The latest seqno which writes is 0 both before and after it, so the
        // change is found by the mode.
        UNIT_ASSERT(!session.CanBeSyncedLazily(Request(
            0,          // seqNo
            false)));   // readOnly
    }

    Y_UNIT_TEST(ShouldSyncSubSessionWhichConnectsAgainLazily)
    {
        // the tablet has been restarted: the seqnos are restored, and the
        // subsessions are not
        TSession session(
            SessionProto(
                2,      // maxSeqNo
                1),     // maxRwSeqNo
            NProto::TSessionOptions());
        UNIT_ASSERT_VALUES_EQUAL(0, session.SubSessions.GetSize());

        UNIT_ASSERT(session.CanBeSyncedLazily(Request(
            2,          // seqNo
            true)));    // readOnly
        UNIT_ASSERT(session.CanBeSyncedLazily(Request(
            1,          // seqNo
            false)));   // readOnly

        // what is new for the session is not synced lazily
        UNIT_ASSERT(!session.CanBeSyncedLazily(Request(
            3,          // seqNo
            true)));    // readOnly
        UNIT_ASSERT(!session.CanBeSyncedLazily(Request(
            2,          // seqNo
            false)));   // readOnly
    }

    Y_UNIT_TEST(ShouldTellWhetherShardSessionIsUpToDate)
    {
        TSession session(
            SessionProto(
                2,      // maxSeqNo
                1),     // maxRwSeqNo
            NProto::TSessionOptions());

        UNIT_ASSERT(session.IsShardSessionUpToDate(ShardSession(
            2,          // maxSeqNo
            1,          // maxRwSeqNo
            false)));   // isOrphan

        // the shard doesn't know the latest subsession which writes
        UNIT_ASSERT(!session.IsShardSessionUpToDate(ShardSession(
            2,          // maxSeqNo
            0,          // maxRwSeqNo
            false)));   // isOrphan

        // the session is to be recovered in the shard
        UNIT_ASSERT(!session.IsShardSessionUpToDate(ShardSession(
            2,          // maxSeqNo
            1,          // maxRwSeqNo
            true)));    // isOrphan
    }
}

}   // namespace NCloud::NFileStore::NStorage
