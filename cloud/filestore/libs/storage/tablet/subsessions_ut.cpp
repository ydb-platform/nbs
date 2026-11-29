#include "subsessions.h"

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

namespace {

constexpr ui32 TabletGeneration = 42;

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TSubSessions)
{
    Y_UNIT_TEST(ShouldAddSubSessions)
    {
        TSubSessions subsessions(0, 0);

        subsessions.UpdateSubSession(
            1,
            true,
            TActorId(0, 1),
            TabletGeneration);
        UNIT_ASSERT_VALUES_EQUAL(1, subsessions.GetSize());
    }

    Y_UNIT_TEST(ShouldUpdateSubSessions)
    {
        TSubSessions subsessions(0, 0);

        subsessions.UpdateSubSession(
            1,
            true,
            TActorId(0, 1),
            TabletGeneration);
        UNIT_ASSERT_VALUES_EQUAL(1, subsessions.GetSize());
        UNIT_ASSERT_VALUES_EQUAL(1, subsessions.GetMaxSeenSeqNo());
        UNIT_ASSERT_VALUES_EQUAL(0, subsessions.GetMaxSeenRwSeqNo());

        subsessions.UpdateSubSession(
            1,
            false,
            TActorId(1, 1),
            TabletGeneration);
        UNIT_ASSERT_VALUES_EQUAL(1, subsessions.GetSize());
        UNIT_ASSERT_VALUES_EQUAL(1, subsessions.GetMaxSeenSeqNo());
        UNIT_ASSERT_VALUES_EQUAL(1, subsessions.GetMaxSeenRwSeqNo());

        {
            auto subsession = subsessions.GetSubSessionBySeqNo(1);
            UNIT_ASSERT_VALUES_EQUAL(true, subsession.has_value());
            UNIT_ASSERT_VALUES_EQUAL(1, subsession->SeqNo);
            UNIT_ASSERT_VALUES_EQUAL(false, subsession->ReadOnly);
            UNIT_ASSERT_VALUES_EQUAL(TActorId(1, 1), subsession->Owner);
        }

        {
            subsessions.UpdateSubSession(
                2,
                true,
                TActorId(2, 1),
                TabletGeneration);
            UNIT_ASSERT_VALUES_EQUAL(2, subsessions.GetSize());
            auto subsession = subsessions.GetSubSessionBySeqNo(2);
            UNIT_ASSERT_VALUES_EQUAL(true, subsession.has_value());
            UNIT_ASSERT_VALUES_EQUAL(2, subsession->SeqNo);
            UNIT_ASSERT_VALUES_EQUAL(true, subsession->ReadOnly);
            UNIT_ASSERT_VALUES_EQUAL(2, subsessions.GetMaxSeenSeqNo());
            UNIT_ASSERT_VALUES_EQUAL(1, subsessions.GetMaxSeenRwSeqNo());
            UNIT_ASSERT_VALUES_EQUAL(TActorId(2, 1), subsession->Owner);
        }
    }

    Y_UNIT_TEST(ShouldTrackOwnerGeneration)
    {
        TSubSessions subsessions(0, 0);

        subsessions.UpdateSubSession(
            1,
            true,
            TActorId(0, 1),
            TabletGeneration);
        {
            auto subsession = subsessions.GetSubSessionBySeqNo(1);
            UNIT_ASSERT(subsession);
            UNIT_ASSERT_VALUES_EQUAL(
                TabletGeneration,
                ExtractTabletGeneration(subsession->OwnerGeneration));
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                ExtractSubSessionOwnerGeneration(
                    subsession->OwnerGeneration));
        }

        subsessions.UpdateSubSession(
            1,
            false,
            TActorId(0, 1),
            TabletGeneration);
        {
            auto subsession = subsessions.GetSubSessionBySeqNo(1);
            UNIT_ASSERT(subsession);
            UNIT_ASSERT_VALUES_EQUAL(
                TabletGeneration,
                ExtractTabletGeneration(subsession->OwnerGeneration));
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                ExtractSubSessionOwnerGeneration(
                    subsession->OwnerGeneration));
        }

        subsessions.UpdateSubSession(
            1,
            false,
            TActorId(1, 1),
            TabletGeneration);
        {
            auto subsession = subsessions.GetSubSessionBySeqNo(1);
            UNIT_ASSERT(subsession);
            UNIT_ASSERT_VALUES_EQUAL(
                TabletGeneration,
                ExtractTabletGeneration(subsession->OwnerGeneration));
            UNIT_ASSERT_VALUES_EQUAL(
                2,
                ExtractSubSessionOwnerGeneration(
                    subsession->OwnerGeneration));
        }
    }

    Y_UNIT_TEST(ShouldRemoveSubSessionWithLowestSeqNo)
    {
        TSubSessions subsessions(0, 0);
        TActorId ans;

        ans = subsessions.UpdateSubSession(
            1,
            true,
            TActorId(0, 1),
            TabletGeneration);
        UNIT_ASSERT_VALUES_EQUAL(1, subsessions.GetSize());
        UNIT_ASSERT_VALUES_EQUAL(TActorId(), ans);

        ans = subsessions.UpdateSubSession(
            2,
            false,
            TActorId(1, 1),
            TabletGeneration);
        UNIT_ASSERT_VALUES_EQUAL(2, subsessions.GetSize());
        UNIT_ASSERT_VALUES_EQUAL(TActorId(), ans);

        ans = subsessions.UpdateSubSession(
            3,
            true,
            TActorId(2, 1),
            TabletGeneration);
        UNIT_ASSERT_VALUES_EQUAL(2, subsessions.GetSize());
        UNIT_ASSERT_VALUES_EQUAL(TActorId(0, 1), ans);

        UNIT_ASSERT_VALUES_EQUAL(3, subsessions.GetMaxSeenSeqNo());
        UNIT_ASSERT_VALUES_EQUAL(2, subsessions.GetMaxSeenRwSeqNo());
    }

    Y_UNIT_TEST(ShouldRemoveSubSession)
    {
        TSubSessions subsessions(0, 0);
        TActorId ans;
        ui32 size = 0;

        ans = subsessions.UpdateSubSession(
            1,
            true,
            TActorId(0, 1),
            TabletGeneration);
        UNIT_ASSERT_VALUES_EQUAL(1, subsessions.GetSize());
        UNIT_ASSERT_VALUES_EQUAL(TActorId(), ans);

        ans = subsessions.UpdateSubSession(
            2,
            true,
            TActorId(1, 1),
            TabletGeneration);
        UNIT_ASSERT_VALUES_EQUAL(2, subsessions.GetSize());
        UNIT_ASSERT_VALUES_EQUAL(TActorId(), ans);

        size = subsessions.DeleteSubSession(TActorId(0, 1));
        UNIT_ASSERT_VALUES_EQUAL(1, subsessions.GetSize());
        UNIT_ASSERT_VALUES_EQUAL(1, size);

        size = subsessions.DeleteSubSession(TActorId(1, 1));
        UNIT_ASSERT_VALUES_EQUAL(0, subsessions.GetSize());
        UNIT_ASSERT_VALUES_EQUAL(0, size);
        UNIT_ASSERT_VALUES_EQUAL(false, subsessions.IsValid());
    }

    Y_UNIT_TEST(ShouldNotRemoveSessionIfWriterIsStillAlive)
    {
        TSubSessions subsessions(0, 0);
        TActorId ans;
        ui32 size = 0;

        ans = subsessions.UpdateSubSession(
            1,
            false,
            TActorId(0, 1),
            TabletGeneration);
        UNIT_ASSERT_VALUES_EQUAL(1, subsessions.GetSize());
        UNIT_ASSERT_VALUES_EQUAL(TActorId(), ans);

        ans = subsessions.UpdateSubSession(
            2,
            true,
            TActorId(1, 1),
            TabletGeneration);
        UNIT_ASSERT_VALUES_EQUAL(2, subsessions.GetSize());
        UNIT_ASSERT_VALUES_EQUAL(TActorId(), ans);

        size = subsessions.DeleteSubSession(TActorId(1, 1));
        UNIT_ASSERT_VALUES_EQUAL(1, subsessions.GetSize());
        UNIT_ASSERT_VALUES_EQUAL(1, size);
    }

    Y_UNIT_TEST(ShouldNotRemoveSessionSeqNoIsLower)
    {
        TSubSessions subsessions(0, 0);
        TActorId ans;
        ui32 size = 0;

        ans = subsessions.UpdateSubSession(
            1,
            false,
            TActorId(0, 1),
            TabletGeneration);
        UNIT_ASSERT_VALUES_EQUAL(1, subsessions.GetSize());
        UNIT_ASSERT_VALUES_EQUAL(TActorId(), ans);

        ans = subsessions.UpdateSubSession(
            2,
            true,
            TActorId(1, 1),
            TabletGeneration);
        UNIT_ASSERT_VALUES_EQUAL(2, subsessions.GetSize());
        UNIT_ASSERT_VALUES_EQUAL(TActorId(), ans);

        size = subsessions.DeleteSubSession(TActorId(0, 1));
        UNIT_ASSERT_VALUES_EQUAL(1, subsessions.GetSize());
        UNIT_ASSERT_VALUES_EQUAL(1, size);
    }

    Y_UNIT_TEST(ShouldRemoveSubSessionIfRemovedWriterWithHighestSeqNo)
    {
        TSubSessions subsessions(0, 0);
        TActorId ans;
        ui32 size = 0;

        ans = subsessions.UpdateSubSession(
            1,
            true,
            TActorId(0, 1),
            TabletGeneration);
        UNIT_ASSERT_VALUES_EQUAL(1, subsessions.GetSize());
        UNIT_ASSERT_VALUES_EQUAL(TActorId(), ans);

        ans = subsessions.UpdateSubSession(
            2,
            false,
            TActorId(1, 1),
            TabletGeneration);
        UNIT_ASSERT_VALUES_EQUAL(2, subsessions.GetSize());
        UNIT_ASSERT_VALUES_EQUAL(TActorId(), ans);

        size = subsessions.DeleteSubSession(TActorId(1, 1));
        UNIT_ASSERT_VALUES_EQUAL(0, size);
    }

    Y_UNIT_TEST(ShouldForgetSubSession)
    {
        TSubSessions subsessions(0, 0);

        subsessions.UpdateSubSession(
            1,
            false,
            TActorId(0, 1),
            TabletGeneration);
        subsessions.UpdateSubSession(
            2,
            true,
            TActorId(1, 1),
            TabletGeneration);
        UNIT_ASSERT_VALUES_EQUAL(2, subsessions.GetSize());
        UNIT_ASSERT_VALUES_EQUAL(2, subsessions.GetMaxSeenSeqNo());
        UNIT_ASSERT_VALUES_EQUAL(1, subsessions.GetMaxSeenRwSeqNo());

        // there is no such subsession
        subsessions.ForgetSubSession(3);
        UNIT_ASSERT_VALUES_EQUAL(2, subsessions.GetSize());
        UNIT_ASSERT_VALUES_EQUAL(2, subsessions.GetMaxSeenSeqNo());
        UNIT_ASSERT_VALUES_EQUAL(1, subsessions.GetMaxSeenRwSeqNo());

        subsessions.ForgetSubSession(2);
        UNIT_ASSERT_VALUES_EQUAL(1, subsessions.GetSize());
        UNIT_ASSERT_VALUES_EQUAL(1, subsessions.GetMaxSeenSeqNo());
        UNIT_ASSERT_VALUES_EQUAL(1, subsessions.GetMaxSeenRwSeqNo());

        // the last subsession: its seqno is forgotten as well
        subsessions.ForgetSubSession(1);
        UNIT_ASSERT_VALUES_EQUAL(0, subsessions.GetSize());
        UNIT_ASSERT_VALUES_EQUAL(0, subsessions.GetMaxSeenSeqNo());
        UNIT_ASSERT_VALUES_EQUAL(0, subsessions.GetMaxSeenRwSeqNo());

        // a session which has just been loaded has only the seqnos
        TSubSessions loaded(2, 1);
        loaded.ForgetSubSession(2);
        UNIT_ASSERT_VALUES_EQUAL(1, loaded.GetMaxSeenSeqNo());
        UNIT_ASSERT_VALUES_EQUAL(1, loaded.GetMaxSeenRwSeqNo());
    }
}

}   // namespace NCloud::NFileStore::NStorage
