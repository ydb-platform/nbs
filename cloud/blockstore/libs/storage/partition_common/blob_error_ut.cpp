#include "blob_error.h"

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TBlobErrorCounterTest)
{
    Y_UNIT_TEST(ShouldCountErrorsAtLightOrange)
    {
        TBlobErrorCounter counter;
        const NKikimr::TStorageStatusFlags flags =
            NKikimrBlobStorage::StatusIsValid |
            NKikimrBlobStorage::StatusDiskSpaceLightOrange;

        UNIT_ASSERT(
            !counter.RegisterError(NKikimrProto::OUT_OF_SPACE, flags, 1));
        UNIT_ASSERT(counter.RegisterError(NKikimrProto::ERROR, flags, 1));
    }

    Y_UNIT_TEST(ShouldIgnoreErrorsWhenVDiskRejectsWritesDueToDiskSpace)
    {
        for (auto flag:
             {NKikimrBlobStorage::StatusDiskSpacePreOrange,
              NKikimrBlobStorage::StatusDiskSpaceOrange,
              NKikimrBlobStorage::StatusDiskSpaceRed,
              NKikimrBlobStorage::StatusDiskSpaceBlack})
        {
            TBlobErrorCounter counter;
            // A full group must neither advance nor reset the error count.
            UNIT_ASSERT(!counter.RegisterError(NKikimrProto::ERROR, {}, 2));
            UNIT_ASSERT(!counter.RegisterError(
                NKikimrProto::ERROR,
                NKikimrBlobStorage::StatusIsValid | flag,
                2));
            UNIT_ASSERT(counter.RegisterError(NKikimrProto::ERROR, {}, 2));
        }
    }
}

}   // namespace NCloud::NBlockStore::NStorage
