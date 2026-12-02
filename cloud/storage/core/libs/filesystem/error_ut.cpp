#include "error.h"

#include <library/cpp/testing/unittest/registar.h>

#include <cerrno>

namespace NCloud::NFileSystem {

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TErrorTest)
{
    Y_UNIT_TEST(ShouldConvertFileStoreErrorsToErrno)
    {
        UNIT_ASSERT_VALUES_EQUAL(
            ENOENT,
            FileStoreErrorToErrno(STATUS_FROM_CODE(E_FS_NOENT)));
        UNIT_ASSERT_VALUES_EQUAL(
            ENODATA,
            FileStoreErrorToErrno(STATUS_FROM_CODE(E_FS_NOXATTR)));
        UNIT_ASSERT_VALUES_EQUAL(
            E2BIG,
            FileStoreErrorToErrno(STATUS_FROM_CODE(E_FS_XATTR2BIG)));
        UNIT_ASSERT_VALUES_EQUAL(
            ERANGE,
            FileStoreErrorToErrno(STATUS_FROM_CODE(E_FS_RANGE)));

        //
        // The statuses without an errno counterpart map to EIO.
        //

        UNIT_ASSERT_VALUES_EQUAL(
            EIO,
            FileStoreErrorToErrno(STATUS_FROM_CODE(E_FS_INVALID_SESSION)));
    }

    Y_UNIT_TEST(ShouldConvertErrnoToFileStoreErrors)
    {
        UNIT_ASSERT_VALUES_EQUAL(
            STATUS_FROM_CODE(E_FS_NOENT),
            static_cast<ui32>(ErrnoToFileStoreError(ENOENT)));
        UNIT_ASSERT_VALUES_EQUAL(
            STATUS_FROM_CODE(E_FS_NOXATTR),
            static_cast<ui32>(ErrnoToFileStoreError(ENODATA)));
        UNIT_ASSERT_VALUES_EQUAL(
            STATUS_FROM_CODE(E_FS_RANGE),
            static_cast<ui32>(ErrnoToFileStoreError(ERANGE)));

        //
        // The errnos without a filestore counterpart map to E_FS_IO.
        //

        UNIT_ASSERT_VALUES_EQUAL(
            STATUS_FROM_CODE(E_FS_IO),
            static_cast<ui32>(ErrnoToFileStoreError(ECHILD)));
    }
}

}   // namespace NCloud::NFileSystem
