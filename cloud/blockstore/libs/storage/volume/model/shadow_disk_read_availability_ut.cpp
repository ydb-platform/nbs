#include "shadow_disk_read_availability.h"

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TShadowDiskReadAvailabilityTest)
{
    Y_UNIT_TEST(ShouldKeepSharedTimeoutWhileFirstReadIsUnavailable)
    {
        TDevices devices;
        for (const auto* uuid: {"A", "B", "C"}) {
            auto* device = devices.Add();
            device->SetDeviceUUID(uuid);
            device->SetBlocksCount(100);
        }
        auto acquired = devices;
        acquired.DeleteSubrange(1, 1);
        const auto timeout = TDuration::Seconds(10);
        TShadowDiskReadAvailability availability(timeout);
        availability.UpdateAcquiredDevices(devices, acquired);
        const auto now = TInstant::Seconds(100);
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            availability.CheckRead(TBlockRange64::MakeOneBlock(200), now)
                .GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            availability.CheckRead(TBlockRange64::MakeOneBlock(0), now)
                .GetCode());
        const auto firstError = availability.CheckRead(
            TBlockRange64::MakeOneBlock(199),
            now + timeout);
        UNIT_ASSERT_VALUES_EQUAL(E_IO, firstError.GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            "Devices [B] are unavailable",
            firstError.GetMessage());

        // Changing the missing device does not restart the shared timer.
        acquired = devices;
        acquired.DeleteSubrange(0, 1);
        availability.UpdateAcquiredDevices(devices, acquired);
        UNIT_ASSERT_VALUES_EQUAL(
            E_IO,
            availability
                .CheckRead(TBlockRange64::MakeOneBlock(0), now + timeout)
                .GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            availability
                .CheckRead(TBlockRange64::MakeOneBlock(100), now + timeout)
                .GetCode());

        availability.UpdateAcquiredDevices(devices, devices);
        acquired.Clear();
        availability.UpdateAcquiredDevices(devices, acquired);
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            availability
                .CheckRead(TBlockRange64::MakeOneBlock(0), now + timeout)
                .GetCode());
        const auto secondError = availability.CheckRead(
            TBlockRange64::MakeOneBlock(0),
            now + 2 * timeout);
        UNIT_ASSERT_VALUES_EQUAL(E_IO, secondError.GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            "Devices [A, B, C] are unavailable",
            secondError.GetMessage());
    }

    Y_UNIT_TEST(ShouldRetryReadsAfterLosingTheShadowDiskSession)
    {
        TDevices devices;
        for (const auto* uuid: {"A", "B"}) {
            auto* device = devices.Add();
            device->SetDeviceUUID(uuid);
            device->SetBlocksCount(100);
        }

        const auto timeout = TDuration::Seconds(10);
        TShadowDiskReadAvailability availability(timeout);
        availability.UpdateAcquiredDevices(devices, devices);
        availability.UpdateAcquiredDevices(devices, {});

        const auto firstReadAt = TInstant::Seconds(100);
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            availability
                .CheckRead(TBlockRange64::MakeOneBlock(100), firstReadAt)
                .GetCode());
        const auto retryAt = firstReadAt + TDuration::Seconds(9);
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            availability.CheckRead(TBlockRange64::MakeOneBlock(0), retryAt)
                .GetCode());

        auto acquired = devices;
        acquired.DeleteSubrange(0, 1);
        availability.UpdateAcquiredDevices(devices, acquired);
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            availability
                .CheckRead(
                    TBlockRange64::MakeOneBlock(100),
                    firstReadAt + timeout)
                .GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            availability
                .CheckRead(
                    TBlockRange64::MakeOneBlock(0),
                    firstReadAt + timeout)
                .GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            E_IO,
            availability
                .CheckRead(
                    TBlockRange64::MakeOneBlock(0),
                    firstReadAt + 2 * timeout)
                .GetCode());
    }

    Y_UNIT_TEST(ShouldResetTimeoutAfterAvailableRead)
    {
        TDevices devices;
        for (const auto* uuid: {"A", "B", "C", "D"}) {
            auto* device = devices.Add();
            device->SetDeviceUUID(uuid);
            device->SetBlocksCount(100);
        }

        auto acquired = devices;
        acquired.DeleteSubrange(1, 2);
        const auto timeout = TDuration::Seconds(10);
        TShadowDiskReadAvailability availability(timeout);
        availability.UpdateAcquiredDevices(devices, acquired);

        const auto now = TInstant::Seconds(100);
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            availability.CheckRead(TBlockRange64::MakeOneBlock(200), now)
                .GetCode());

        acquired = devices;
        acquired.DeleteSubrange(1, 1);
        availability.UpdateAcquiredDevices(devices, acquired);
        UNIT_ASSERT_VALUES_EQUAL(
            E_IO,
            availability
                .CheckRead(TBlockRange64::MakeOneBlock(100), now + timeout)
                .GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            availability
                .CheckRead(TBlockRange64::MakeOneBlock(200), now + timeout)
                .GetCode());

        // B is still unavailable. Losing D starts a new retry window.
        acquired.RemoveLast();
        availability.UpdateAcquiredDevices(devices, acquired);
        const auto nextFailure = now + timeout;
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            availability
                .CheckRead(TBlockRange64::MakeOneBlock(300), nextFailure)
                .GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            E_IO,
            availability
                .CheckRead(
                    TBlockRange64::MakeOneBlock(300),
                    nextFailure + timeout)
                .GetCode());
    }
}

}   // namespace NCloud::NBlockStore::NStorage
