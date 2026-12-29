#include "storage_group.h"
#include "storage_group_nonrepl.h"
#include "storage_group_quorum.h"

#include <cloud/storage/core/libs/common/error.h>

#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <memory>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

class TStorageGroupStub: public IStorageGroup
{
public:
    TResultOrError<ui64> Init(ui64 generation) override
    {
        Y_UNUSED(generation);
        return MakeError(
            E_NOT_IMPLEMENTED,
            "storage group stub: Init is not implemented");
    }

    void TearDown() override
    {}

    NProto::TError WriteLogRecord(
        NProto::TDeviceRequestHeaders headers,
        TVector<TPageGroup> pageGroups,
        TLsnLink link) override
    {
        Y_UNUSED(headers, pageGroups, link);
        return MakeError(
            E_NOT_IMPLEMENTED,
            "storage group stub: WriteLogRecord is not implemented");
    }

    NProto::TError ReadPages(
        NProto::TDeviceRequestHeaders headers,
        const TVector<TPageGroupRef>& pageGroupRefs,
        TVector<TPageGroup>* pageGroups) override
    {
        Y_UNUSED(headers, pageGroupRefs, pageGroups);
        return MakeError(
            E_NOT_IMPLEMENTED,
            "storage group stub: ReadPages is not implemented");
    }

    TResultOrError<EDeviceReplicationState> MigrateDevice(
        const TString& sourceUUID,
        TStorageDevice target) override
    {
        Y_UNUSED(sourceUUID, target);
        return MakeError(
            E_NOT_IMPLEMENTED,
            "storage group stub: MigrateDevice is not implemented");
    }

    NProto::TError CompleteMigration(const TString& targetUUID) override
    {
        Y_UNUSED(targetUUID);
        return MakeError(
            E_NOT_IMPLEMENTED,
            "storage group stub: CompleteMigration is not implemented");
    }

    NProto::TError AbortMigration(const TString& targetUUID) override
    {
        Y_UNUSED(targetUUID);
        return MakeError(
            E_NOT_IMPLEMENTED,
            "storage group stub: AbortMigration is not implemented");
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IStorageGroupPtr CreateNonReplicatedStorageGroup(
    TStorageGroupConfig config,
    TStorageDevice device,
    ITimerPtr timer)
{
    Y_UNUSED(config, device, timer);

    return std::make_shared<TStorageGroupStub>();
}

IStorageGroupPtr CreateQuorumMirroredStorageGroup(
    TStorageGroupConfig config,
    TVector<TStorageDevice> devices,
    ITimerPtr timer)
{
    Y_UNUSED(config, devices, timer);

    return std::make_shared<TStorageGroupStub>();
}

ITimerPtr CreateFiberTimer()
{
    return CreateWallClockTimer();
}

}   // namespace NCloud::NFastShard
