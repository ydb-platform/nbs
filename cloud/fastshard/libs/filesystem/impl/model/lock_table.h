#pragma once

#include "component.h"
#include "page_store.h"
#include "persistent_hash_table.h"

#include <cloud/fastshard/libs/filesystem/iface/fs.h>

#include <cloud/storage/core/libs/common/error.h>

#include <util/generic/size_literals.h>
#include <util/system/types.h>

#include <memory>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////
// lock table layout

constexpr ui32 LockTableLayoutMinVersion = 1;
constexpr ui32 LockTableLayoutVersion = 1;

constexpr ui64 LockTableSlotSize = 4_KB;
constexpr ui64 LockTableSize = 256_MB;
// The table has room for the locks of one node in ten.
constexpr ui64 LockTableNodesPerSlot = 10;
constexpr ui32 LockTableSlotEntryCount = 63;

struct TLockEntry
{
    ui64 SessionKey = 0;
    ui64 OwnerId = 0;
    ui64 HandleId = 0;
    ui64 Offset = 0;
    ui64 End = 0;
    i32 Pid = 0;
    ui8 Exclusive = 0;
    ui8 Reserved[19] = {};
};

static_assert(sizeof(TLockEntry) == 64);

struct TLockTableSlot
{
    ui64 NodeId = 0;
    ui8 Origin = 0;
    ui8 EntryCount = 0;
    ui8 Reserved[54] = {};
    TLockEntry Entries[LockTableSlotEntryCount] = {};
};

static_assert(sizeof(TLockTableSlot) == LockTableSlotSize);

////////////////////////////////////////////////////////////////////////////////

// The component-specific layout stored in the format page.
struct TLockTableLayout
{
    TComponentPageRange Slots;
};

////////////////////////////////////////////////////////////////////////////////

using TLockTableBase = TComponentBase<
    EComponentId::LockTable,
    LockTableLayoutMinVersion,
    LockTableLayoutVersion>;
class TLockTable: public TLockTableBase
{
private:
    using TSlots = TPersistentHashTable<ui64, TLockTableSlot>;
    std::unique_ptr<TSlots> Slots;

public:
    [[nodiscard]] static ui64 CalcRequiredPageCount(
        ui64 nodesPerGroup,
        ui32 pageSize);

    ui64 Init(ui64 nodesPerGroup, ui64 firstPageNo, IPageStorePtr pageStore);

    [[nodiscard]] ui64 GetSlotCount() const
    {
        return Slots->GetSlotCount();
    }

    /**
     * Locks the range for the owner. The lock replaces the parts of the
     * owner's locks which it overlaps.
     *
     * @param nodeId - Node.
     * @param origin - Origin of the lock: the locks of a node have the same.
     * @param lock - Owner, handle, range [Offset, End), pid and mode.
     * @param writeContext - Write context of the update.
     * @param lockCount - (out) The change of the number of the nodes
     *  which have locks: 1 if this is the first lock of the node, else 0.
     * @return - S_OK, E_ARGUMENT if the range is empty, E_FS_WOULDBLOCK if
     *  another owner holds an incompatible lock, E_FS_ACCESS if the node is
     *  locked with another origin, E_FS_NOLCK if the node or the table has
     *  too many locks, or another error if the update failed.
     */
    NProto::TError Acquire(
        ui64 nodeId,
        ui8 origin,
        const TLockEntry& lock,
        TWriteContext& writeContext,
        i64* lockCount);

    /**
     * Unlocks the range for the owner. Unlocking a range which is not locked
     * is not an error.
     *
     * @param nodeId - Node.
     * @param origin - Origin of the locks to unlock.
     * @param lock - Owner and range [Offset, End).
     * @param writeContext - Write context of the update.
     * @param lockCount - (out) The change of the number of the nodes
     *  which have locks: -1 if the node has no locks anymore, else 0.
     * @return - S_OK, E_ARGUMENT if the range is empty, E_FS_ACCESS if the
     *  node is locked with another origin, E_FS_NOLCK if the node has too
     *  many locks to split one of them, or another error if the update
     *  failed.
     */
    NProto::TError Release(
        ui64 nodeId,
        ui8 origin,
        const TLockEntry& lock,
        TWriteContext& writeContext,
        i64* lockCount);

    /**
     * Checks whether the owner can lock the range.
     *
     * @param nodeId - Node.
     * @param origin - Origin of the lock.
     * @param lock - Owner, range [Offset, End) and mode.
     * @param conflict - (out) The lock of another owner which conflicts with
     *  the lock if E_FS_WOULDBLOCK is returned.
     * @param nodeOrigin - (out) The origin of the node's locks if
     *  E_FS_ACCESS is returned.
     * @return - S_OK, E_ARGUMENT if the range is empty, E_FS_WOULDBLOCK if
     *  another owner holds an incompatible lock, E_FS_ACCESS if the node is
     *  locked with another origin, or another error if the lookup failed.
     */
    NProto::TError Test(
        ui64 nodeId,
        ui8 origin,
        const TLockEntry& lock,
        TLockEntry* conflict,
        ui8* nodeOrigin) const;

    /**
     * Drops the locks which were acquired through the handle.
     *
     * @param nodeId - Node of the handle.
     * @param handleId - Handle.
     * @param writeContext - Write context of the update.
     * @param lockCount - See Release.
     * @return - S_OK or an error if the update failed.
     */
    NProto::TError ReleaseHandleLocks(
        ui64 nodeId,
        ui64 handleId,
        TWriteContext& writeContext,
        i64* lockCount);

    [[nodiscard]] NProto::TError CollectStats(
        TFileSystemShardStats* stats) const;
};

}   // namespace NCloud::NFastShard
