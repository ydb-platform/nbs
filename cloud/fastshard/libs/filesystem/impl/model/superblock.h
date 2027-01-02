#pragma once

#include "component.h"
#include "page_store.h"

#include <cloud/fastshard/libs/filesystem/iface/fs.h>

#include <cloud/storage/core/libs/common/error.h>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////
// superblock layout

constexpr ui32 SuperBlockLayoutMinVersion = 2;
constexpr ui32 SuperBlockLayoutVersion = 2;

constexpr ui64 SuperBlockSlotSize = 4_KB;

struct TSuperBlockSlot
{
    ui64 LastNodeId;
    ui64 LastHandleId;
    ui64 LastSessionKey;

    //
    // The numbers of the entries of the shard's data structures, updated
    // within the same log records as the structures themselves, so that they
    // can be reported without scanning the structures.
    //
    // TODO(#6958): keep the counters in memory under the shard Mutex and
    // rebuild them by a single scan in Init. Every create and delete writes
    // the superblock page now, which makes it a shared hot page: create /
    // unlink and create / destroy handle lose ~7% of throughput at 32 and
    // ~20% at 256 concurrent requests.
    //

    ui64 UsedNodeCount;
    ui64 UsedNameCount;
    ui64 UsedHandleCount;
    ui64 UsedPageClusterCount;
    ui64 UsedSessionCount;
    ui64 UsedLockCount;
};

static_assert(sizeof(TSuperBlockSlot) <= SuperBlockSlotSize);
static_assert(SuperBlockSlotSize % alignof(TSuperBlockSlot) == 0);

/**
 * Changes of the counters of TSuperBlockSlot made by one operation.
 */
struct TSuperBlockCounterDelta
{
    i64 NodeCount = 0;
    i64 NameCount = 0;
    i64 HandleCount = 0;
    i64 PageClusterCount = 0;
    i64 SessionCount = 0;
    i64 LockCount = 0;
};

////////////////////////////////////////////////////////////////////////////////

// The component-specific layout stored in the format page.
struct TSuperBlockLayout
{
    TComponentPageRange Content;
};

////////////////////////////////////////////////////////////////////////////////

using TSuperBlockBase = TComponentBase<
    EComponentId::SuperBlock,
    SuperBlockLayoutMinVersion,
    SuperBlockLayoutVersion>;
class TSuperBlock: public TSuperBlockBase
{
private:
    ui64 PageNo{};
    IPageStorePtr PageStore;

public:
    [[nodiscard]] static ui64 CalcRequiredPageCount();

    ui64 Init(ui64 firstPageNo, IPageStorePtr pageStore);

    [[nodiscard]] ui64 GetSlotCount() const
    {
        return 1;
    }

    NProto::TError AllocateNodeId(TWriteContext& writeContext, ui64* nodeId);
    NProto::TError AllocateHandleId(
        TWriteContext& writeContext,
        ui64* handleId);
    NProto::TError AllocateSessionKey(
        TWriteContext& writeContext,
        ui64* sessionKey);

    /**
     * Applies the changes of the counters made by an operation within the
     * operation's write context, so the counters are committed or rolled
     * back together with the operation. An error of the superblock access
     * fails the operation. A counter which would go below zero is set to
     * zero instead: such a counter is already wrong, and an error would
     * fail every subsequent operation which decrements it.
     *
     * @param writeContext - Write context of the operation.
     * @param delta - Changes of the counters.
     * @return - S_OK or the error of the superblock update.
     */
    NProto::TError UpdateCounters(
        TWriteContext& writeContext,
        const TSuperBlockCounterDelta& delta);

    /**
     * Reports the last allocated ids.
     *
     * @param stats - (out) The stats whose Last* fields are filled in.
     * @return - S_OK or the error of the superblock read.
     */
    [[nodiscard]] NProto::TError CollectStats(
        TFileSystemShardStats* stats) const;

    /**
     * Reads the committed content of the superblock: the last allocated ids
     * and the counters of the entries of the shard's data structures.
     *
     * @param slot - (out) The content of the superblock.
     * @return - S_OK or the error of the superblock read.
     */
    [[nodiscard]] NProto::TError ReadSlot(TSuperBlockSlot* slot) const;

private:
    NProto::TError AccessSlot(ui64 lsn, TBuffer& page, TSuperBlockSlot* slot);
    NProto::TError WriteSlot(
        TWriteContext& writeContext,
        const TSuperBlockSlot& slot);
};

}   // namespace NCloud::NFastShard
