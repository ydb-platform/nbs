#pragma once

#include "component.h"
#include "page_store.h"
#include "persistent_hash_table.h"

#include <cloud/fastshard/libs/filesystem/iface/fs.h>

#include <cloud/storage/core/libs/common/error.h>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////
// name table layout

constexpr ui32 SessionTableLayoutMinVersion = 1;
constexpr ui32 SessionTableLayoutVersion = 1;

constexpr ui64 SessionSlotSize = 1_KB;
constexpr ui32 ClientIdCapacity = 256;
constexpr ui32 SessionIdCapacity = 256;
constexpr ui64 SessionTableSize = 32_MB;

struct TSessionTableSlot
{
    char ClientId[ClientIdCapacity];
    char SessionId[SessionIdCapacity];
    ui64 SessionKey;
    TInstant RestoreTs;
    ui64 Generation;
};

static_assert(sizeof(TSessionTableSlot) <= SessionSlotSize);

////////////////////////////////////////////////////////////////////////////////

using TSessionTableBase =
    TComponentBase<SessionTableLayoutMinVersion, SessionTableLayoutVersion>;
class TSessionTable: public TSessionTableBase
{
private:
    using THt = TPersistentHashTable<TStringBuf, TSessionTableSlot>;
    TSessionTableSlot Tombstone{};
    std::unique_ptr<THt> Slots;

public:
    [[nodiscard]] static ui64 CalcRequiredPageCount(ui32 pageSize);

    ui64 Init(ui64 firstPageNo, IPageStorePtr pageStore);

    [[nodiscard]] ui64 GetSlotCount() const
    {
        return Slots->GetSlotCount();
    }

    NProto::TError Put(
        const TSessionTableSlot& slot,
        TWriteContext& writeContext);

    NProto::TError Update(
        const TSessionTableSlot& slot,
        ui64 slotNo,
        TWriteContext& writeContext);

    NProto::TError Delete(const TString& clientId, TWriteContext& writeContext);

    NProto::TError GetForLookup(
        const TString& clientId,
        TSessionTableSlot* slot) const;
    NProto::TError GetForUpdate(
        const TString& clientId,
        TWriteContext& writeContext,
        TSessionTableSlot* slot,
        ui64* slotNo) const;

    [[nodiscard]] NProto::TError CollectStats(
        TFileSystemShardStats* stats) const;
};

}   // namespace NCloud::NFastShard
