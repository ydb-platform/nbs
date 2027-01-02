#pragma once

#include "component.h"
#include "page_store.h"
#include "persistent_hash_table.h"

#include <cloud/fastshard/libs/filesystem/iface/fs.h>

#include <cloud/storage/core/libs/common/error.h>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////
// name table layout

constexpr ui32 NameTableLayoutMinVersion = 1;
constexpr ui32 NameTableLayoutVersion = 1;

constexpr ui64 NameSlotSize = 48;
constexpr ui32 NameCapacity = 36;
constexpr ui64 NameTableSize = 512_MB;

struct TNameTableSlot
{
    char Name[NameCapacity];
    ui64 NodeId;
};

static_assert(sizeof(TNameTableSlot) <= NameSlotSize);

////////////////////////////////////////////////////////////////////////////////

// The component-specific layout stored in the format page.
struct TNameTableLayout
{
    TComponentPageRange Slots;
};

////////////////////////////////////////////////////////////////////////////////

using TNameTableBase = TComponentBase<
    EComponentId::NameTable,
    NameTableLayoutMinVersion,
    NameTableLayoutVersion>;
class TNameTable: public TNameTableBase
{
private:
    using THt = TPersistentHashTable<TStringBuf, TNameTableSlot>;
    TNameTableSlot Tombstone{};
    std::unique_ptr<THt> Slots;

public:
    [[nodiscard]] static ui64 CalcRequiredPageCount(
        ui64 nodesPerGroup,
        ui32 pageSize);

    ui64 Init(ui64 nodesPerGroup, ui64 firstPageNo, IPageStorePtr pageStore);

    [[nodiscard]] ui64 GetSlotCount() const
    {
        return Slots->GetSlotCount();
    }

    NProto::TError
    Put(const TString& name, ui64 nodeId, TWriteContext& writeContext);

    NProto::TError Delete(const TString& name, TWriteContext& writeContext);

    NProto::TError GetForLookup(const TString& name, ui64* nodeId) const;
    NProto::TError GetForUpdate(
        const TString& name,
        TWriteContext& writeContext,
        ui64* nodeId) const;

    [[nodiscard]] NProto::TError CollectStats(
        TFileSystemShardStats* stats) const;
};

}   // namespace NCloud::NFastShard
