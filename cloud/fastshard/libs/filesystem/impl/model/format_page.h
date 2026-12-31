#pragma once

#include "component_registry.h"
#include "page_store.h"

#include <cloud/storage/core/libs/common/error.h>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////
// format page layout

constexpr ui64 DescriptionCapacity = 100;

struct TFormatPageSlot
{
    ui64 Generation = 0;
    ui64 PageNo = 0;
    EComponentId ComponentId = EComponentId::Invalid;
    ui32 MinVersion = 0;
    ui32 Version = 0;
    char Description[DescriptionCapacity]{};
};

static_assert(sizeof(TFormatPageSlot) <= DefaultBlockSize);

////////////////////////////////////////////////////////////////////////////////

class TFormatPage
{
private:
    TFormatPageSlot Slot;
    IPageStorePtr PageStore;

public:
    void Init(ui64 pageNo, IPageStorePtr pageStore);

    NProto::TError RegisterStart(
        EComponentId componentId,
        ui32 minVersion,
        ui32 version,
        TStringBuf description,
        TWriteContext& writeContext);

    [[nodiscard]] TString Describe() const;
};

}   // namespace NCloud::NFastShard
