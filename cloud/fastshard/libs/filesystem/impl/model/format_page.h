#pragma once

#include "component_registry.h"
#include "page_store.h"

#include <cloud/storage/core/libs/common/error.h>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////
// format page layout

constexpr ui64 DescriptionCapacity = 100;
constexpr ui64 ComponentLayoutCapacity = 256;

struct TFormatPageSlot
{
    ui64 Generation = 0;
    ui64 PageNo = 0;
    // The pages of the component, the format page included.
    ui64 PageCount = 0;
    // The first page of the next component: PageNo + PageCount.
    ui64 NextComponentPageNo = 0;
    EComponentId ComponentId = EComponentId::Invalid;
    ui32 MinVersion = 0;
    ui32 Version = 0;
    char Description[DescriptionCapacity]{};
    // Opaque to the format page: the component parses it.
    char ComponentLayout[ComponentLayoutCapacity]{};
};

static_assert(sizeof(TFormatPageSlot) <= DefaultBlockSize);

////////////////////////////////////////////////////////////////////////////////

class TFormatPage
{
private:
    TFormatPageSlot Slot;
    // The slot which RegisterStart found in the page.
    TFormatPageSlot StoredSlot;
    IPageStorePtr PageStore;

public:
    void Init(ui64 pageNo, IPageStorePtr pageStore);

    /**
     * Sets the layout of the component which RegisterStart writes.
     *
     * @param pageCount - The number of the pages of the component, the format
     *  page included.
     * @param componentLayout - Component-specific layout, at most
     *  ComponentLayoutCapacity bytes.
     */
    void SetLayout(ui64 pageCount, TStringBuf componentLayout);

    /**
     * Returns the component-specific layout which the previous start of the
     * component wrote, i.e. the one RegisterStart found in the page before
     * rewriting it. All zeros if the page was empty.
     *
     * @return - ComponentLayoutCapacity bytes.
     */
    [[nodiscard]] TStringBuf GetStoredComponentLayout() const;

    NProto::TError RegisterStart(
        EComponentId componentId,
        ui32 minVersion,
        ui32 version,
        TStringBuf description,
        TWriteContext& writeContext);

    [[nodiscard]] TString Describe() const;
};

}   // namespace NCloud::NFastShard
