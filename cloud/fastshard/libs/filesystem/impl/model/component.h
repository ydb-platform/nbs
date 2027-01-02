#pragma once

#include "component_registry.h"
#include "format_page.h"
#include "page_store.h"

#include <cloud/storage/core/libs/common/error.h>

#include <util/string/builder.h>

#include <type_traits>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

struct IComponent
{
    virtual ~IComponent() = default;

    [[nodiscard]] virtual TString Describe() const = 0;
    virtual NProto::TError CheckFormat(TWriteContext& writeContext) = 0;
};

////////////////////////////////////////////////////////////////////////////////

// The pages of a persistent structure of a component. The components keep
// them in their layout structs, see TComponentBase::RegisterLayout.
struct TComponentPageRange
{
    ui64 FirstPageNo = 0;
    ui64 PageCount = 0;
};

////////////////////////////////////////////////////////////////////////////////

class TDescriptionBuilder
{
private:
    TStringBuilder S;

public:
    explicit TDescriptionBuilder(EComponentId componentId)
    {
        S << "C=" << GetComponentName(componentId)
            << " I=" << static_cast<ui32>(componentId);
    }

    TDescriptionBuilder& RegisterOffset(const TStringBuf label, ui64 offset)
    {
        S << " O[" << label << "]=" << offset;
        return *this;
    }

    TString Build() const
    {
        return S;
    }
};

////////////////////////////////////////////////////////////////////////////////

template <EComponentId ComponentId, ui32 MinVersion, ui32 Version>
class TComponentBase: public IComponent
{
protected:
    static constexpr EComponentId Id = ComponentId;

    TFormatPage FormatPage;
    TString Description;

    //
    // Called at the end of Init: the description and the layout get into the
    // format page upon CheckFormat. TLayout is the component's own struct,
    // the format page stores its bytes as they are - a reader parses them by
    // copying them into the same struct.
    //

    template <typename TLayout>
    void RegisterLayout(
        const TDescriptionBuilder& debuilder,
        ui64 pageCount,
        const TLayout& layout)
    {
        static_assert(std::is_trivially_copyable_v<TLayout>);
        static_assert(sizeof(TLayout) <= ComponentLayoutCapacity);

        Description = debuilder.Build();
        FormatPage.SetLayout(
            pageCount,
            {reinterpret_cast<const char*>(&layout), sizeof(layout)});
    }

public:
    [[nodiscard]] TString Describe() const override
    {
        return FormatPage.Describe();
    }

    NProto::TError CheckFormat(TWriteContext& writeContext) override
    {
        return FormatPage.RegisterStart(
            ComponentId,
            MinVersion,
            Version,
            Description,
            writeContext);
    }
};

}   // namespace NCloud::NFastShard
