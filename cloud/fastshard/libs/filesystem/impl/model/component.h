#pragma once

#include "component_registry.h"
#include "format_page.h"
#include "page_store.h"

#include <cloud/storage/core/libs/common/error.h>

#include <util/generic/vector.h>
#include <util/string/builder.h>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

struct IComponent
{
    virtual ~IComponent() = default;

    [[nodiscard]] virtual TString Describe() const = 0;
    virtual NProto::TError CheckFormat(TWriteContext& writeContext) = 0;
};

////////////////////////////////////////////////////////////////////////////////

// A persistent structure of a component: its pages.
struct TComponentPageRange
{
    ui64 FirstPageNo = 0;
    ui64 PageCount = 0;
};

////////////////////////////////////////////////////////////////////////////////

//
// Builds the description of a component and its component-specific layout:
// the page ranges of its persistent structures in the order of registration.
//

class TDescriptionBuilder
{
private:
    TStringBuilder S;
    TVector<TComponentPageRange> Ranges;

public:
    explicit TDescriptionBuilder(EComponentId componentId)
    {
        S << "C=" << GetComponentName(componentId)
            << " I=" << static_cast<ui32>(componentId);
    }

    TDescriptionBuilder& RegisterRange(
        const TStringBuf label,
        ui64 firstPageNo,
        ui64 pageCount)
    {
        S << " O[" << label << "]=" << firstPageNo;
        Ranges.push_back({.FirstPageNo = firstPageNo, .PageCount = pageCount});
        return *this;
    }

    TString Build() const
    {
        return S;
    }

    TString BuildLayout() const
    {
        return TString(
            reinterpret_cast<const char*>(Ranges.data()),
            Ranges.size() * sizeof(TComponentPageRange));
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
    // format page upon CheckFormat.
    //

    void RegisterLayout(const TDescriptionBuilder& debuilder, ui64 pageCount)
    {
        Description = debuilder.Build();
        FormatPage.SetLayout(pageCount, debuilder.BuildLayout());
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
