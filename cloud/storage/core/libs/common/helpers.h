#pragma once

#include "public.h"

#include <cloud/storage/core/protos/error.pb.h>

#include <util/system/defaults.h>

namespace NCloud {

////////////////////////////////////////////////////////////////////////////////

// Enum value N stands for bit N - 1, zero stands for no bits.
constexpr ui32 ProtoFlag(int value)
{
    return value ? 1 << (value - 1) : value;
}

template <typename T>
bool HasProtoFlag(ui32 flags, const T flag)
{
    auto iflag = static_cast<ui32>(flag);
    return iflag ? flags & (1 << (iflag - 1)) : false;
}

template <typename T>
void SetProtoFlag(ui32& flags, const T flag)
{
    auto iflag = static_cast<ui32>(flag);
    if (iflag) {
        flags |= 1 << (iflag - 1);
    }
}

template <typename T>
void SetErrorProtoFlag(NProto::TError& error, const T flag)
{
    auto flags = error.GetFlags();
    SetProtoFlag(flags, flag);
    error.SetFlags(flags);
}

}   // namespace NCloud
