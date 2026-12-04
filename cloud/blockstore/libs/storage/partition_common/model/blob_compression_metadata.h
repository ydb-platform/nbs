#pragma once

#include <cloud/storage/core/protos/compression.pb.h>

#include <variant>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

struct TNotCompressedBlobMarker
{
};

using TBlobCompressionMetadata = std::
    variant<NCloud::NProto::TBlobCompressionInfo, TNotCompressedBlobMarker>;

}   // namespace NCloud::NBlockStore::NStorage
