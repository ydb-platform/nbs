#include "client.h"

#include <cloud/storage/core/libs/common/error.h>

namespace NCloud::NFastShard {

using namespace NProto::NFastShard::NFileSystem;

////////////////////////////////////////////////////////////////////////////////

std::shared_ptr<IFileSystemEndpoint> TFileSystemClient::Connect(
    const TString& host,
    ui16 port)
{
    Y_UNUSED(host, port);
    return nullptr;
}

}   // namespace NCloud::NFastShard
