#include "async_client.h"

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

TFileSystemAsyncClient::TFileSystemAsyncClient() = default;

NThreading::TFuture<IFileSystemAsyncEndpointPtr>
TFileSystemAsyncClient::Connect(
    const TString& host,
    ui16 port)
{
    Y_UNUSED(host, port);
    return NThreading::MakeFuture<IFileSystemAsyncEndpointPtr>(nullptr);
}

}   // namespace NCloud::NFastShard
