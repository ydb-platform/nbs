#include "tablet_client.h"

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

void TTabletClient::UpdateRdmaConnection(
    const TString& fileSystemId,
    NCloud::NStorage::NRdma::IClientEndpointPtr endpoint,
    ui64 fileSystemEventSourceId)
{
    auto& shard = Shards[GetShardIndex(fileSystemId)];

    // the previous endpoint is released outside the lock
    TRdmaConnection connection = {
        .Endpoint = std::move(endpoint),
        .FileSystemEventSourceId = fileSystemEventSourceId};

    TLightWriteGuard guard(shard.Lock);

    if (connection.Endpoint) {
        const size_t size = shard.RdmaConnections.size();
        std::swap(shard.RdmaConnections[fileSystemId], connection);
        if (shard.RdmaConnections.size() != size) {
            RdmaConnectionCount.fetch_add(1, std::memory_order_relaxed);
        }
        return;
    }

    auto it = shard.RdmaConnections.find(fileSystemId);
    if (it != shard.RdmaConnections.end()) {
        std::swap(it->second, connection);
        shard.RdmaConnections.erase(it);
        RdmaConnectionCount.fetch_sub(1, std::memory_order_relaxed);
    }
}

bool TTabletClient::HasRdmaConnection(const TString& fileSystemId) const
{
    if (!RdmaConnectionCount.load(std::memory_order_relaxed)) {
        return false;
    }

    const auto& shard = Shards[GetShardIndex(fileSystemId)];
    TLightReadGuard guard(shard.Lock);
    return shard.RdmaConnections.contains(fileSystemId);
}

size_t TTabletClient::GetShardIndex(const TString& fileSystemId)
{
    return THash<TString>()(fileSystemId) % ShardCount;
}

TTabletClient::TRdmaConnection TTabletClient::FindRdmaConnection(
    const TString& fileSystemId) const
{
    if (!RdmaConnectionCount.load(std::memory_order_relaxed)) {
        return {};
    }

    const auto& shard = Shards[GetShardIndex(fileSystemId)];
    TLightReadGuard guard(shard.Lock);
    const auto* connection = shard.RdmaConnections.FindPtr(fileSystemId);
    return connection ? *connection : TRdmaConnection();
}

}   // namespace NCloud::NFileStore::NStorage
