#include "inbound_activity.h"

#include <util/generic/algorithm.h>

namespace NCloud::NBlockStore::NCells {

////////////////////////////////////////////////////////////////////////////////

void TCellInboundActivity::PruneLocked(TInstant now)
{
    EraseNodesIf(
        Rows,
        [&](const auto& kv) { return now - kv.second.LastSeen > Ttl; });
}

std::shared_ptr<TCellInboundActivity::TIoCounters> TCellInboundActivity::Record(
    const TString& peer,
    const TString& diskId,
    const TString& clientId,
    TInstant now)
{
    auto guard = Guard(Lock);

    // Prune periodically even if the monitoring page is never opened.
    if (now - LastPruned >= Ttl) {
        PruneLocked(now);
        LastPruned = now;
    }

    auto [it, inserted] = Rows.try_emplace(
        TKey{
            .Peer = peer,
            .DiskId = diskId,
            .ClientId = clientId,
        });
    auto& row = it->second;
    if (inserted || now - row.LastSeen > Ttl) {
        row.Io = std::make_shared<TIoCounters>();
    }
    row.LastSeen = now;
    return row.Io;
}

TVector<TCellInboundActivity::TRow> TCellInboundActivity::Snapshot(TInstant now)
{
    TVector<TRow> rows;

    with_lock (Lock) {
        PruneLocked(now);

        rows.reserve(Rows.size());
        for (const auto& [key, row]: Rows) {
            rows.push_back({
                .Peer = key.Peer,
                .DiskId = key.DiskId,
                .ClientId = key.ClientId,
                .LastSeen = row.LastSeen,
                .ReadRequests = row.Io->Read.load(std::memory_order_relaxed),
                .WriteRequests = row.Io->Write.load(std::memory_order_relaxed),
                .ZeroRequests = row.Io->Zero.load(std::memory_order_relaxed),
            });
        }
    }

    SortBy(
        rows,
        [](const TRow& row) { return TInstant::Max() - row.LastSeen; });
    return rows;
}

}   // namespace NCloud::NBlockStore::NCells
