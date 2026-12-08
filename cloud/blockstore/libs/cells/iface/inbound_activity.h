#pragma once

#include <util/datetime/base.h>
#include <util/digest/multi.h>
#include <util/generic/hash.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/system/spinlock.h>

#include <atomic>
#include <memory>

namespace NCloud::NBlockStore::NCells {

////////////////////////////////////////////////////////////////////////////////

// Recent inter-cell mounts, keyed by peer, disk and client. The request carries
// the target cell id, so the peer address identifies where it came from.
// Rows expire after Ttl without another mount.
class TCellInboundActivity
{
public:
    struct TKey
    {
        TString Peer;
        TString DiskId;
        TString ClientId;

        bool operator==(const TKey& other) const = default;
    };

    struct TKeyHash
    {
        size_t operator()(const TKey& key) const
        {
            return MultiHash(key.Peer, key.DiskId, key.ClientId);
        }
    };

    // The service actor increments these; monitoring reads them concurrently.
    struct TIoCounters
    {
        std::atomic<ui64> Read = 0;
        std::atomic<ui64> Write = 0;
        std::atomic<ui64> Zero = 0;
    };

    struct TRow
    {
        TString Peer;
        TString DiskId;
        TString ClientId;
        TInstant LastSeen;
        ui64 ReadRequests = 0;
        ui64 WriteRequests = 0;
        ui64 ZeroRequests = 0;
    };

    // rows unseen for this long are pruned
    static constexpr TDuration Ttl = TDuration::Minutes(5);

    // Returns the counters to retain on the mounted client.
    [[nodiscard]] std::shared_ptr<TIoCounters> Record(
        const TString& peer,
        const TString& diskId,
        const TString& clientId,
        TInstant now);

    // the rows still within the TTL at `now`, most-recently-seen first;
    // prunes the expired ones as a side effect
    [[nodiscard]] TVector<TRow> Snapshot(TInstant now);

private:
    struct TEntry
    {
        TInstant LastSeen;
        std::shared_ptr<TIoCounters> Io;
    };

    TAdaptiveLock Lock;
    THashMap<TKey, TEntry, TKeyHash> Rows;
    TInstant LastPruned;

    void PruneLocked(TInstant now);
};

}   // namespace NCloud::NBlockStore::NCells
