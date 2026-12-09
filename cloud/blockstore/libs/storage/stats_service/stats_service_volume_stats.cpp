#include "stats_service_actor.h"

#include <cloud/blockstore/libs/storage/api/volume.h>
#include <cloud/blockstore/libs/storage/api/volume_proxy.h>

#include <util/system/hostname.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;
using namespace NKikimr;
using namespace NMonitoring;
using namespace NProto;
using namespace NYdbStats;

////////////////////////////////////////////////////////////////////////////////

void TStatsServiceActor::HandleGetVolumeStats(
    const TEvStatsService::TEvGetVolumeStatsRequest::TPtr& ev,
    const TActorContext& ctx)
{
    for (auto& v: ev->Get()->VolumeStats) {
        const auto& diskId = v.GetDiskId();
        bool isLocal = false;

        // TStatsServiceState::GetVolume returns the same
        // TVolumeStatsInfo-object for disk and its copy
        if (auto* volume = State.GetVolume(diskId)) {
            auto& rdStats = volume->RealDiskStats;

            if (auto it = rdStats.find(diskId); it != rdStats.end()) {
                auto& counters = it->second.BlobLoadCountersDiff;

                v.SetReadBlobCount(counters.ReadBlob.Count);
                v.SetReadBlobBytes(counters.ReadBlob.Bytes);
                v.SetWriteBlobCount(counters.WriteBlob.Count);
                v.SetWriteBlobBytes(counters.WriteBlob.Bytes);

                // Counter difference has been accumulated since the previous
                // stats request and is no longer needed
                counters.Reset();

                // Only volumes running on current node are registered in stats
                // service
                isLocal = true;
            }
        }
        v.SetIsLocal(isLocal);
    }

    auto response = std::make_unique<TEvStatsService::TEvGetVolumeStatsResponse>(
        std::move(ev->Get()->VolumeStats));

    NCloud::Reply(ctx, *ev, std::move(response));
}

}   // namespace NCloud::NBlockStore::NStorage
