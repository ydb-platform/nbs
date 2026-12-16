#pragma once

#include <cloud/blockstore/libs/diagnostics/config.h>
#include <cloud/blockstore/libs/storage/api/stats_service.h>
#include <cloud/blockstore/libs/storage/core/disk_counters.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

template <typename TClient>
void ReportBlobLoad(
    TClient& client,
    const TString& diskId,
    const TBlobIoCounters& load,
    TBlobIoCounters::TCounters patches = {})
{
    auto counters = CreatePartitionDiskCounters(
        EPublishingPolicy::Repl,
        TDiagnosticsConfig{});

    auto& requests = counters->RequestCounters;
    requests.ReadBlob.Count = load.ReadBlob.Count;
    requests.ReadBlob.RequestBytes = load.ReadBlob.Bytes;
    requests.WriteBlob.Count = load.WriteBlob.Count;
    requests.WriteBlob.RequestBytes = load.WriteBlob.Bytes;
    requests.PatchBlob.Count = patches.Count;
    requests.PatchBlob.RequestBytes = patches.Bytes;

    client.SendRequest(
        MakeStorageStatsServiceId(),
        std::make_unique<TEvStatsService::TEvVolumePartCounters>(
            diskId,
            std::move(counters),
            /*VolumeSystemCpu*/ 0,
            /*VolumeUserCpu*/ 0,
            /*HasCheckpoint*/ false,
            NBlobMetrics::TBlobLoadMetrics{},
            NKikimrTabletBase::TMetrics{}));
}

inline void AssertDiskBlobLoad(
    const NProto::TVolumeBalancerDiskStats& stats,
    const TString& diskId,
    const TBlobIoCounters& load)
{
    UNIT_ASSERT_VALUES_EQUAL(diskId, stats.GetDiskId());
    UNIT_ASSERT_VALUES_EQUAL(load.ReadBlob.Count, stats.GetReadBlobCount());
    UNIT_ASSERT_VALUES_EQUAL(load.ReadBlob.Bytes, stats.GetReadBlobBytes());
    UNIT_ASSERT_VALUES_EQUAL(load.WriteBlob.Count, stats.GetWriteBlobCount());
    UNIT_ASSERT_VALUES_EQUAL(load.WriteBlob.Bytes, stats.GetWriteBlobBytes());
}

}   // namespace NCloud::NBlockStore::NStorage
