#include "disk_agent_state.h"

#include "journalled_device_server.h"
#include "rdma_target.h"
#include "spdk_initializer.h"
#include "storage_initializer.h"

#include <cloud/blockstore/libs/common/block_checksum.h>
#include <cloud/blockstore/libs/common/iovector.h>
#include <cloud/blockstore/libs/diagnostics/block_digest.h>
#include <cloud/blockstore/libs/diagnostics/critical_events.h>
#include <cloud/blockstore/libs/diagnostics/profile_log.h>
#include <cloud/blockstore/libs/kikimr/events.h>
#include <cloud/blockstore/libs/rdma/config.h>
#include <cloud/blockstore/libs/service/request_helpers.h>
#include <cloud/blockstore/libs/service/storage.h>
#include <cloud/blockstore/libs/spdk/iface/env.h>
#include <cloud/blockstore/libs/spdk/iface/target.h>
#include <cloud/blockstore/libs/storage/core/config.h>
#include <cloud/blockstore/libs/storage/disk_agent/model/config.h>
#include <cloud/blockstore/libs/storage/disk_common/monitoring_utils.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/format.h>
#include <cloud/storage/core/libs/common/future_helper.h>
#include <cloud/storage/core/libs/common/proto_helpers.h>
#include <cloud/storage/core/libs/common/sglist.h>
#include <cloud/storage/core/libs/common/task_queue.h>
#include <cloud/storage/core/libs/common/thread.h>
#include <cloud/storage/core/libs/common/timer.h>
#include <cloud/storage/core/libs/common/verify.h>

#include <library/cpp/monlib/service/pages/templates.h>

#include <util/string/join.h>
#include <util/system/fs.h>
#include <util/system/hostname.h>

#include <algorithm>

namespace NCloud::NBlockStore::NStorage {

using namespace NThreading;

using TInitializeResult = TDiskAgentState::TInitializeResult;

namespace {

////////////////////////////////////////////////////////////////////////////////

void ToDeviceStats(
    const TString& uuid,
    const TString& name,
    const TStorageIoStats& ioStats,
    NProto::TDeviceStats& stats)
{
    stats.SetDeviceUUID(uuid);
    stats.SetDeviceName(name);
    stats.SetBytesRead(AtomicGet(ioStats.BytesRead));
    stats.SetNumReadOps(AtomicGet(ioStats.NumReadOps));
    stats.SetBytesWritten(AtomicGet(ioStats.BytesWritten));
    stats.SetNumWriteOps(AtomicGet(ioStats.NumWriteOps));
    stats.SetBytesZeroed(AtomicGet(ioStats.BytesZeroed));
    stats.SetNumZeroOps(AtomicGet(ioStats.NumZeroOps));
    stats.SetNumEraseOps(AtomicGet(ioStats.NumEraseOps));

    stats.SetErrors(AtomicGet(ioStats.Errors));

    auto& buckets = *stats.MutableHistogramBuckets();
    buckets.Reserve(TStorageIoStats::BUCKETS_COUNT);
    for (int i = 0; i != TStorageIoStats::BUCKETS_COUNT; ++i) {
        if (auto value = AtomicGet(ioStats.Buckets[i])) {
            auto& bucket = *buckets.Add();
            bucket.SetValue(TStorageIoStats::Limits[i].MicroSeconds());
            bucket.SetCount(value);
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

NProto::TReadDeviceBlocksResponse ConvertToReadDeviceBlocksResponse(
    NProto::TReadBlocksResponse data)
{
    NProto::TReadDeviceBlocksResponse response;

    response.MutableError()->Swap(data.MutableError());
    response.MutableBlocks()->Swap(data.MutableBlocks());
    if (data.HasChecksum()) {
        response.MutableChecksum()->Swap(data.MutableChecksum());
    }

    return response;
}

////////////////////////////////////////////////////////////////////////////////

struct TCollectStatsContext
{
    TPromise<NProto::TAgentStats> Promise = NewPromise<NProto::TAgentStats>();

    TVector<TString> Ids;
    TVector<NSpdk::TDeviceIoStats> Stats;
    TVector<TVector<TBucketInfo>> Buckets;

    TAtomic RemainingRequests;

    const ui32 InitErrorsCount;

    TCollectStatsContext(
            size_t deviceCount,
            ui32 initErrorsCount)
        : Ids(deviceCount)
        , Stats(deviceCount)
        , Buckets(deviceCount)
        , RemainingRequests(deviceCount * 2) // stats & buckets per device
        , InitErrorsCount(initErrorsCount)
    {}

    void OnBuckets(size_t index, TVector<TBucketInfo> buckets)
    {
        Buckets[index] = std::move(buckets);

        if (AtomicDecrement(RemainingRequests) == 0) {
            OnFinish();
        }
    }

    void OnStats(size_t index, NSpdk::TDeviceIoStats stats)
    {
        Stats[index] = stats;

        if (AtomicDecrement(RemainingRequests) == 0) {
            OnFinish();
        }
    }

    void OnError(size_t index)
    {
        Ids[index].clear();

        if (AtomicDecrement(RemainingRequests) == 0) {
            OnFinish();
        }
    }

    void OnFinish()
    {
        NProto::TAgentStats agentStats;
        agentStats.SetInitErrorsCount(InitErrorsCount);

        auto& deviceStats = *agentStats.MutableDeviceStats();
        deviceStats.Reserve(Ids.size());

        for (size_t i = 0; i != Ids.size(); ++i) {
            if (Ids[i].empty()) {
                continue;
            }

            auto& stats = *deviceStats.Add();

            stats.SetDeviceUUID(Ids[i]);

            stats.SetBytesRead(Stats[i].BytesRead);
            stats.SetNumReadOps(Stats[i].NumReadOps);
            stats.SetBytesWritten(Stats[i].BytesWritten);
            stats.SetNumWriteOps(Stats[i].NumWriteOps);

            auto& buckets = *stats.MutableHistogramBuckets();
            buckets.Reserve(Buckets[i].size());
            for (auto [value, count]: Buckets[i]) {
                auto& bucket = *buckets.Add();
                bucket.SetValue(value);
                bucket.SetCount(count);
            }
        }

        Promise.SetValue(std::move(agentStats));
    }
};

////////////////////////////////////////////////////////////////////////////////

TVector<IProfileLog::TBlockInfo> ComputeDigest(
    const IBlockDigestGenerator& generator,
    const TSgList& sglist,
    const ui64 startIndex)
{
    TVector<IProfileLog::TBlockInfo> blockInfos;
    blockInfos.reserve(sglist.size());

    ui64 blockIndex = startIndex;
    for (TBlockDataRef ref: sglist) {
        const auto digest = generator.ComputeDigest(blockIndex, ref);

        if (digest.Defined()) {
            blockInfos.push_back({blockIndex, *digest});
        }

        ++blockIndex;
    }

    return blockInfos;
}

TVector<IProfileLog::TBlockInfo> ComputeDigest(
    const IBlockDigestGenerator& generator,
    const NProto::TWriteBlocksRequest& req,
    ui32 blockSize,
    TStringBuf buffer)
{
    const ui64 bytesCount = CalculateBytesCount(req, blockSize);
    if (bytesCount % blockSize != 0) {
        Y_DEBUG_ABORT_UNLESS(false);
        return {};
    }

    const bool shouldCalcDigests = generator.ShouldProcess(
        req.GetStartIndex(),
        bytesCount / blockSize,
        blockSize);

    if (!shouldCalcDigests) {
        return {};
    }

    TSgList sglist;
    if (buffer) {
        sglist = {{buffer.data(), buffer.size()}};
    } else {
        sglist = GetSgList(req);
    }

    auto sglistOrError = SgListNormalize(std::move(sglist), blockSize);
    if (HasError(sglistOrError)) {
        Y_DEBUG_ABORT_UNLESS(false);
        return {};
    }

    return ComputeDigest(
        generator,
        sglistOrError.GetResult(),
        req.GetStartIndex());
}

TVector<IProfileLog::TBlockInfo> ComputeDigest(
    const IBlockDigestGenerator& generator,
    const NProto::TZeroBlocksRequest& req,
    ui32 blockSize)
{
    const bool shouldCalcDigests = generator.ShouldProcess(
        req.GetStartIndex(),
        req.GetBlocksCount(),
        blockSize);

    if (!shouldCalcDigests) {
        return {};
    }

    TVector<IProfileLog::TBlockInfo> blockInfos;
    for (ui32 i = 0; i < req.GetBlocksCount(); ++i) {
        const auto blockIndex = req.GetStartIndex() + i;
        const auto digest = generator.ComputeDigest(
            blockIndex,
            TBlockDataRef::CreateZeroBlock(blockSize)
        );

        if (digest.Defined()) {
            blockInfos.push_back({blockIndex, *digest});
        }
    }

    return blockInfos;
}

TVector<IProfileLog::TBlockInfo> ComputeDigest(
    const IBlockDigestGenerator& generator,
    const NProto::TReadDeviceBlocksRequest& req,
    const TSgList& sglist)
{
    const bool shouldCalcDigests = generator.ShouldProcess(
        req.GetStartIndex(),
        req.GetBlocksCount(),
        req.GetBlockSize());

    if (!shouldCalcDigests) {
        return {};
    }

    return ComputeDigest(generator, sglist, req.GetStartIndex());
}

NProto::TError CompareConfigs(
    TVector<NProto::TDeviceConfig> expectedConfigs,
    TVector<NProto::TDeviceConfig> actualConfigs)
{
    if (expectedConfigs.size() != actualConfigs.size()) {
        return MakeError(E_ARGUMENT, "device count mismatch");
    }

    auto byId = [](const auto& lhs, const auto& rhs)
    {
        return lhs.GetDeviceUUID() < rhs.GetDeviceUUID();
    };

    Sort(expectedConfigs, byId);
    Sort(actualConfigs, byId);

    auto equals = [](const auto& lhs, const auto& rhs, auto... by)
    {
        return (... && (std::invoke(by, lhs) == std::invoke(by, rhs)));
    };

    auto [it1, it2] = std::ranges::mismatch(
        expectedConfigs,
        actualConfigs,
        [&](const auto& expected, const auto& actual)
        {
            return equals(
                expected,
                actual,
                &NProto::TDeviceConfig::GetBlocksCount,
                &NProto::TDeviceConfig::GetBlockSize,
                &NProto::TDeviceConfig::GetPhysicalOffset,
                &NProto::TDeviceConfig::GetSerialNumber,
                &NProto::TDeviceConfig::GetPoolName,
                &NProto::TDeviceConfig::GetDeviceName);
        });

    if (it1 != expectedConfigs.end()) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder() << "device config mismatch expected:\n"
                             << *it1 << "\nactual:\n"
                             << *it2 << "\n");
    }

    return {};
}

TResultOrError<TDiskAgentState::TPreparePathsResult>
ProcessConfigsAfterInitialization(
    const TVector<NProto::TDeviceConfig>& deviceConfigs,
    TInitializeStorageResult result)
{
    if (result.ConfigMismatchErrors) {
        return MakeError(
            E_ARGUMENT,
            JoinSeq("; ", result.ConfigMismatchErrors));
    }

    auto error = CompareConfigs(deviceConfigs, result.Configs);
    if (HasError(error)) {
        return error;
    }

    return TDiskAgentState::TPreparePathsResult{
        .Configs = std::move(result.Configs),
        .Devices = std::move(result.Devices),
        .Stats = std::move(result.Stats),
    };
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TDiskAgentState::TDiskAgentState(
        TStorageConfigPtr storageConfig,
        TDiskAgentConfigPtr agentConfig,
        NSpdk::ISpdkEnvPtr spdk,
        ICachingAllocatorPtr allocator,
        IStorageProviderPtr storageProvider,
        IProfileLogPtr profileLog,
        IBlockDigestGeneratorPtr blockDigestGenerator,
        ILoggingServicePtr logging,
        NCloud::NStorage::NRdma::IServerPtr rdmaServer,
        NNvme::INvmeManagerPtr nvmeManager,
        TRdmaTargetConfigPtr rdmaTargetConfig,
        TOldRequestCounters oldRequestCounters,
        IMultiAgentWriteHandlerPtr multiAgentWriteHandler,
        ITaskQueuePtr backgroundThreadPool,
        IJournalledDeviceServerProviderPtr journalledDeviceServerProvider)
    : StorageConfig(std::move(storageConfig))
    , AgentConfig(std::move(agentConfig))
    , Spdk(std::move(spdk))
    , Allocator(std::move(allocator))
    , StorageProvider(std::move(storageProvider))
    , ProfileLog(std::move(profileLog))
    , BlockDigestGenerator(std::move(blockDigestGenerator))
    , MultiAgentWriteHandler(std::move(multiAgentWriteHandler))
    , Logging(std::move(logging))
    , Log(Logging->CreateLog("BLOCKSTORE_DISK_AGENT"))
    , RdmaServer(std::move(rdmaServer))
    , NvmeManager(std::move(nvmeManager))
    , RdmaTargetConfig(std::move(rdmaTargetConfig))
    , OldRequestCounters(std::move(oldRequestCounters))
    , BackgroundThreadPool(std::move(backgroundThreadPool))
    , JournalledDeviceServerProvider(std::move(journalledDeviceServerProvider))
{
}

TStorageAdapterPtr TDiskAgentState::GetDeviceStorageAdapter(
    const TString& uuid,
    const TString& clientId,
    const NProto::EVolumeAccessMode accessMode) const
{
    return AgentConfig->GetAcquireRequired()
        ? GetDeviceStorageAdapterImpl(uuid, clientId, accessMode)
        : GetDeviceStorageAdapterImpl(uuid);
}

TStorageAdapterPtr TDiskAgentState::GetDeviceStorageAdapterImpl(
    const TString& uuid,
    const TString& clientId,
    const NProto::EVolumeAccessMode accessMode) const
{
    auto [result, error] =
        DeviceClient->AccessDevice(uuid, clientId, accessMode);

    CheckError(error);

    return result;
}

TStorageAdapterPtr TDiskAgentState::GetDeviceStorageAdapterImpl(
    const TString& uuid) const
{
    auto [result, error] = DeviceClient->AccessDevice(uuid);

    CheckError(error);

    return result;
}

const TString& TDiskAgentState::GetDeviceName(const TString& uuid) const
{
    auto it = Devices.find(uuid);
    if (it == Devices.cend()) {
        STORAGE_THROW_SERVICE_ERROR(E_NOT_FOUND)
            << "Device " << uuid.Quote() << " not found";
    }

    return it->second.Config.GetDeviceName();
}

const NProto::TDeviceConfig* TDiskAgentState::FindDeviceConfig(
    const TString& uuid) const
{
    const auto* device = Devices.FindPtr(uuid);
    if (!device) {
        return nullptr;
    }

    return &device->Config;
}

TVector<NProto::TDeviceConfig> TDiskAgentState::GetDevices() const
{
    TVector<NProto::TDeviceConfig> devices;
    devices.reserve(Devices.size());

    for (const auto& kv: Devices) {
        devices.push_back(kv.second.Config);
    }

    return devices;
}

TVector<NProto::TDeviceConfig> TDiskAgentState::GetEnabledDevices() const
{
    TVector<NProto::TDeviceConfig> devices;
    devices.reserve(Devices.size());

    for (const auto& [uuid, state]: Devices) {
        if (DeviceClient->IsDeviceEnabled(uuid)) {
            devices.push_back(state.Config);
        }
    }

    return devices;
}

TVector<TString> TDiskAgentState::GetDeviceIds() const
{
    TVector<TString> uuids;
    uuids.reserve(Devices.size());

    for (const auto& [_, d]: Devices) {
        uuids.push_back(d.Config.GetDeviceUUID());
    }

    return uuids;
}

TVector<TString> TDiskAgentState::GetDeviceIdsByPath(const TString& path)
{
    TVector<TString> result;
    for (const auto& [uuid, device]: Devices) {
        if (device.Config.GetDeviceName() == path) {
            result.emplace_back(uuid);
        }
    }
    return result;
}

TVector<NProto::TDeviceConfig> TDiskAgentState::GetDevicesByPath(
    std::span<const TString> paths)
{
    THashSet<TString> pathsSet(paths.begin(), paths.end());

    TVector<NProto::TDeviceConfig> result;
    for (const auto& [uuid, device]: Devices) {
        if (pathsSet.contains(device.Config.GetDeviceName())) {
            result.emplace_back(device.Config);
        }
    }
    return result;
}

ui32 TDiskAgentState::GetDevicesCount() const
{
    return Devices.size();
}

TFuture<TInitializeResult> TDiskAgentState::InitSpdkStorage()
{
    return InitializeSpdk(AgentConfig, Spdk, Allocator)
        .Apply(
            [this](const TFuture<TInitializeSpdkResult>& future)
            {
                TInitializeSpdkResult r = UnsafeExtractValue(future);

                InitErrorsCount = r.Errors.size();

                SpdkTarget = std::move(r.SpdkTarget);

                for (size_t i = 0; i != r.Configs.size(); ++i) {
                    const auto& config = r.Configs[i];

                    TDeviceState device{
                        .Config = config,
                    };

                    Devices.emplace(config.GetDeviceUUID(), std::move(device));
                }

                return TInitializeResult{
                    .Configs = std::move(r.Configs),
                    .Devices = std::move(r.Devices),
                    .Errors = std::move(r.Errors)};
            });
}

TFuture<TInitializeResult> TDiskAgentState::InitAioStorage()
{
    return InitializeStorage(
               Logging->CreateLog("BLOCKSTORE_DISK_AGENT"),
               StorageConfig,
               AgentConfig,
               StorageProvider,
               NvmeManager)
        .Apply(
            [this]   //
            (const TFuture<TInitializeStorageResult>& future)
            {
                TInitializeStorageResult r = UnsafeExtractValue(future);

                InitErrorsCount = r.Errors.size();

                Y_ABORT_UNLESS(
                    r.Configs.size() == r.Devices.size() &&
                    r.Configs.size() == r.Stats.size());

                for (size_t i = 0; i != r.Configs.size(); ++i) {
                    const auto& config = r.Configs[i];

                    TDeviceState device{
                        .Config = config,
                        .Stats = std::move(r.Stats[i])};

                    Devices.emplace(config.GetDeviceUUID(), std::move(device));
                }

                return TInitializeResult{
                    .Configs = std::move(r.Configs),
                    .Devices = std::move(r.Devices),
                    .Errors = std::move(r.Errors),
                    .ConfigMismatchErrors = std::move(r.ConfigMismatchErrors),
                    .DevicesWithSuspendedIO =
                        std::move(r.DevicesWithSuspendedIO),
                    .LostDevicesIds = std::move(r.LostDevicesIds),
                    .JournalledDevices = std::move(r.JournalledDevices),
                    .Guard = std::move(r.Guard)};
            });
}

void TDiskAgentState::InitRdmaTarget()
{
    if (RdmaServer && RdmaTargetConfig) {
        TVector<TString> devices;

        for (auto& [uuid, state]: Devices) {
            auto* endpoint = state.Config.MutableRdmaEndpoint();
            endpoint->SetHost(RdmaTargetConfig->Host);
            endpoint->SetPort(RdmaTargetConfig->Port);

            devices.emplace_back(uuid);
        }

        RdmaTarget = CreateRdmaTarget(
            RdmaTargetConfig,
            OldRequestCounters,
            Logging,
            RdmaServer,
            DeviceClient,
            MultiAgentWriteHandler,
            std::move(devices));

        RdmaTarget->Start();
    }
}

TFuture<TInitializeResult> TDiskAgentState::Initialize()
{
    auto future = Spdk ? InitSpdkStorage() : InitAioStorage();

    return future.Apply(
        [this](const TFuture<TInitializeResult>& future) mutable
        {
            TInitializeResult r = UnsafeExtractValue(future);

            TDuration ioTimeout;
            if (!AgentConfig->GetDeviceIOTimeoutsDisabled()) {
                ioTimeout = AgentConfig->GetDeviceIOTimeout();
            }

            TVector<std::pair<TString, TStorageAdapterPtr>>
                uuidToStorageAdapter(Reserve(Devices.size()));
            for (size_t i = 0; i < r.Configs.size(); ++i) {
                auto storageAdapter = std::make_shared<TStorageAdapter>(
                    std::move(r.Devices[i]),
                    r.Configs[i].GetBlockSize(),
                    false,   // normalize
                    ioTimeout,
                    AgentConfig->GetShutdownTimeout());

                uuidToStorageAdapter.emplace_back(
                    r.Configs[i].GetDeviceUUID(),
                    std::move(storageAdapter));
            }

            DeviceClient = std::make_shared<TDeviceClient>(
                AgentConfig->GetReleaseInactiveSessionsTimeout(),
                std::move(uuidToStorageAdapter),
                Logging->CreateLog("BLOCKSTORE_DISK_AGENT"),
                AgentConfig->GetKickOutOldClientsEnabled());

            InitRdmaTarget();

            if (AgentConfig->GetDisableBrokenDevices()) {
                for (const auto& uuid: r.DevicesWithSuspendedIO) {
                    SuspendDevice(uuid);
                }
            }

            RestoreSessions(
                *DeviceClient,
                THashSet<TString>{
                    r.LostDevicesIds.begin(),
                    r.LostDevicesIds.end()});

            for (const auto& [uuid, deviceState]: Devices) {
                AttachedPaths.emplace(deviceState.Config.GetDeviceName());
            }

            return r;
        });
}

TFuture<NProto::TAgentStats> TDiskAgentState::CollectStats()
{
    if (!Spdk) {
        NProto::TAgentStats stats;
        stats.SetInitErrorsCount(InitErrorsCount);

        auto& ds = *stats.MutableDeviceStats();
        ds.Reserve(Devices.size());

        for (const auto& [id, device]: Devices) {
            ToDeviceStats(
                id,
                device.Config.GetDeviceName(),
                *device.Stats,
                *ds.Add());
        }

        return MakeFuture(std::move(stats));
    }

    auto context = std::make_shared<TCollectStatsContext>(
        Devices.size(),
        InitErrorsCount);

    size_t i = 0;
    for (const auto& [id, device]: Devices) {
        const size_t index = i++;

        context->Ids[index] = device.Config.GetDeviceUUID();

        const auto& deviceName = device.Config.GetDeviceName();

        Spdk->GetDeviceIoStats(deviceName).Subscribe([=] (const auto& future) {
            try {
                context->OnStats(index, future.GetValue());
            } catch (...) {
                context->OnError(index);
            }
        });

        Spdk->GetHistogramBuckets(deviceName)
            .Subscribe(
                [context, index]   //
                (const TFuture<TVector<TBucketInfo>>& future)
                {
                    try {
                        context->OnBuckets(index, UnsafeExtractValue(future));
                    } catch (...) {
                        context->OnError(index);
                    }
                });
    }

    return context->Promise;
}

void TDiskAgentState::CheckIfDeviceIsDisabled(
    const TString& uuid,
    const TString& clientId)
{
    auto ec = DeviceClient->GetDeviceIOErrorCode(uuid);
    if (!ec) {
        return;
    }

    if (GetErrorKind(MakeError(*ec)) != EErrorKind::ErrorRetriable) {
        STORAGE_ERROR(
            "[" << uuid << "/" << clientId
                << "] Device disabled. Drop request.");

        ReportDisabledDeviceError(uuid);
    } else {
        STORAGE_TRACE(
            "[" << uuid << "/" << clientId
                << "] Device suspended. Reject request.");
    }

    STORAGE_THROW_SERVICE_ERROR(*ec) << "Device disabled";
}

TFuture<NProto::TReadDeviceBlocksResponse> TDiskAgentState::Read(
    TInstant now,
    NProto::TReadDeviceBlocksRequest request)
{
    CheckIfDeviceIsDisabled(
        request.GetDeviceUUID(),
        request.GetHeaders().GetClientId());

    const auto& device = GetDeviceStorageAdapter(
        request.GetDeviceUUID(),
        request.GetHeaders().GetClientId(),
        NProto::VOLUME_ACCESS_READ_ONLY);

    auto readRequest = std::make_shared<NProto::TReadBlocksRequest>();
    readRequest->MutableHeaders()->CopyFrom(request.GetHeaders());
    readRequest->SetStartIndex(request.GetStartIndex());
    readRequest->SetBlocksCount(request.GetBlocksCount());

    auto result = device->ReadBlocks(
        now,
        MakeIntrusive<TCallContext>(),
        std::move(readRequest),
        request.GetBlockSize(),
        {} // no data buffer
    );

    if (!StorageConfig->GetUseTestBlockDigestGenerator()) {
        return result.Apply(
            [](const TFuture<NProto::TReadBlocksResponse>& future)
            {
                return ConvertToReadDeviceBlocksResponse(
                    UnsafeExtractValue(future));
            });
    }

    return result.Apply(
        [request,
         generator = BlockDigestGenerator,
         profileLog = ProfileLog]   //
        (const TFuture<NProto::TReadBlocksResponse>& future)
        {
            auto response =
                ConvertToReadDeviceBlocksResponse(UnsafeExtractValue(future));

            auto blockInfos = ComputeDigest(
                *generator,
                request,
                GetSgList(response.GetBlocks()));

            Y_DEBUG_ABORT_UNLESS(blockInfos);

            if (blockInfos) {
                profileLog->Write({
                    .DiskId = request.GetDeviceUUID(),
                    .Ts = Now(),
                    .Request =
                        IProfileLog::TSysReadWriteRequestBlockInfos{
                            .RequestType = ESysRequestType::ReadDeviceBlocks,
                            .BlockInfos = std::move(blockInfos),
                            .CommitId = 0,
                        },
                });
            }

            return response;
        });
}

void TDiskAgentState::WriteProfileLog(
    TInstant now,
    const TString& uuid,
    const NProto::TWriteBlocksRequest& req,
    ui32 blockSize,
    TStringBuf buffer)
{
    auto blockInfos =
        ComputeDigest(*BlockDigestGenerator, req, blockSize, buffer);
    if (!blockInfos) {
        return;
    }

    ProfileLog->Write({
        .DiskId = uuid,
        .Ts = now,
        .Request = IProfileLog::TSysReadWriteRequestBlockInfos{
            .RequestType = ESysRequestType::WriteDeviceBlocks,
            .BlockInfos = std::move(blockInfos),
            .CommitId = 0,
        },
    });
}

void TDiskAgentState::WriteProfileLog(
    TInstant now,
    const TString& uuid,
    const NProto::TZeroBlocksRequest& req,
    ui32 blockSize)
{
    auto blockInfos = ComputeDigest(*BlockDigestGenerator, req, blockSize);
    if (!blockInfos) {
        return;
    }

    ProfileLog->Write({
        .DiskId = uuid,
        .Ts = now,
        .Request = IProfileLog::TSysReadWriteRequestBlockInfos{
            .RequestType = ESysRequestType::ZeroDeviceBlocks,
            .BlockInfos = std::move(blockInfos),
            .CommitId = 0,
        },
    });
}

TFuture<NProto::TWriteDeviceBlocksResponse> TDiskAgentState::Write(
    TInstant now,
    NProto::TWriteDeviceBlocksRequest request)
{
    auto writeRequest = std::make_shared<NProto::TWriteBlocksRequest>();
    writeRequest->MutableHeaders()->CopyFrom(request.GetHeaders());
    writeRequest->SetStartIndex(request.GetStartIndex());
    writeRequest->MutableBlocks()->Swap(request.MutableBlocks());
    if (request.HasChecksum()) {
        writeRequest->MutableChecksums()->Add()->CopyFrom(
            request.GetChecksum());
    }

    return WriteBlocks(
        now,
        request.GetDeviceUUID(),
        std::move(writeRequest),
        request.GetBlockSize(),
        {}  // buffer
    );
}

TFuture<NProto::TWriteDeviceBlocksResponse> TDiskAgentState::WriteBlocks(
    TInstant now,
    const TString& deviceUUID,
    std::shared_ptr<NProto::TWriteBlocksRequest> request,
    ui32 blockSize,
    TStringBuf buffer)
{
    CheckIfDeviceIsDisabled(
        deviceUUID,
        request->GetHeaders().GetClientId());

    const auto& device = GetDeviceStorageAdapter(
        deviceUUID,
        request->GetHeaders().GetClientId(),
        NProto::VOLUME_ACCESS_READ_WRITE);

    WriteProfileLog(
        now,
        deviceUUID,
        *request,
        blockSize,
        buffer);

    auto result = device->WriteBlocks(
        now,
        MakeIntrusive<TCallContext>(),
        std::move(request),
        blockSize,
        buffer);

    return result.Apply(
        [] (const auto& future) {
            NProto::TWriteDeviceBlocksResponse response;

            *response.MutableError() = future.GetValue().GetError();

            return response;
        });
}

TFuture<NProto::TZeroDeviceBlocksResponse> TDiskAgentState::WriteZeroes(
    TInstant now,
    NProto::TZeroDeviceBlocksRequest request)
{
    CheckIfDeviceIsDisabled(
        request.GetDeviceUUID(),
        request.GetHeaders().GetClientId());

    const auto& device = GetDeviceStorageAdapter(
        request.GetDeviceUUID(),
        request.GetHeaders().GetClientId(),
        NProto::VOLUME_ACCESS_READ_WRITE);

    auto zeroRequest = std::make_shared<NProto::TZeroBlocksRequest>();
    zeroRequest->SetStartIndex(request.GetStartIndex());
    zeroRequest->SetBlocksCount(request.GetBlocksCount());

    WriteProfileLog(
        now,
        request.GetDeviceUUID(),
        *zeroRequest,
        request.GetBlockSize());

    auto result = device->ZeroBlocks(
        now,
        MakeIntrusive<TCallContext>(),
        std::move(zeroRequest),
        request.GetBlockSize());

    return result.Apply(
        [] (const auto& future) {
            NProto::TZeroDeviceBlocksResponse response;

            *response.MutableError() = future.GetValue().GetError();

            return response;
        });
}

TFuture<NProto::TError> TDiskAgentState::SecureErase(
    const TString& uuid,
    TInstant now)
{
    const auto& device = GetDeviceStorageAdapterImpl(uuid);
    const auto& sessionInfo = DeviceClient->GetWriterSession(uuid);
    if (sessionInfo.Id
            && sessionInfo.LastActivityTs
                + AgentConfig->GetReleaseInactiveSessionsTimeout() > now)
    {
        ReportAcquiredDiskEraseAttempt(
            {{"device", uuid}, {"client", sessionInfo.Id}});

        STORAGE_THROW_SERVICE_ERROR(E_INVALID_STATE)
            << "Device " << uuid.Quote()
            << " already acquired by client " << sessionInfo.Id;
    }

    if (AgentConfig->GetDeviceEraseMethod() == NProto::DEVICE_ERASE_METHOD_NONE) {
        return MakeFuture(NProto::TError());
    }

    auto onDeviceSecureEraseFinish =
        [weakRdmaTarget = std::weak_ptr<IRdmaTarget>(RdmaTarget),
         uuid](const TFuture<NProto::TError>& future)
    {
        // The device has been secure erased and now a new client can use it.
        if (auto rdmaTarget = weakRdmaTarget.lock()) {
            rdmaTarget->DeviceSecureEraseFinish(uuid, future.GetValue());
        }
    };

    if (RdmaTarget) {
        auto error = RdmaTarget->DeviceSecureEraseStart(uuid);
        if (HasError(error)) {
            return MakeFuture(std::move(error));
        }
    }

    const auto method = AgentConfig->GetDeviceEraseMethod();

    //
    // Stop the journalled device before the erase. The erase destroys
    // the journal, so format the journal after the erase: that starts
    // the journalled device with an empty one. After a failed erase
    // the journalled device stays stopped
    //

    return JournalledDeviceServerProvider->StopJournalledDevice(uuid)
        .Apply(
            [device, method](const TFuture<NProto::TError>& future)
            {
                auto error = future.GetValue();
                if (HasError(error)) {
                    return MakeFuture(std::move(error));
                }

                return device->EraseDevice(method);
            })
        .Apply(
            [provider = JournalledDeviceServerProvider,
             uuid](const TFuture<NProto::TError>& future)
            {
                auto error = future.GetValue();
                if (HasError(error)) {
                    return MakeFuture(std::move(error));
                }

                return provider->FormatDeviceJournal(uuid);
            })
        .Subscribe(std::move(onDeviceSecureEraseFinish));
}

TFuture<NProto::TChecksumDeviceBlocksResponse> TDiskAgentState::Checksum(
    TInstant now,
    NProto::TChecksumDeviceBlocksRequest request)
{
    Y_UNUSED(now);

    const auto& device = GetDeviceStorageAdapter(
        request.GetDeviceUUID(),
        request.GetHeaders().GetClientId(),
        NProto::VOLUME_ACCESS_READ_ONLY);

    // TODO: Pass checksum request down to the device to avoid data copying
    auto readRequest = std::make_shared<NProto::TReadBlocksRequest>();
    readRequest->MutableHeaders()->CopyFrom(request.GetHeaders());
    // Reset the optimization flag just in case.
    readRequest->MutableHeaders()->SetOptimizeNetworkTransfer(
        NProto::EOptimizeNetworkTransfer::NO_OPTIMIZATION);

    readRequest->SetStartIndex(request.GetStartIndex());
    readRequest->SetBlocksCount(request.GetBlocksCount());

    auto result = device->ReadBlocks(
        now,
        MakeIntrusive<TCallContext>(),
        std::move(readRequest),
        request.GetBlockSize(),
        {}   // no data buffer
    );

    return result.Apply(
        [](const TFuture<NProto::TReadBlocksResponse>& future)
        {
            auto data = UnsafeExtractValue(future);
            NProto::TChecksumDeviceBlocksResponse response;

            if (HasError(data.GetError())) {
                *response.MutableError() = data.GetError();
            } else if (data.HasChecksum()) {
                response.SetChecksum(data.GetChecksum().GetChecksum());
            } else {
                TBlockChecksum checksum;
                for (const auto& buffer: data.GetBlocks().GetBuffers()) {
                    checksum.Extend(buffer.data(), buffer.size());
                }
                response.SetChecksum(checksum.GetValue());
            }

            return response;
        });
}

void TDiskAgentState::CheckIOTimeouts(TInstant now)
{
    for (auto& x: Devices) {
        auto [storageAdapter, error] = DeviceClient->AccessDevice(x.first);
        if (HasError(error)) {
            continue;
        }
        storageAdapter->CheckIOTimeouts(now);
    }
}

TDeviceClient::TSessionInfo TDiskAgentState::GetWriterSession(
    const TString& uuid) const
{
    return DeviceClient->GetWriterSession(uuid);
}

TVector<TDeviceClient::TSessionInfo> TDiskAgentState::GetReaderSessions(
    const TString& uuid) const
{
    return DeviceClient->GetReaderSessions(uuid);
}

bool TDiskAgentState::AcquireDevices(
    const TVector<TString>& uuids,
    const TString& clientId,
    TInstant now,
    NProto::EVolumeAccessMode accessMode,
    ui64 mountSeqNumber,
    const TString& diskId,
    ui32 volumeGeneration)
{
    if (PartiallySuspended) {
        EnsureAccessToDevices(uuids, clientId, accessMode);
    }

    auto [updated, error] = DeviceClient->AcquireDevices(
        uuids,
        clientId,
        now,
        accessMode,
        mountSeqNumber,
        diskId,
        volumeGeneration);

    Y_DEBUG_ABORT_UNLESS(
        !PartiallySuspended || !updated,
        "We shouldn't update the sessions config if disk agent is in partially "
        "suspended state.");

    CheckError(error);

    return updated;
}

void TDiskAgentState::ReleaseDevices(
    const TVector<TString>& uuids,
    const TString& clientId,
    const TString& diskId,
    ui32 volumeGeneration)
{
    if (PartiallySuspended) {
        STORAGE_THROW_SERVICE_ERROR(E_REJECTED)
            << "Disk agent is partially suspended. Can't "
               "release any sessions at this state.";
    }

    CheckError(DeviceClient->ReleaseDevices(
        uuids,
        clientId,
        diskId,
        volumeGeneration));
}

void TDiskAgentState::DisableDevice(const TString& uuid)
{
    DeviceClient->DisableDevice(uuid);
}

void TDiskAgentState::SuspendDevice(const TString& uuid)
{
    STORAGE_INFO("Suspend device " << uuid);
    DeviceClient->SuspendDevice(uuid);
}

void TDiskAgentState::EnableDevice(const TString& uuid)
{
    DeviceClient->EnableDevice(uuid);
}

bool TDiskAgentState::IsDeviceDisabled(const TString& uuid) const
{
    return DeviceClient->IsDeviceDisabled(uuid);
}

bool TDiskAgentState::IsDeviceAttached(const TString& uuid) const
{
    const auto* d = Devices.FindPtr(uuid);
    if (!d) {
        return false;
    }

    return IsPathAttached(d->Config.GetDeviceName());
}

bool TDiskAgentState::IsPathAttached(const TString& path) const
{
    return AttachedPaths.contains(path);
}

bool TDiskAgentState::IsDeviceSuspended(const TString& uuid) const
{
    return DeviceClient->IsDeviceSuspended(uuid);
}

void TDiskAgentState::ReportDisabledDeviceError(const TString& uuid)
{
    if (auto* d = Devices.FindPtr(uuid)) {
        d->Stats->OnError();
    }
}

void TDiskAgentState::StopTarget()
{
    if (SpdkTarget) {
        SpdkTarget->Stop();
    }

    if (RdmaTarget) {
        RdmaTarget->Stop();
    }
}

void TDiskAgentState::SetPartiallySuspended(bool partiallySuspended)
{
    PartiallySuspended = partiallySuspended;
}

bool TDiskAgentState::GetPartiallySuspended() const
{
    return PartiallySuspended;
}

void TDiskAgentState::RestoreSessions(
    TDeviceClient& client,
    const THashSet<TString>& lostDevicesIds) const
{
    const TString storagePath = StorageConfig->GetCachedDiskAgentSessionsPath();
    const TString agentPath = AgentConfig->GetCachedSessionsPath();
    const TString& path = agentPath.empty() ? storagePath : agentPath;

    if (path.empty()) {
        STORAGE_INFO("Session cache is not configured.");
        return;
    }

    if (!NFs::Exists(path)) {
        STORAGE_INFO("Session cache is empty.");
        return;
    }

    try {
        NProto::TDiskAgentDeviceSessionCache proto;

        ParseProtoTextFromFileRobust(path, proto);

        auto& sessions = *proto.MutableSessions();

        STORAGE_INFO("Found " << sessions.size()
            << " sessions in the session cache: " << JoinSeq(" ", sessions));

        int errors = 0;

        for (auto& session: sessions) {
            TVector<TString> uuids(
                std::make_move_iterator(session.MutableDeviceIds()->begin()),
                std::make_move_iterator(session.MutableDeviceIds()->end()));

            EraseIf(uuids, [&] (const auto& uuid) {
                return lostDevicesIds.contains(uuid);
            });

            const auto [_, error] = client.AcquireDevices(
                uuids,
                session.GetClientId(),
                TInstant::MicroSeconds(session.GetLastActivityTs()),
                session.GetReadOnly() ? NProto::VOLUME_ACCESS_READ_ONLY
                                      : NProto::VOLUME_ACCESS_READ_WRITE,
                session.GetMountSeqNumber(),
                session.GetDiskId(),
                session.GetVolumeGeneration());

            if (HasError(error)) {
                ++errors;

                STORAGE_ERROR("Can't restore session "
                    << session.GetClientId().Quote() << " from the cache: "
                    << FormatError(error));

                client.ReleaseDevices(
                    uuids,
                    session.GetClientId(),
                    session.GetDiskId(),
                    session.GetVolumeGeneration());
            }
        }

        if (errors) {
            ReportDiskAgentSessionCacheRestoreError(
                "some sessions have not recovered");
        }
    } catch (...) {
        STORAGE_ERROR("Can't restore sessions from the cache: "
            << CurrentExceptionMessage());
        ReportDiskAgentSessionCacheRestoreError();
    }
}

void TDiskAgentState::EnsureAccessToDevices(
    const TVector<TString>& uuids,
    const TString& clientId,
    NProto::EVolumeAccessMode accessMode) const
{
    for (const TString& uuid: uuids) {
        auto [_, error] =
            DeviceClient->AccessDevice(uuid, clientId, accessMode);
        if (HasError(error)) {
            STORAGE_THROW_SERVICE_ERROR(E_REJECTED)
                << "Disk agent is partially suspended. "
                   "Can't acquire previously not acquired "
                   "devices. Access returned an error: "
                << FormatError(error);
        }
    }
}

TVector<NProto::TDiskAgentDeviceSession> TDiskAgentState::GetSessions() const
{
    return DeviceClient->GetSessions();
}

TFuture<void> TDiskAgentState::DetachPaths(const TVector<TString>& paths)
{
    if (!paths) {
        return MakeFuture();
    }

    TVector<TStorageAdapterPtr> storageAdaptersToDrop;

    for (const auto& path: paths) {
        if (!AttachedPaths.contains(path)) {
            continue;
        }
        auto uuids = GetDeviceIdsByPath(path);

        for (const auto& uuid: uuids) {
            auto storageAdapter = DeviceClient->DetachDevice(uuid);
            Y_DEBUG_ABORT_UNLESS(storageAdapter);
            if (!storageAdapter) {
                continue;
            }
            storageAdaptersToDrop.emplace_back(std::move(storageAdapter));
        }

        AttachedPaths.erase(path);
    }

    return BackgroundThreadPool->Execute(
        [Log = Logging->CreateLog("BLOCKSTORE_DISK_AGENT"),
         storageAdaptersToDrop = std::move(storageAdaptersToDrop)]() mutable
        {
            auto timer = CreateWallClockTimer();

            for (const auto& storageAdapter: storageAdaptersToDrop) {
                auto requestsRemained = storageAdapter->Shutdown(timer);
                if (requestsRemained) {
                    STORAGE_WARN(
                        "remained " << requestsRemained
                                    << " requests in device after detach");
                }
            }

            storageAdaptersToDrop.clear();
        });
}

auto TDiskAgentState::PreparePaths(TVector<TString> pathsToAttach)
    -> TFuture<TResultOrError<TPreparePathsResult>>
{
    if (!pathsToAttach) {
        return MakeFuture<TResultOrError<TPreparePathsResult>>(
            TPreparePathsResult{});
    }

    return BackgroundThreadPool->Execute(
        [agentConfig = AgentConfig,
         devices = GetDevicesByPath(pathsToAttach),
         log = Logging->CreateLog("BLOCKSTORE_DISK_AGENT"),

         nvmeManager = NvmeManager,
         storageProvider = StorageProvider,
         storageConfig = StorageConfig,
         pathsToAttach = std::move(pathsToAttach)]() mutable
        {
            auto future = InitializePaths(
                std::move(log),
                storageConfig,
                agentConfig,
                storageProvider,
                nvmeManager,
                pathsToAttach);

            return future.Apply(
                [devices = std::move(devices)]   //
                (const NThreading::TFuture<TInitializeStorageResult>& f)
                {
                    return ProcessConfigsAfterInitialization(
                        devices,
                        UnsafeExtractValue(f));
                });
        });
}

void TDiskAgentState::AttachPaths(
    TVector<NProto::TDeviceConfig> configs,
    TVector<IStoragePtr> devices,
    TVector<TStorageIoStatsPtr> stats)
{
    TDuration ioTimeout;
    if (!AgentConfig->GetDeviceIOTimeoutsDisabled()) {
        ioTimeout = AgentConfig->GetDeviceIOTimeout();
    }

    for (size_t i = 0; i < devices.size(); ++i) {
        auto& device = devices[i];
        auto& config = configs[i];
        auto& stat = stats[i];

        auto* d = Devices.FindPtr(config.GetDeviceUUID());
        if (!d) {
            continue;
        }

        if (d->Config.HasRdmaEndpoint()) {
            config.MutableRdmaEndpoint()->CopyFrom(d->Config.GetRdmaEndpoint());
        }
        d->Config = std::move(config);
        d->Stats = std::move(stat);
        auto storageAdapter = std::make_shared<TStorageAdapter>(
            std::move(device),
            d->Config.GetBlockSize(),
            false,   // normalize
            ioTimeout,
            AgentConfig->GetShutdownTimeout());
        DeviceClient->AttachDevice(
            d->Config.GetDeviceUUID(),
            std::move(storageAdapter));
        AttachedPaths.emplace(d->Config.GetDeviceName());
    }
}

}   // namespace NCloud::NBlockStore::NStorage
