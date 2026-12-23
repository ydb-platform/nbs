#pragma once

#include <cloud/blockstore/config/disk.pb.h>
#include <cloud/blockstore/libs/service/storage.h>
#include <cloud/blockstore/libs/storage/disk_agent/model/public.h>

#include <cloud/storage/core/libs/common/startable.h>
#include <cloud/storage/core/libs/diagnostics/public.h>
#include <cloud/storage/core/libs/rdma/iface/public.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <util/system/hostname.h>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

class IMultiAgentWriteHandler;

struct TOldRequestCounters
{
    NMonitoring::TDynamicCounters::TCounterPtr Delayed = {};
    NMonitoring::TDynamicCounters::TCounterPtr Rejected = {};
};

struct TRdmaTargetConfig
{
    bool RejectLateRequests = false;
    TString Host = "::";
    ui32 Port = 10020;
    ui32 WorkerThreads = 1;

    TRdmaTargetConfig(bool rejectLateRequests, NProto::TRdmaTarget target)
        : RejectLateRequests(rejectLateRequests)
    {
        auto& endpoint = target.GetEndpoint();

        if (auto& host = endpoint.GetHost()) {
            Host = host;
        }

        if (auto port = endpoint.GetPort()) {
            Port = port;
        }

        if (target.HasWorkerThreads()) {
            WorkerThreads = target.GetWorkerThreads();
        }
    }
};

using TRdmaTargetConfigPtr = std::shared_ptr<TRdmaTargetConfig>;

struct IRdmaTarget: IStartable
{
    virtual NProto::TError DeviceSecureEraseStart(
        const TString& deviceUUID) = 0;
    virtual void DeviceSecureEraseFinish(
        const TString& deviceUUID,
        const NProto::TError& error) = 0;
};

using IRdmaTargetPtr = std::shared_ptr<IRdmaTarget>;

IRdmaTargetPtr CreateRdmaTarget(
    TRdmaTargetConfigPtr rdmaTargetConfig,
    TOldRequestCounters oldRequestCounters,
    ILoggingServicePtr logging,
    NCloud::NStorage::NRdma::IServerPtr server,
    TDeviceClientPtr deviceClient,
    IMultiAgentWriteHandlerPtr multiAgentWriteHandler,
    TVector<TString> devices);

}   // namespace NCloud::NBlockStore::NStorage
