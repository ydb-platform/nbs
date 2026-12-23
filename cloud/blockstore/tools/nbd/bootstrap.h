#pragma once

#include "private.h"

#include <cloud/blockstore/libs/client/public.h>
#include <cloud/blockstore/libs/common/public.h>
#include <cloud/blockstore/libs/diagnostics/public.h>
#include <cloud/blockstore/libs/nbd/public.h>
#include <cloud/blockstore/libs/service/public.h>

#include <cloud/storage/core/libs/common/public.h>
#include <cloud/storage/core/libs/coroutine/public.h>

#include <cloud/storage/core/libs/grpc/public.h>

#include <library/cpp/logger/log.h>

#include <util/network/socket.h>

namespace NCloud::NBlockStore::NBD {

////////////////////////////////////////////////////////////////////////////////

class TBootstrap
{
private:
    const TOptionsPtr Options;

    NClient::TClientAppConfigPtr ClientConfig;

    ITimerPtr Timer;
    ISchedulerPtr Scheduler;

    ILoggingServicePtr Logging;
    TLog GrpcLog;
    IMonitoringServicePtr Monitoring;
    IRequestStatsPtr RequestStats;
    IVolumeStatsPtr VolumeStats;
    IServerStatsPtr ClientStats;
    IStatsUpdaterPtr StatsUpdater;
    ICertificateProviderPtr CertificateProvider;

    NClient::IClientPtr Client;
    IBlockStorePtr ClientEndpoint;
    NClient::ISessionPtr Session;

    ITaskQueuePtr LongRunningTaskExecutor;
    TExecutorPtr DeviceExecutor;

    IServerPtr NbdServer;
    IDevicePtr NbdDevice;

    ui64 BlocksCount = 0;
    ui32 BlockSize = 0;

public:
    TBootstrap(TOptionsPtr options);
    ~TBootstrap();

    void Init();

    void Start();
    void Stop();

private:
    void InitLWTrace();

    void InitClientConfig();

    void InitNullClient();
    void InitControlClient();
    void InitClientSession();

    void StartNbdServer(TNetworkAddress listenAddress);
    void StopNbdServer();

    void StartNbdEndpoint();
    void StopNbdEndpoint();
};

}   // namespace NCloud::NBlockStore::NBD
