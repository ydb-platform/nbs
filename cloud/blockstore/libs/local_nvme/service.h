#pragma once

#include "public.h"

#include <cloud/blockstore/libs/local_nvme/protos/local_nvme.pb.h>
#include <cloud/blockstore/libs/nvme/public.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/startable.h>
#include <cloud/storage/core/libs/coroutine/public.h>
#include <cloud/storage/core/libs/diagnostics/public.h>

#include <library/cpp/threading/future/fwd.h>

#include <util/generic/fwd.h>

namespace NCloud::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

struct ILocalNVMeService: public IStartable
{
    [[nodiscard]] virtual auto ListNVMeDevices() -> NThreading::TFuture<
        TResultOrError<TVector<NProto::TNVMeDevice>>> = 0;

    [[nodiscard]] virtual auto AcquireNVMeDevice(
        const TString& serialNumber,
        const TString& idempotenceId)
        -> NThreading::TFuture<TResultOrError<NProto::TNVMeDevice>> = 0;

    [[nodiscard]] virtual auto ReleaseNVMeDevice(
        const TString& serialNumber,
        const TString& idempotenceId)
        -> NThreading::TFuture<NProto::TError> = 0;

    // Devices that may still hold client data: acquired ones (including those
    // whose sanitize failed) and ones with an Acquire or Release in progress.
    [[nodiscard]] virtual auto ListDirtyNVMeDevices() -> NThreading::TFuture<
        TResultOrError<TVector<NProto::TNVMeDevice>>> = 0;
};

////////////////////////////////////////////////////////////////////////////////

ILocalNVMeServicePtr CreateLocalNVMeServiceStub();

ILocalNVMeServicePtr CreateLocalNVMeService(
    TLocalNVMeConfigPtr config,
    ILoggingServicePtr logging,
    IMonitoringServicePtr monitoring,
    ILocalNVMeDeviceProviderPtr deviceProvider,
    NNvme::INvmeManagerPtr nvmeManager,
    TExecutorPtr executor,
    ITaskQueuePtr backgroundExecutor);

}   // namespace NCloud::NBlockStore
