#pragma once

#include "public.h"

#include "config.h"

#include <cloud/fastshard/public/api/protos/device.pb.h>

#include <cloud/fastshard/libs/journal/iface/public.h>
#include <cloud/fastshard/libs/sn/iface/storage_node.h>
#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/startable.h>
#include <cloud/storage/core/libs/coroutine/public.h>

namespace NCloud::NJournalled {

////////////////////////////////////////////////////////////////////////////////

struct IServerBackend : public IStartable
{
    virtual ~IServerBackend() = default;

#define SERVICE_DECLARE_METHODS(name, ...)                            \
    [[nodiscard]] virtual auto name(NProto::T##name##Request request) \
        -> NThreading::TFuture<NProto::T##name##Response> = 0;        \
    // JOURNAL_DECLARE_DESCRIBE_REQUEST

    SN_METHODS(SERVICE_DECLARE_METHODS)

#undef SERVICE_DECLARE_METHODS

    // Stops the journalled device, so that it does not write to the storage
    // under it. The device does not serve requests until
    // FormatDeviceJournal, and FormatDevice is rejected with E_REJECTED.
    // Returns E_REJECTED when the device is being formatted. Does nothing
    // and returns S_FALSE for a device the service does not know.
    [[nodiscard]] virtual auto StopDevice(TString deviceUUID)
        -> NThreading::TFuture<NProto::TError> = 0;

    // Wipes the journal metadata of the device and starts the device with
    // an empty journal. A device without a journal is only restarted. Unlike
    // FormatDevice does not check the access to the device. Does nothing and
    // returns S_FALSE for a device the service does not know.
    [[nodiscard]] virtual auto FormatDeviceJournal(TString deviceUUID)
        -> NThreading::TFuture<NProto::TError> = 0;
};

////////////////////////////////////////////////////////////////////////////////

struct IJournalledDeviceFactory
{
    virtual ~IJournalledDeviceFactory() = default;

    virtual TResultOrError<IJournalledDevicePtr> Create(
        const TJournalledDeviceConfig& config) = 0;
};

////////////////////////////////////////////////////////////////////////////////

IServerBackendPtr CreateService(
    TExecutorPtr executor,
    IDeviceManagerPtr deviceManager,
    IJournalledDeviceFactoryPtr journalledDeviceFactory,
    TVector<TJournalledDeviceConfig> journalledDeviceConfigs,
    ui32 restoreConcurrency);

}   // namespace NCloud::NJournalled
