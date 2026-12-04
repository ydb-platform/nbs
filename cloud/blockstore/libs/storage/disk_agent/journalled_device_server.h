#pragma once

#include "public.h"

#include <cloud/blockstore/config/disk.pb.h>
#include <cloud/blockstore/libs/storage/disk_agent/model/public.h>
#include <cloud/blockstore/libs/storage/protos/disk.pb.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/diagnostics/public.h>

#include <contrib/ydb/library/actors/core/actorid.h>

#include <library/cpp/threading/future/future.h>

#include <util/generic/hash.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

namespace NActors {
class TActorSystem;
}   // namespace NActors

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

// Owns the TCP server of the journalled devices, the devices and their
// executors. The disk agent actor starts the server when the devices are
// ready and stops it on the poison pill. The actor system also stops it from
// a pre-stop callback, before the daemon stops the file IO service.
// StartServer is called once. Stop can be called many times and from another
// thread: it waits for the start in progress, and the server does not start
// after it.
struct IJournalledDeviceServerProvider
{
    virtual ~IJournalledDeviceServerProvider() = default;

    // Creates and starts the server for the devices that have a journal
    // config. Waits for the journals to restore. Does nothing when there are
    // no such devices or when the provider is stopped.
    virtual NProto::TError StartServer(
        TVector<NProto::TDeviceConfig> devices,
        THashMap<TString, NProto::TJournalConfig> journalConfigs,
        TDeviceClientPtr deviceClient,
        NActors::TActorSystem* actorSystem,
        const NActors::TActorId& diskAgentActorId) = 0;

    virtual void Stop() = 0;

    // Stops the journalled device before the disk agent erases the device
    // under it: the journalled device must not flush its journal to the
    // device that is being erased. Does nothing for a device without a
    // journal and when the server is not running.
    virtual NThreading::TFuture<NProto::TError> StopJournalledDevice(
        const TString& uuid) = 0;

    // Wipes the journal metadata and starts the journalled device with an
    // empty journal. Does nothing for a device without a journal and when
    // the server has not been started. Returns E_REJECTED for a journalled
    // device once the server is stopped.
    virtual NThreading::TFuture<NProto::TError> FormatDeviceJournal(
        const TString& uuid) = 0;
};

////////////////////////////////////////////////////////////////////////////////

IJournalledDeviceServerProviderPtr CreateJournalledDeviceServerProvider(
    TDiskAgentConfigPtr agentConfig,
    ILoggingServicePtr logging);

IJournalledDeviceServerProviderPtr CreateJournalledDeviceServerProviderStub();

}   // namespace NCloud::NBlockStore::NStorage
