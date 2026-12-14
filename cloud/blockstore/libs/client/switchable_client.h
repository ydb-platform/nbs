#pragma once

#include <cloud/blockstore/libs/service/public.h>

#include <cloud/blockstore/libs/service/service.h>

#include <cloud/storage/core/libs/diagnostics/public.h>

#include <functional>

namespace NCloud::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

struct ISwitchableBlockStore: public IBlockStore
{
    // Called before switching starts. All incoming requests for reading and
    // writing data are not started immediately after that, but are saved in
    // memory storage.
    virtual void BeforeSwitching() = 0;

    // Switches to a new client. All new received requests are redirected to the
    // new client.
    virtual void Switch(
        IBlockStorePtr newClient,
        const TString& newDiskId,
        const TString& newSessionId) = 0;

    // It is called after an attempt to switch to a new client. If the attempt
    // was successful, all requests stored in the temporary storage are
    // redirected to the new client. If the attempt was unsuccessful and
    // Switch() was not called, the requests stored in the temporary storage are
    // redirected to the original client.
    virtual void AfterSwitching() = 0;
};

////////////////////////////////////////////////////////////////////////////////

// Disk names are unique only within a cell. An empty cell uses the local path.
struct TSessionLocation
{
    TString DiskId;
    TString CellId;
};

struct ISessionSwitcher
{
    virtual ~ISessionSwitcher() = default;

    virtual void SwitchSession(
        const TSessionLocation& source,
        const TSessionLocation& target) = 0;
};

////////////////////////////////////////////////////////////////////////////////

// A registered endpoint can recover a failed remount on another cell.
using TMountVolumeRecoveryHandler =
    std::function<NThreading::TFuture<NProto::TMountVolumeResponse>(
        TCallContextPtr,
        NProto::TMountVolumeResponse)>;

// ISwitchableBlockStore is used for dynamic switching between clients. By
// default, all requests are sent to the first client. After switching to the
// second client using the Switch() method, the read/write/zero requests start
// being sent to the second client, and the sessionId and diskId fields in
// requests are updated with new values. The remaining requests types continue
// to be sent to the first client. The redirection of requests and switching are
// performed without locking, with atomic variables.
// Only one switch can be made during the lifetime.

ISwitchableBlockStorePtr CreateSwitchableClient(
    ILoggingServicePtr logging,
    ISessionSwitcherWeakPtr sessionSwitcher,
    TString diskId,
    IBlockStorePtr client,
    TString cellId,
    TMountVolumeRecoveryHandler mountRecoveryHandler);

////////////////////////////////////////////////////////////////////////////////

// It allows to automate calls BeforeSwitching() and AfterSwitching() for
// ISwitchableBlockStore.

class TSessionSwitchingGuard;
using TSessionSwitchingGuardPtr = std::shared_ptr<TSessionSwitchingGuard>;

TSessionSwitchingGuardPtr CreateSessionSwitchingGuard(
    ISwitchableBlockStorePtr switchableDataClient);

////////////////////////////////////////////////////////////////////////////////

}   // namespace NCloud::NBlockStore
