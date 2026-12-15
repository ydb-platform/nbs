#pragma once

#include "public.h"

#include <cloud/blockstore/libs/client/session.h>

#include <cloud/storage/core/libs/diagnostics/public.h>

namespace NCloud::NBlockStore::NClient {

////////////////////////////////////////////////////////////////////////////////
// The scheme of switching to a new session at runtime is as follows:
//
// 1. Create and mount the destination session.
// 2. Publish it in SwitchableSession so new I/O uses the destination.
// 3. Disable automatic remounts on the source session.
// 4. Switch the source SwitchableClient so queued I/O and retries from the
//    source DurableClient are forwarded to the destination SwitchableClient.
// 5. If an old I/O request returns E_BS_INVALID_SESSION, SwitchableSession
//    retries it through the current session.
// 6. Wait for in-flight requests to leave the source session before unmounting
//    it. An already started source mount can still complete.
/*
Diagram
         Vhost
           |
           v
        Endpoint
           |
           v
    SwitchableSession
           |        \
           X         \----------------\
           |                          |
           v                          v
        Session                   new Session
           |                          |
           v                          v
     ValidationClient          ValidationClient
           |                          |
           v                          v
     ThrottlingClient          ThrottlingClient
           |                          |
           v                          v
     EncryptionClient          EncryptionClient
           |                          |
           v                          v
      DurableClient             DurableClient
           |                          |
           v                          v
   DataIntegrityClient         DataIntegrityClient
           |                          |
           v                          v
    SwitchableClient   --->  new SwitchableClient
           |                          |
           X                          |
           |                          |
           v                          v
    StorageDataClient          StorageDataClient
           |                          |
           v                          v
       IStorage                    IStorage
*/

struct ISwitchableSession: public ISession
{
    virtual NThreading::TFuture<void> SwitchSession(
        const TString& newDiskId,
        const TString& newSessionId,
        ISessionPtr newSession,
        ISwitchableBlockStorePtr newSwitchableClient) = 0;
};

// Creates a wrapper session that allows you to switch to another session at
// runtime.
ISwitchableSessionPtr CreateSwitchableSession(
    ILoggingServicePtr logging,
    ISchedulerPtr scheduler,
    TString diskId,
    ISessionPtr session,
    ISwitchableBlockStorePtr switchableClient);

////////////////////////////////////////////////////////////////////////////////

}   // namespace NCloud::NBlockStore::NClient
