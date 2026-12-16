#pragma once

#include "service_ut.h"

#include <cloud/blockstore/libs/storage/protos/volume.pb.h>

#include <functional>
#include <memory>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

struct TLinkStatusFixture
{
    TTestEnv Env{1, 3, 4};
    NActors::TTestActorRuntime& Runtime = Env.GetRuntime();
    const ui32 NodeA;
    const ui32 NodeB;
    TServiceClient A{Runtime, NodeA};
    TServiceClient B{Runtime, NodeB};

    explicit TLinkStatusFixture(NProto::TStorageServiceConfig config = {});

    ui64 SourceTabletId(const TString& diskId);

    NProto::TGetLinkStatusResponse Status(
        const TString& source,
        const TString& target);

    // Hold one matching event and restore the old filter before returning.
    std::unique_ptr<NActors::IEventHandle> HoldMatchingRequest(
        std::function<bool(NActors::IEventHandle&)> match,
        std::function<void()> send);
};

}   // namespace NCloud::NBlockStore::NStorage
