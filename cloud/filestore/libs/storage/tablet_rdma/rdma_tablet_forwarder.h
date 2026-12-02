#pragma once

#include <contrib/ydb/library/actors/core/actor.h>

#include <util/datetime/base.h>

#include <memory>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

// Actor that receives a tablet's responses to RDMA-injected requests and
// resolves their promises. A tablet has one and stops it with a poison pill
// when it dies. requestTimeout of zero disables the timeout.
std::unique_ptr<NActors::IActor> CreateRdmaTabletForwarderActor(
    TDuration requestTimeout);

}   // namespace NCloud::NFileStore::NStorage
