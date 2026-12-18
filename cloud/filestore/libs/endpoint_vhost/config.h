#pragma once

#include "public.h"

#include <cloud/filestore/config/server.pb.h>
#include <cloud/filestore/config/vhost.pb.h>

#include <util/datetime/base.h>
#include <util/generic/vector.h>

namespace NCloud::NFileStore::NVhost {

////////////////////////////////////////////////////////////////////////////////

class TVhostServiceConfig
{
private:
    NProto::TVhostServiceConfig ProtoConfig;

public:
    TVhostServiceConfig(const NProto::TVhostServiceConfig& protoConfig = {})
        : ProtoConfig(protoConfig)
    {}

    TVector<NProto::TServiceEndpoint> GetServiceEndpoints() const;
    TString GetRootKeyringName() const;
    TString GetEndpointsKeyringName() const;
    NCloud::NProto::EEndpointStorageType GetEndpointStorageType() const;
    TString GetEndpointStorageDir() const;
    ui32 GetSocketAccessMode() const;
    bool GetEndpointStorageNotImplementedErrorIsFatal() const;
    const NProto::TLocalServiceConfig* GetLocalServiceConfig() const;

    TString GetHandleOpsQueuePath() const;
    ui32 GetHandleOpsQueueSize() const;
    ui64 GetHandleOpsQueueTotalSizeLimit() const;

    TString GetWriteBackCachePath() const;
    ui64 GetWriteBackCacheMinStateFileSize() const;
    ui64 GetWriteBackCacheTotalSizeLimit() const;
    TDuration GetWriteBackCacheAutomaticFlushPeriod() const;
    TDuration GetWriteBackCacheFlushRetryPeriod() const;
    ui32 GetWriteBackCacheFlushMaxWriteRequestSize() const;
    ui32 GetWriteBackCacheFlushMaxWriteRequestsCount() const;
    ui32 GetWriteBackCacheFlushMaxSumWriteRequestsSize() const;
    ui32 GetWriteBackCacheMaxQueuedFlushBatchesPerNode() const;
    NProto::EWriteBackCacheLockMethod GetWriteBackCacheLockMethod() const;

    TString GetDirectoryHandlesStoragePath() const;
    ui64 GetDirectoryHandlesInitialDataSize() const;
    ui64 GetDirectoryHandlesMaxDataAreaStepSize() const;

    ui32 GetPermanentActorCount() const;
    NProto::ESideChannelType GetSideChannelType() const;
    ui64 GetFileMapMemoryLimit() const;

    TString GetPersistentStateDirectoryPath() const;

    void Dump(IOutputStream& out) const;
    void DumpHtml(IOutputStream& out) const;
};

}   // namespace NCloud::NFileStore::NVhost
