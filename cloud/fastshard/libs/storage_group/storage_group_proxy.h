#pragma once

#include "storage_group.h"

#include <cloud/fastshard/libs/common/context.h>

#include <cloud/storage/core/libs/common/error.h>

#include <util/generic/strbuf.h>

#include <memory>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

// Member of storage group.
struct IDeviceProxy
{
    virtual ~IDeviceProxy() = default;

    virtual TStringBuf GetDeviceUUID() const = 0;

    // Returns journal state device had upon acquire.
    virtual TResultOrError<NProto::TDeviceJournalState> Acquire(
        TFastShardContext& ctx,
        ui64 generation) = 0;

    virtual NProto::TError Release(
        TFastShardContext& ctx,
        ui64 generation) = 0;

    // Acquires device, initializes blank one, validates existing.
    // Returns journal state device had upon acquire.
    virtual TResultOrError<NProto::TDeviceJournalState> Init(
        TFastShardContext& ctx,
        ui32 groupType,
        ui64 generation) = 0;

    // Largest write lsn acked so far.
    virtual ui64 GetLastAckedLsn() const = 0;

    virtual NProto::TError Write(
        TFastShardContext& ctx,
        const NProto::TWriteLogRecordRequest& request) = 0;

    virtual NProto::TError Read(
        TFastShardContext& ctx,
        const NProto::TReadPagesRequest& request,
        NProto::TReadPagesResponse* response) = 0;

    virtual NProto::TError ReadJournalTail(
        TFastShardContext& ctx,
        ui64 afterLsn,
        ui32 maxRecords,
        NProto::TReadJournalTailResponse* response) = 0;

    virtual NProto::TError AdvanceLsnLowWatermark(
        TFastShardContext& ctx,
        ui64 lsn) = 0;

    virtual ui64 GetPageCount() const = 0;
};

using IDeviceProxyPtr = std::shared_ptr<IDeviceProxy>;

////////////////////////////////////////////////////////////////////////////////

IDeviceProxyPtr CreateDeviceProxy(
    TStorageDevice device,
    TStorageGroupConfig config,
    ITimerPtr timer);

}   // namespace NCloud::NFastShard
