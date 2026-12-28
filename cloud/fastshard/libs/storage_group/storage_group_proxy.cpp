#include "storage_group_proxy.h"

#include "storage_group_helpers.h"
#include "storage_group_impl.h"

#include <cloud/storage/core/libs/common/zeroes.h>

#include <silk/fibers/sequencer.h>
#include <silk/util/logger.h>

#include <util/digest/city.h>
#include <util/generic/string.h>
#include <util/string/builder.h>

#include <cstring>
#include <memory>
#include <utility>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

ui64 HashDeviceUUID(TStringBuf deviceUUID)
{
    return CityHash64(deviceUUID.data(), deviceUUID.size());
}

////////////////////////////////////////////////////////////////////////////////

class TDeviceProxy final: public IDeviceProxy
{
private:
    const TString DeviceUUID;
    const IStorageNodePtr StorageNode;
    const TStorageGroupConfig Config;
    const ITimerPtr Timer;
    silk::FiberSequencer Acked;

public:
    TDeviceProxy(
            TStorageDevice device,
            TStorageGroupConfig config,
            ITimerPtr timer)
        : DeviceUUID(std::move(device.DeviceUUID))
        , StorageNode(std::move(device.Node))
        , Config(std::move(config))
        , Timer(std::move(timer))
    {}

    TStringBuf GetDeviceUUID() const override
    {
        return DeviceUUID;
    }

    NProto::TError Acquire(TFastShardContext& ctx, ui64 generation) override;

    NProto::TError Release(TFastShardContext& ctx, ui64 generation) override;

    NProto::TError Init(TFastShardContext& ctx, ui32 groupType) override;

    ui64 GetLastAckedLsn() const override
    {
        return Acked.get();
    }

    NProto::TError Write(
        TFastShardContext& ctx,
        const NProto::TWriteLogRecordRequest& request) override;

    NProto::TError Read(
        TFastShardContext& ctx,
        const NProto::TReadPagesRequest& request,
        NProto::TReadPagesResponse* response) override;

    NProto::TError ReadJournalTail(
        TFastShardContext& ctx,
        ui64 afterLsn,
        ui32 maxRecords,
        NProto::TReadJournalTailResponse* response) override;

    NProto::TError AdvanceLsnLowWatermark(
        TFastShardContext& ctx,
        ui64 lsn) override;

private:
    NProto::TError WriteHeader(TFastShardContext& ctx, ui32 groupType);

    NProto::TError MakeProxyError(
        const NProto::TError& error,
        TStringBuf what) const;
};

NProto::TError TDeviceProxy::Init(TFastShardContext& ctx, ui32 groupType)
{
    NProto::TReadPagesRequest request;
    FillHeaders(Config, request.MutableHeaders());

    auto* ref = request.AddPageGroupRefs();
    ref->SetPageSize(Config.PageSize);
    ref->SetFirstPageNo(0);
    ref->SetPageCount(1);

    NProto::TReadPagesResponse response;
    auto error = Read(ctx, request, &response);
    if (HasError(error)) {
        return error;
    }

    const auto& groups = response.GetPageGroups();
    if (groups.size() != 1 || groups.Get(0).ContentSize() != 1) {
        return MakeError(
            E_INVALID_STATE,
            TStringBuilder()
                << DeviceUUID << " header read returned "
                << groups.size() << " page groups instead of one page");
    }

    const auto& content = groups.Get(0).GetContent(0);
    if (content.size() != Config.PageSize) {
        return MakeError(
            E_INVALID_STATE,
            TStringBuilder()
                << DeviceUUID << " header page is " << content.size()
                << " bytes instead of " << Config.PageSize);
    }

    if (IsAllZeroes(content.data(), content.size())) {
        return WriteHeader(ctx, groupType);
    }

    TStorageGroupHeader header;
    std::memcpy(&header, content.data(), sizeof(header));

    if (header.MagicNumber != TStorageGroupHeader::Magic ||
        header.Version != TStorageGroupHeader::CurrentVersion ||
        header.GroupType != groupType ||
        header.PageSize != Config.PageSize ||
        header.DeviceUUIDHash != HashDeviceUUID(DeviceUUID))
    {
        return MakeError(
            E_INVALID_STATE,
            TStringBuilder()
                << DeviceUUID << " header mismatch: " << header
                << ", expected page size " << Config.PageSize);
    }

    Acked.advance(response.GetLastAckedLogSequenceNumber());
    return {};
}

NProto::TError TDeviceProxy::Write(
    TFastShardContext& ctx,
    const NProto::TWriteLogRecordRequest& request)
{
    auto response = CallWithRetries(
        ctx,
        Config.RetryPolicy,
        *Timer,
        [&]
        {
            NProto::TWriteLogRecordRequest deviceRequest = request;
            deviceRequest.SetDeviceUUID(DeviceUUID);
            return StorageNode->WriteLogRecord(
                ctx,
                std::move(deviceRequest));
        });

    if (HasError(response)) {
        return MakeProxyError(response.GetError(), "write");
    }

    // Acked only moves up, so we do not care about ordering here
    Acked.advance(request.GetLogSequenceNumber());
    return {};
}

NProto::TError TDeviceProxy::Read(
    TFastShardContext& ctx,
    const NProto::TReadPagesRequest& request,
    NProto::TReadPagesResponse* response)
{
    *response = CallWithRetries(
        ctx,
        Config.RetryPolicy,
        *Timer,
        [&]
        {
            NProto::TReadPagesRequest deviceRequest = request;
            deviceRequest.SetDeviceUUID(DeviceUUID);
            return StorageNode->ReadPages(ctx, std::move(deviceRequest));
        });

    if (HasError(*response)) {
        return MakeProxyError(response->GetError(), "read");
    }

    return {};
}

NProto::TError TDeviceProxy::ReadJournalTail(
    TFastShardContext& ctx,
    ui64 afterLsn,
    ui32 maxRecords,
    NProto::TReadJournalTailResponse* response)
{
    NProto::TReadJournalTailRequest request;
    FillHeaders(Config, request.MutableHeaders());
    request.SetAfterLogSequenceNumber(afterLsn);
    request.SetMaxRecordCount(maxRecords);

    *response = CallWithRetries(
        ctx,
        Config.RetryPolicy,
        *Timer,
        [&]
        {
            NProto::TReadJournalTailRequest deviceRequest = request;
            deviceRequest.SetDeviceUUID(DeviceUUID);
            return StorageNode->ReadJournalTail(
                ctx,
                std::move(deviceRequest));
        });

    if (HasError(*response)) {
        return MakeProxyError(
            response->GetError(),
            TStringBuilder() << "read tail after " << afterLsn);
    }

    return {};
}

NProto::TError TDeviceProxy::AdvanceLsnLowWatermark(
    TFastShardContext& ctx,
    ui64 lsn)
{
    NProto::TAdvanceLsnLowWatermarkRequest request;
    FillHeaders(Config, request.MutableHeaders());
    request.SetDeviceUUID(DeviceUUID);
    request.SetLsnLowWatermark(lsn);

    auto response = CallWithRetries(
        ctx,
        Config.RetryPolicy,
        *Timer,
        [&]
        {
            return StorageNode->AdvanceLsnLowWatermark(ctx, request);
        });

    if (HasError(response)) {
        return MakeProxyError(
            response.GetError(),
            TStringBuilder() << "advance lwm to " << lsn);
    }

    return {};
}

NProto::TError TDeviceProxy::Acquire(
    TFastShardContext& ctx,
    ui64 generation)
{
    NProto::TAcquireDevicesRequest request;
    FillHeaders(Config, request.MutableHeaders());
    request.SetFastshardId(Config.ClientId);
    request.SetGeneration(generation);
    request.AddDeviceUUIDs(DeviceUUID);

    auto response = CallWithRetries(
        ctx,
        Config.RetryPolicy,
        *Timer,
        [&]
        {
            return StorageNode->AcquireDevices(ctx, request);
        });

    if (HasError(response)) {
        return MakeProxyError(response.GetError(), "acquire");
    }

    return {};
}

NProto::TError TDeviceProxy::Release(
    TFastShardContext& ctx,
    ui64 generation)
{
    NProto::TReleaseDevicesRequest request;
    FillHeaders(Config, request.MutableHeaders());
    request.SetFastshardId(Config.ClientId);
    request.SetGeneration(generation);
    request.AddDeviceUUIDs(DeviceUUID);

    auto response = CallWithRetries(
        ctx,
        Config.RetryPolicy,
        *Timer,
        [&]
        {
            return StorageNode->ReleaseDevices(ctx, request);
        });

    if (HasError(response)) {
        return MakeProxyError(response.GetError(), "release");
    }

    return {};
}

NProto::TError TDeviceProxy::WriteHeader(
    TFastShardContext& ctx,
    ui32 groupType)
{
    TStorageGroupHeader header;
    header.GroupType = groupType;
    header.PageSize = Config.PageSize;
    header.DeviceUUIDHash = HashDeviceUUID(DeviceUUID);

    NProto::TWriteLogRecordRequest request;
    FillHeaders(Config, request.MutableHeaders());
    request.SetLogSequenceNumber(1);

    auto* pg = request.AddPageGroups();
    pg->SetFirstPageNo(0);

    auto& content = *pg->AddContent();
    content.resize(Config.PageSize, '\0');
    std::memcpy(content.begin(), &header, sizeof(header));

    SILK_INFO("sg init: writing header to %s", DeviceUUID.c_str());

    return Write(ctx, request);
}

NProto::TError TDeviceProxy::MakeProxyError(
    const NProto::TError& error,
    TStringBuf what) const
{
    return MakeError(
        error.GetCode(),
        TStringBuilder()
            << "[" << DeviceUUID << "] " << what
            << " failed: " << error.GetMessage(),
        error.GetFlags());
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IDeviceProxyPtr CreateDeviceProxy(
    TStorageDevice device,
    TStorageGroupConfig config,
    ITimerPtr timer)
{
    return std::make_shared<TDeviceProxy>(
        std::move(device),
        std::move(config),
        std::move(timer));
}

}   // namespace NCloud::NFastShard
