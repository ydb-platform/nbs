#include "journalled_storage_node.h"

#include <cloud/fastshard/libs/journal/iface/journalled_device.h>
#include <cloud/fastshard/libs/journal/impl/device_page_store.h>
#include <cloud/fastshard/libs/journal/impl/journal.h>
#include <cloud/fastshard/libs/journal/impl/journalled_device_v2.h>
#include <cloud/fastshard/libs/journal/impl/key_buffer_store.h>
#include <cloud/fastshard/libs/journal/impl/memory_device.h>
#include <cloud/fastshard/libs/journal/server/proto_helpers.h>

#include <cloud/storage/core/libs/common/error.h>

#include <silk/fibers/future.h>

#include <library/cpp/threading/future/future.h>

#include <util/string/builder.h>

namespace NCloud::NFastShard {

using namespace NJournalled;

namespace {

////////////////////////////////////////////////////////////////////////////////

// Parks the calling fiber until the future is set on the device's executor.
template <typename T>
T WaitInFiber(NThreading::TFuture<T> future)
{
    auto ready = std::make_shared<silk::FiberFuture>();
    future.Subscribe([ready] (const auto&) { ready->set(0); });
    ready->wait();
    return future.ExtractValue();
}

// The device does not know its UUID, so the node checks the address of a
// request the way the journal service does.
NProto::TError CheckDeviceUUID(
    const TString& requestDeviceUUID,
    const TString& deviceUUID)
{
    if (requestDeviceUUID.empty()) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder() << "empty device UUID in the request to device "
                             << deviceUUID.Quote());
    }

    if (requestDeviceUUID != deviceUUID) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder() << "the request is addressed to device "
                             << requestDeviceUUID.Quote() << ", this is "
                             << deviceUUID.Quote());
    }

    return {};
}

NProto::TDeviceInfo MakeDeviceInfo(
    const TString& deviceUUID,
    const TJournalledDeviceLayout& layout)
{
    NProto::TDeviceInfo info;
    info.SetDeviceUUID(deviceUUID);
    info.SetBlockSize(layout.PageSize);
    info.SetLogMetaSize(layout.LogMetaPageCount * layout.PageSize);
    info.SetLogDataSize(layout.LogDataPageCount * layout.PageSize);
    info.SetDataSize(layout.DataPageCount * layout.PageSize);
    return info;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TJournalledStorageNode::TJournalledStorageNode(
        TString deviceUUID,
        ILoggingServicePtr logging,
        TExecutorPtr executor,
        TJournalledDeviceLayout layout)
    : DeviceUUID(std::move(deviceUUID))
    , Layout(layout)
    , Logging(std::move(logging))
    , Executor(std::move(executor))
    , LogMetaDevice(CreateInMemoryDevice(Layout.PageSize))
    , LogDataDevice(CreateInMemoryDevice(Layout.PageSize))
    , DataDevice(CreateInMemoryDevice(Layout.PageSize))
{
    auto journal = CreateJournal(
        Logging,
        Executor,
        CreateDeviceKeyBufferStore(
            Logging,
            LogMetaDevice,
            Layout.LogMetaPageCount,
            Layout.PageSize,
            CalculateMinRecordBufferSize()),
        CreateDevicePageStore(
            LogDataDevice,
            Layout.LogDataPageCount,
            Layout.PageSize,
            EDevicePageStoreMode::Checked),
        DeviceUUID,
        Layout.DataPageCount,
        Layout.PageSize);

    Device = CreateJournalledDeviceV2(
        Logging,
        Executor,
        std::move(journal),
        DataDevice,
        DeviceUUID);
}

void TJournalledStorageNode::Start()
{
    Y_ABORT_UNLESS(!Started, "%s is started", DeviceUUID.c_str());

    Device->Start().Wait();
    Started = true;
}

void TJournalledStorageNode::Stop()
{
    if (!Started) {
        return;
    }

    Device->Stop().Wait();
    Started = false;
}

NProto::TAcquireDeviceResponse TJournalledStorageNode::AcquireDevice(
    TFastShardContext&,
    NProto::TAcquireDeviceRequest)
{
    ++Counters.AcquireDevice;
    if (!Started) {
        return {};
    }

    auto result = WaitInFiber(Device->DescribeJournal());
    if (HasError(result)) {
        return TErrorResponse(result.GetError());
    }

    const auto& state = result.GetResult();

    NProto::TAcquireDeviceResponse response;
    auto& journal = *response.MutableJournalState();
    journal.SetMaxSeenLsn(state.MaxSeenLsn);
    journal.SetLsnLowWatermark(state.LsnLowWatermark);
    journal.SetLastAckedLsn(state.LastAckedLsn);
    return response;
}

NProto::TReleaseDeviceResponse TJournalledStorageNode::ReleaseDevice(
    TFastShardContext&,
    NProto::TReleaseDeviceRequest)
{
    ++Counters.ReleaseDevice;
    return {};
}

NProto::TFormatDeviceResponse TJournalledStorageNode::FormatDevice(
    TFastShardContext&,
    NProto::TFormatDeviceRequest)
{
    ++Counters.FormatDevice;
    return {};
}

NProto::TListDevicesResponse TJournalledStorageNode::ListDevices(
    TFastShardContext&,
    NProto::TListDevicesRequest)
{
    ++Counters.ListDevices;

    NProto::TListDevicesResponse response;
    *response.AddDevices() = MakeDeviceInfo(DeviceUUID, Layout);
    return response;
}

NProto::TReadPagesResponse TJournalledStorageNode::ReadPages(
    TFastShardContext&,
    NProto::TReadPagesRequest request)
{
    ++Counters.ReadPages;
    if (auto error = CheckDeviceUUID(request.GetDeviceUUID(), DeviceUUID);
        HasError(error))
    {
        return TErrorResponse(std::move(error));
    }

    if (!Started) {
        return TErrorResponse(E_INVALID_STATE, "not started");
    }

    // the device reads the pages straight into the response
    NProto::TReadPagesResponse response;

    auto result = WaitInFiber(Device->ReadPages(
        MakePageRangeViews(request, Layout.PageSize, &response)));
    if (HasError(result)) {
        return TErrorResponse(result.GetError());
    }

    response.SetLastAckedLogSequenceNumber(result.GetResult());
    return response;
}

NProto::TWriteLogRecordResponse TJournalledStorageNode::WriteLogRecord(
    TFastShardContext&,
    NProto::TWriteLogRecordRequest request)
{
    ++Counters.WriteLogRecord;
    if (auto error = CheckDeviceUUID(request.GetDeviceUUID(), DeviceUUID);
        HasError(error))
    {
        return TErrorResponse(std::move(error));
    }

    if (!Started) {
        return TErrorResponse(E_INVALID_STATE, "not started");
    }

    return TErrorResponse(WaitInFiber(Device->WriteLogRecord(
        MakePageRangeViews(request),
        request.GetLogSequenceNumber(),
        request.GetPrevLogSequenceNumber())));
}

NProto::TReadJournalTailResponse TJournalledStorageNode::ReadJournalTail(
    TFastShardContext&,
    NProto::TReadJournalTailRequest request)
{
    ++Counters.ReadJournalTail;
    if (auto error = CheckDeviceUUID(request.GetDeviceUUID(), DeviceUUID);
        HasError(error))
    {
        return TErrorResponse(std::move(error));
    }

    if (!Started) {
        return TErrorResponse(E_INVALID_STATE, "not started");
    }

    auto result = WaitInFiber(Device->ReadJournalTail(
        request.GetAfterLogSequenceNumber(),
        request.GetMaxRecordCount()));
    if (HasError(result)) {
        return TErrorResponse(result.GetError());
    }

    return MakeReadJournalTailResponse(result.GetResult());
}

NProto::TAdvanceLsnLowWatermarkResponse
TJournalledStorageNode::AdvanceLsnLowWatermark(
    TFastShardContext&,
    NProto::TAdvanceLsnLowWatermarkRequest request)
{
    ++Counters.AdvanceLsnLowWatermark;
    if (auto error = CheckDeviceUUID(request.GetDeviceUUID(), DeviceUUID);
        HasError(error))
    {
        return TErrorResponse(std::move(error));
    }

    if (!Started) {
        return TErrorResponse(E_INVALID_STATE, "not started");
    }

    return TErrorResponse(
        WaitInFiber(Device->AdvanceWatermark(request.GetLsnLowWatermark())));
}

NProto::TWritePagesResponse TJournalledStorageNode::WritePages(
    TFastShardContext&,
    NProto::TWritePagesRequest request)
{
    ++Counters.WritePages;
    if (auto error = CheckDeviceUUID(request.GetDeviceUUID(), DeviceUUID);
        HasError(error))
    {
        return TErrorResponse(std::move(error));
    }

    if (!Started) {
        return TErrorResponse(E_INVALID_STATE, "not started");
    }

    return TErrorResponse(
        WaitInFiber(Device->WritePages(MakePageRangeViews(request))));
}

NProto::TDescribeDeviceResponse TJournalledStorageNode::DescribeDevice(
    TFastShardContext&,
    NProto::TDescribeDeviceRequest request)
{
    ++Counters.DescribeDevice;
    if (auto error = CheckDeviceUUID(request.GetDeviceUUID(), DeviceUUID);
        HasError(error))
    {
        return TErrorResponse(std::move(error));
    }

    if (!Started) {
        return TErrorResponse(E_INVALID_STATE, "not started");
    }

    NProto::TDescribeDeviceResponse response;
    *response.MutableDevice() = MakeDeviceInfo(DeviceUUID, Layout);
    return response;
}

}   // namespace NCloud::NFastShard
