#include "journalled_device_adapter.h"

#include <cloud/blockstore/libs/service/context.h>
#include <cloud/blockstore/libs/storage/disk_agent/model/device_client.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/timer.h>

#include <util/generic/hash_set.h>
#include <util/string/builder.h>

#include <cstring>

namespace NCloud::NBlockStore::NStorage {

using namespace NJournalled;
using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

std::shared_ptr<NProto::TWriteBlocksRequest> CreateWriteBlocksRequest(
    const TConstPageRangeView& range,
    ui32 blockSize,
    ui64 firstBlockIndex)
{
    auto request = std::make_shared<NProto::TWriteBlocksRequest>();

    request->SetStartIndex(firstBlockIndex + range.FirstPageNo);
    request->SetBlockSize(blockSize);

    auto& buffers = *request->MutableBlocks()->MutableBuffers();
    buffers.Reserve(range.Pages.size());

    for (const auto& page: range.Pages) {
        buffers.Add()->assign(page.data(), page.size());
    }

    return request;
}

std::shared_ptr<NProto::TReadBlocksRequest> CreateReadBlocksRequest(
    const TPageRangeRef& rangeRef,
    ui32 blockSize,
    ui64 firstBlockIndex)
{
    auto request = std::make_shared<NProto::TReadBlocksRequest>();

    request->SetStartIndex(firstBlockIndex + rangeRef.FirstPageNo);
    request->SetBlocksCount(rangeRef.PageCount);
    request->SetBlockSize(blockSize);

    return request;
}

std::shared_ptr<NProto::TZeroBlocksRequest> CreateZeroBlocksRequest(
    const TPageRangeRef& rangeRef,
    ui64 firstBlockIndex)
{
    auto request = std::make_shared<NProto::TZeroBlocksRequest>();

    request->SetStartIndex(firstBlockIndex + rangeRef.FirstPageNo);
    request->SetBlocksCount(rangeRef.PageCount);

    return request;
}

TString DumpRangeRefs(const TVector<TPageRangeRef>& rangeRefs)
{
    TStringBuilder sb;
    sb << "[";
    for (size_t i = 0; i != rangeRefs.size(); ++i) {
        if (i != 0) {
            sb << ", ";
        }
        sb << rangeRefs[i].FirstPageNo << "x" << rangeRefs[i].PageCount;
    }
    sb << "]";
    return sb;
}

// Checks that the pages fit in the region. An unbounded region leaves the
// bounds to the device itself.
NProto::TError ValidatePagesInRegion(
    const TPageRangeRef& region,
    ui64 firstPageNo,
    ui64 pageCount)
{
    if (firstPageNo >= region.PageCount ||
        pageCount > region.PageCount - firstPageNo)
    {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder()
                << "pages " << firstPageNo << "x" << pageCount
                << " are beyond the device: " << region.PageCount
                << " pages");
    }

    return {};
}

TResultOrError<ui32> ValidateWritePagesRequest(
    const TVector<TConstPageRangeView>& ranges,
    const TPageRangeRef& region)
{
    ui32 blockSize = 0;

    if (ranges.empty()) {
        return MakeError(E_ARGUMENT, "nothing to write");
    }

    for (const auto& range: ranges) {
        if (range.Pages.empty()) {
            return MakeError(E_ARGUMENT, "empty page group");
        }

        for (const auto& block: range.Pages) {
            if (block.size() == 0) {
                return MakeError(
                    E_ARGUMENT,
                    "invalid page data: block must not be empty");
            }

            if (blockSize == 0) {
                blockSize = block.size();
                continue;
            }

            if (blockSize != block.size()) {
                return MakeError(
                    E_ARGUMENT,
                    TStringBuilder()
                        << "invalid page data: block size mismatch: expected "
                        << blockSize << ", got " << block.size());
            }
        }

        if (auto error = ValidatePagesInRegion(
                region,
                range.FirstPageNo,
                range.Pages.size());
            HasError(error))
        {
            return error;
        }
    }

    return blockSize;
}

NProto::TError ValidateReadPagesRequest(
    const TVector<TPageRangeView>& rangeViews,
    const TPageRangeRef& region,
    ui32 blockSize)
{
    if (rangeViews.empty()) {
        return MakeError(E_ARGUMENT, "nothing to read");
    }

    const auto rangeRefs = MakePageRangeRefs(rangeViews);

    for (size_t i = 0; i != rangeRefs.size(); ++i) {
        const auto& rangeRef = rangeRefs[i];

        if (rangeRef.PageCount == 0) {
            return MakeError(
                E_ARGUMENT,
                TStringBuilder()
                    << "page group ref must contain at least one page: ref #"
                    << i << " of " << DumpRangeRefs(rangeRefs));
        }

        for (const auto& page: rangeViews[i].Pages) {
            if (page.size() != blockSize) {
                return MakeError(
                    E_ARGUMENT,
                    TStringBuilder()
                        << "invalid page buffer: block size mismatch: "
                        << "expected " << blockSize << ", got " << page.size()
                        << " in ref #" << i << " of "
                        << DumpRangeRefs(rangeRefs));
            }
        }

        if (auto error = ValidatePagesInRegion(
                region,
                rangeRef.FirstPageNo,
                rangeRef.PageCount);
            HasError(error))
        {
            return error;
        }
    }

    return {};
}

NProto::TError ValidateZeroPagesRequest(
    const TVector<TPageRangeRef>& rangeRefs,
    const TPageRangeRef& region)
{
    if (rangeRefs.empty()) {
        return MakeError(E_ARGUMENT, "nothing to zero");
    }

    for (size_t i = 0; i != rangeRefs.size(); ++i) {
        const auto& rangeRef = rangeRefs[i];

        if (rangeRef.PageCount == 0) {
            return MakeError(
                E_ARGUMENT,
                TStringBuilder()
                    << "page group ref must contain at least one page: ref #"
                    << i << " of " << DumpRangeRefs(rangeRefs));
        }

        if (auto error = ValidatePagesInRegion(
                region,
                rangeRef.FirstPageNo,
                rangeRef.PageCount);
            HasError(error))
        {
            return error;
        }
    }

    return {};
}

// Copies the blocks that the storage adapter has read into the pages of the
// views.
NProto::TError OnReadPages(
    TVector<TFuture<NProto::TReadBlocksResponse>> futures,
    TVector<TPageRangeView> rangeViews,
    ui32 blockSize)
{
    for (size_t i = 0; i != rangeViews.size(); ++i) {
        NProto::TReadBlocksResponse sub = futures[i].ExtractValue();
        if (HasError(sub)) {
            return sub.GetError();
        }

        const auto& blocks = sub.GetBlocks().GetBuffers();
        const auto& pages = rangeViews[i].Pages;

        if (static_cast<size_t>(blocks.size()) != pages.size()) {
            return MakeError(
                E_INVALID_STATE,
                TStringBuilder()
                    << "unexpected block count: expected " << pages.size()
                    << ", got " << blocks.size() << " in range #" << i);
        }

        for (size_t j = 0; j != pages.size(); ++j) {
            if (blocks[j].size() != blockSize) {
                return MakeError(
                    E_INVALID_STATE,
                    TStringBuilder()
                        << "unexpected block size: expected " << blockSize
                        << ", got " << blocks[j].size() << " in block #" << j
                        << " of range #" << i);
            }

            std::memcpy(pages[j].data(), blocks[j].data(), blockSize);
        }
    }

    return {};
}

////////////////////////////////////////////////////////////////////////////////

class TDeviceAdapter final: public IDevice
{
private:
    const ITimerPtr Timer;
    const TDeviceClientPtr DeviceClient;
    const TString DeviceUUID;
    const TPageRangeRef Region;
    const ui32 BlockSize;

public:
    TDeviceAdapter(
            ITimerPtr timer,
            TDeviceClientPtr deviceClient,
            TString deviceUUID,
            TPageRangeRef region,
            ui32 blockSize)
        : Timer(std::move(timer))
        , DeviceClient(std::move(deviceClient))
        , DeviceUUID(std::move(deviceUUID))
        , Region(region)
        , BlockSize(blockSize)
    {}

    // NJournalled::IDevice

    [[nodiscard]] TFuture<NProto::TError> ReadPages(
        TVector<TPageRangeView> rangeViews) final
    {
        if (auto error =
                ValidateReadPagesRequest(rangeViews, Region, BlockSize);
            HasError(error))
        {
            return MakeFuture(std::move(error));
        }

        auto [storageAdapter, error] = DeviceClient->AccessDevice(DeviceUUID);
        if (HasError(error)) {
            return MakeFuture(std::move(error));
        }

        TVector<TFuture<NProto::TReadBlocksResponse>> futures;
        futures.reserve(rangeViews.size());

        // The storage adapter reads into buffers that it owns: a read that
        // hits the IO timeout completes with an error while the storage is
        // still writing, so the storage must not write into a buffer owned by
        // the caller of the adapter
        auto now = Timer->Now();
        for (const auto& view: rangeViews) {
            futures.push_back(SafeAsyncExecute([&] {
                return storageAdapter->ReadBlocks(
                    now,
                    CreateCallContext(),
                    CreateReadBlocksRequest(
                        {.FirstPageNo = view.FirstPageNo,
                         .PageCount = view.Pages.size()},
                        BlockSize,
                        Region.FirstPageNo),
                    BlockSize,
                    TStringBuf()   // dataBuffer
                );
            }));
        }

        auto all = WaitAll(futures);

        return all.Apply(
            [futures = std::move(futures),
             rangeViews = std::move(rangeViews),
             blockSize = BlockSize](const TFuture<void>& future) mutable
            {
                if (future.HasException()) {
                    return ResultOrError(future).GetError();
                }

                return OnReadPages(
                    std::move(futures),
                    std::move(rangeViews),
                    blockSize);
            });
    }

    [[nodiscard]] TFuture<NProto::TError> WritePages(
        TVector<TConstPageRangeView> ranges) final
    {
        ui32 requestBlockSize = 0;
        if (auto [bs, error] = ValidateWritePagesRequest(ranges, Region);
            HasError(error))
        {
            return MakeFuture(std::move(error));
        } else {
            requestBlockSize = bs;
        }

        auto [storageAdapter, error] = DeviceClient->AccessDevice(DeviceUUID);
        if (HasError(error)) {
            return MakeFuture(std::move(error));
        }

        TVector<TFuture<NProto::TWriteBlocksResponse>> futures;
        futures.reserve(ranges.size());

        auto now = Timer->Now();
        for (const auto& range: ranges) {
            futures.push_back(SafeAsyncExecute([&] {
                return storageAdapter->WriteBlocks(
                    now,
                    CreateCallContext(),
                    CreateWriteBlocksRequest(
                        range,
                        requestBlockSize,
                        Region.FirstPageNo),
                    requestBlockSize,
                    TStringBuf()   // dataBuffer
                );
            }));
        }

        auto all = WaitAll(futures);

        return all.Apply([futures](const TFuture<void>& future) mutable
            -> NProto::TError
            {
                if (future.HasException()) {
                    return ResultOrError(future).GetError();
                }

                for (const auto& future: futures) {
                    const auto& sub = future.GetValue();
                    if (HasError(sub)) {
                        return sub.GetError();
                    }
                }

                return {};
            });
    }

    [[nodiscard]] TFuture<NProto::TError> ZeroPages(
        TVector<TPageRangeRef> ranges) final
    {
        if (auto error = ValidateZeroPagesRequest(ranges, Region);
            HasError(error))
        {
            return MakeFuture(std::move(error));
        }

        auto [storageAdapter, error] = DeviceClient->AccessDevice(DeviceUUID);
        if (HasError(error)) {
            return MakeFuture(std::move(error));
        }

        TVector<TFuture<NProto::TZeroBlocksResponse>> futures;
        futures.reserve(ranges.size());

        auto now = Timer->Now();
        for (const auto& range: ranges) {
            futures.push_back(SafeAsyncExecute([&] {
                return storageAdapter->ZeroBlocks(
                    now,
                    CreateCallContext(),
                    CreateZeroBlocksRequest(range, Region.FirstPageNo),
                    BlockSize);
            }));
        }

        auto all = WaitAll(futures);

        return all.Apply([futures](const TFuture<void>& future) mutable
            -> NProto::TError
            {
                if (future.HasException()) {
                    return ResultOrError(future).GetError();
                }

                for (const auto& future: futures) {
                    const auto& sub = future.GetValue();
                    if (HasError(sub)) {
                        return sub.GetError();
                    }
                }

                return {};
            });
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IDevicePtr CreateDeviceAdapter(
    ITimerPtr timer,
    TDeviceClientPtr deviceClient,
    TString deviceUUID,
    TPageRangeRef region,
    ui32 blockSize)
{
    return std::make_shared<TDeviceAdapter>(
        std::move(timer),
        std::move(deviceClient),
        std::move(deviceUUID),
        region,
        blockSize);
}

}   // namespace NCloud::NBlockStore::NStorage
