#include "file_device.h"

#include <cloud/fastshard/libs/journal/iface/device.h>

#include <cloud/storage/core/libs/common/aligned_buffer.h>
#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/file_io_service.h>

#include <util/generic/array_ref.h>
#include <util/generic/maybe.h>
#include <util/generic/size_literals.h>
#include <util/generic/utility.h>
#include <util/generic/vector.h>
#include <util/generic/yexception.h>
#include <util/string/builder.h>
#include <util/system/error.h>
#include <util/system/file.h>
#include <util/system/sanitizers.h>

#include <cerrno>
#include <cstring>
#include <memory>

#if defined(_linux_)
#   include <fcntl.h>
#   include <linux/fs.h>
#   include <sys/ioctl.h>
#   include <sys/stat.h>
#endif

namespace NCloud::NJournalled {

using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

// O_DIRECT requires the buffers, the offsets and the sizes to be aligned to
// the logical block size of the underlying device, which never exceeds 4 KiB
constexpr ui32 DirectIOAlignment = 4_KB;

////////////////////////////////////////////////////////////////////////////////

NProto::TError CheckTransfer(
    TStringBuf operation,
    ui64 firstPageNo,
    ui64 expectedBytes,
    const NProto::TError& error,
    ui32 bytesTransferred)
{
    if (HasError(error)) {
        return error;
    }

    if (bytesTransferred != expectedBytes) {
        return MakeError(E_IO, TStringBuilder()
            << "short " << operation << " at page " << firstPageNo
            << ": expected " << expectedBytes << " bytes, got "
            << bytesTransferred);
    }

    return {};
}

// Returns the size of the block device in bytes, or nothing if the file is
// not a block device. fstat reports a zero size for a block device.
TMaybe<ui64> GetBlockDeviceSize(TFileHandle& file)
{
#if defined(_linux_)
    struct stat st = {};
    Y_ENSURE(
        fstat(file, &st) == 0,
        "unable to stat the file: " << LastSystemErrorText());

    if (!S_ISBLK(st.st_mode)) {
        return Nothing();
    }

    ui64 size = 0;
    Y_ENSURE(
        ioctl(file, BLKGETSIZE64, &size) == 0,
        "unable to get the size of the block device: "
            << LastSystemErrorText());
    return size;
#else
    Y_UNUSED(file);
    return Nothing();
#endif
}

NProto::TError DiscardRange(TFileHandle& file, i64 offset, i64 length)
{
#if defined(_linux_)
    if (fallocate(
            FHANDLE(file),
            FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE,
            offset,
            length) == 0)
    {
        return {};
    }

    // a block device without write zeroes can not punch a hole, but the
    // kernel zeroes it explicitly in this mode
    if (errno == EOPNOTSUPP &&
        fallocate(FHANDLE(file), FALLOC_FL_ZERO_RANGE, offset, length) == 0)
    {
        return {};
    }

    const int err = errno;
    auto error = MakeError(E_IO, LastSystemErrorText(err));
#else
    Y_UNUSED(file);
    auto error = MakeError(E_NOT_IMPLEMENTED, "not supported on this platform");
#endif

    return MakeError(
        error.GetCode(),
        TStringBuilder() << "unable to zero range [" << offset << ", "
                         << offset + length << "): " << error.GetMessage());
}

////////////////////////////////////////////////////////////////////////////////

class TFileDevice final: public IDevice
{
private:
    const IFileIOServicePtr FileIO;
    const ui64 PageCount;
    const ui32 PageSize;

    TFileHandle File;

public:
    TFileDevice(
        IFileIOServicePtr fileIO,
        const TString& filePath,
        ui64 pageCount,
        ui32 pageSize);

    // IDevice

    TFuture<NProto::TError> ReadPages(
        TVector<TPageRangeView> rangeViews) override;

    TFuture<NProto::TError> WritePages(
        TVector<TConstPageRangeView> ranges) override;

    TFuture<NProto::TError> ZeroPages(TVector<TPageRangeRef> ranges) override;

private:
    template <typename TPage>
    NProto::TError ValidatePages(
        ui64 firstPageNo,
        const TVector<TPage>& pages) const;

    NProto::TError ValidatePageRange(ui64 firstPageNo, ui64 pageCount) const;

    i64 GetOffset(ui64 pageNo) const;

    // the pages are read into an aligned buffer, as O_DIRECT requires, and
    // copied into the destination ones, which the caller keeps valid, once the
    // read succeeds
    TFuture<NProto::TError> Read(
        ui64 firstPageNo,
        TVector<TArrayRef<char>> pages);

    // the pages are copied into an aligned buffer, as O_DIRECT requires, so
    // the request does not have to outlive the write
    TFuture<NProto::TError> Write(
        ui64 firstPageNo,
        const TVector<TArrayRef<const char>>& pages);
};

////////////////////////////////////////////////////////////////////////////////

TFileDevice::TFileDevice(
    IFileIOServicePtr fileIO,
    const TString& filePath,
    ui64 pageCount,
    ui32 pageSize)
    : FileIO(std::move(fileIO))
    , PageCount(pageCount)
    , PageSize(pageSize)
    , File(filePath, OpenAlways | RdWr | DirectAligned)
{
    Y_ENSURE(
        PageSize > 0 && PageSize % DirectIOAlignment == 0,
        "page size must be a non-zero multiple of " << DirectIOAlignment
            << ", got " << PageSize);

    Y_ENSURE(
        File.IsOpen(),
        "unable to open " << filePath.Quote() << ": " << LastSystemErrorText());

    const i64 length = static_cast<i64>(PageCount * PageSize);

    //
    // Check the size of a block device and do not resize it: it has a
    // fixed size, and a resize always fails
    //

    if (auto size = GetBlockDeviceSize(File)) {
        Y_ENSURE(
            *size >= static_cast<ui64>(length),
            "block device " << filePath.Quote() << " has " << *size
                << " bytes, need " << length);
    } else if (File.GetLength() < length) {
        Y_ENSURE(
            File.Resize(length),
            "unable to resize " << filePath.Quote() << " to " << length
                << " bytes: " << LastSystemErrorText());
    }
}

TFuture<NProto::TError> TFileDevice::ReadPages(
    TVector<TPageRangeView> rangeViews)
{
    for (const auto& view: rangeViews) {
        auto error = ValidatePages(view.FirstPageNo, view.Pages);
        if (HasError(error)) {
            return MakeFuture(std::move(error));
        }
    }

    TVector<TFuture<NProto::TError>> futures;
    futures.reserve(rangeViews.size());

    for (auto& view: rangeViews) {
        if (view.Pages.empty()) {
            continue;
        }

        futures.push_back(Read(view.FirstPageNo, std::move(view.Pages)));
    }

    return WaitAll(futures).Apply(
        [futures = std::move(futures)](const TFuture<void>&) -> NProto::TError
        {
            for (const auto& future: futures) {
                const auto& error = future.GetValue();
                if (HasError(error)) {
                    return error;
                }
            }

            return {};
        });
}

TFuture<NProto::TError> TFileDevice::WritePages(
    TVector<TConstPageRangeView> ranges)
{
    for (const auto& range: ranges) {
        auto error = ValidatePages(range.FirstPageNo, range.Pages);
        if (HasError(error)) {
            return MakeFuture(std::move(error));
        }
    }

    TVector<TFuture<NProto::TError>> futures;
    futures.reserve(ranges.size());

    for (const auto& range: ranges) {
        if (range.Pages.empty()) {
            continue;
        }

        futures.push_back(Write(range.FirstPageNo, range.Pages));
    }

    return WaitAll(futures).Apply(
        [futures = std::move(futures)](const TFuture<void>&) -> NProto::TError
        {
            for (const auto& future: futures) {
                const auto& error = future.GetValue();
                if (HasError(error)) {
                    return error;
                }
            }

            return {};
        });
}

TFuture<NProto::TError> TFileDevice::ZeroPages(TVector<TPageRangeRef> ranges)
{
    for (const auto& range: ranges) {
        auto error = ValidatePageRange(range.FirstPageNo, range.PageCount);
        if (HasError(error)) {
            return MakeFuture(std::move(error));
        }
    }

    for (const auto& range: ranges) {
        if (range.PageCount == 0) {
            continue;
        }

        auto error = DiscardRange(
            File,
            GetOffset(range.FirstPageNo),
            static_cast<i64>(range.PageCount * PageSize));

        if (HasError(error)) {
            return MakeFuture(std::move(error));
        }
    }

    return MakeFuture<NProto::TError>();
}

template <typename TPage>
NProto::TError TFileDevice::ValidatePages(
    ui64 firstPageNo,
    const TVector<TPage>& pages) const
{
    for (const auto& page: pages) {
        if (std::size(page) != PageSize) {
            return MakeError(E_ARGUMENT, TStringBuilder()
                << "page size mismatch: expected " << PageSize
                << ", got " << std::size(page));
        }
    }

    return ValidatePageRange(firstPageNo, pages.size());
}

NProto::TError TFileDevice::ValidatePageRange(
    ui64 firstPageNo,
    ui64 pageCount) const
{
    if (firstPageNo > PageCount || pageCount > PageCount - firstPageNo) {
        return MakeError(E_ARGUMENT, TStringBuilder()
            << "page range [" << firstPageNo << ", "
            << firstPageNo + pageCount << ") is beyond the device of "
            << PageCount << " pages");
    }

    return {};
}

i64 TFileDevice::GetOffset(ui64 pageNo) const
{
    return static_cast<i64>(pageNo * PageSize);
}

TFuture<NProto::TError> TFileDevice::Read(
    ui64 firstPageNo,
    TVector<TArrayRef<char>> pages)
{
    TAlignedBuffer buffer(
        static_cast<ui32>(pages.size() * PageSize),
        DirectIOAlignment);

    // moving the buffer into the callback keeps its data in place
    const TArrayRef<char> data(buffer.Begin(), buffer.Size());

    auto promise = NewPromise<NProto::TError>();

    FileIO->AsyncRead(
        File,
        GetOffset(firstPageNo),
        data,
        [promise,
         firstPageNo,
         pageSize = PageSize,
         pages = std::move(pages),
         buffer =
             std::move(buffer)](const NProto::TError& error, ui32 bytes) mutable
        {
            auto result =
                CheckTransfer("read", firstPageNo, buffer.Size(), error, bytes);

            if (!HasError(result)) {
                NSan::Unpoison(buffer.Begin(), buffer.Size());

                const char* src = buffer.Begin();
                for (auto& page: pages) {
                    std::memcpy(page.data(), src, pageSize);
                    src += pageSize;
                }
            }

            promise.SetValue(std::move(result));
        });

    return promise.GetFuture();
}

TFuture<NProto::TError> TFileDevice::Write(
    ui64 firstPageNo,
    const TVector<TArrayRef<const char>>& pages)
{
    TAlignedBuffer buffer(
        static_cast<ui32>(pages.size() * PageSize),
        DirectIOAlignment);

    char* dst = buffer.Begin();
    for (const auto& page: pages) {
        std::memcpy(dst, page.data(), PageSize);
        dst += PageSize;
    }

    // moving the buffer into the callback keeps its data in place
    const TArrayRef<const char> data(buffer.Begin(), buffer.Size());

    auto promise = NewPromise<NProto::TError>();

    FileIO->AsyncWrite(
        File,
        GetOffset(firstPageNo),
        data,
        [promise, firstPageNo, buffer = std::move(buffer)](
            const NProto::TError& error,
            ui32 bytes) mutable
        {
            promise.SetValue(CheckTransfer(
                "write",
                firstPageNo,
                buffer.Size(),
                error,
                bytes));
        });

    return promise.GetFuture();
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IDevicePtr CreateFileDevice(
    IFileIOServicePtr fileIO,
    const TString& filePath,
    ui64 pageCount,
    ui32 pageSize)
{
    return std::make_shared<TFileDevice>(
        std::move(fileIO),
        filePath,
        pageCount,
        pageSize);
}

}   // namespace NCloud::NJournalled
