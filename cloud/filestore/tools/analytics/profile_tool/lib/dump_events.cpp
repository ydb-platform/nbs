#include "public.h"

#include "command.h"
#include "common_filter_params.h"
#include "dump_events.h"

#include <cloud/filestore/libs/diagnostics/events/profile_events.ev.pb.h>
#include <cloud/filestore/libs/service/request.h>
#include <cloud/filestore/libs/storage/tablet/model/profile_log_events.h>
#include <cloud/filestore/tools/analytics/libs/event-log/dump.h>
#include <cloud/filestore/tools/analytics/libs/event-log/request_filter.h>

#include <cloud/storage/core/libs/common/format.h>

#include <library/cpp/eventlog/dumper/evlogdump.h>

#include <util/generic/hash.h>
#include <util/generic/vector.h>
#include <util/generic/xrange.h>
#include <util/string/join.h>
#include <util/system/error.h>
#include <util/system/fstat.h>
#include <util/system/platform.h>

#include <sys/stat.h>

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <limits>
#if defined(_unix_)
#include <sys/statvfs.h>
#include <unistd.h>
#endif

namespace NCloud::NFileStore::NProfileTool {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 DumpSizeMultiplier = 20;

constexpr ui64 GetDumpSpaceReserve(ui64 estimatedBytes) noexcept
{
    return std::min<ui64>(1ULL << 30, estimatedBytes / 10);
}

class TEventProcessor
    : public TProtobufEventProcessor
{
private:
    const IRequestFilterPtr Filter;

public:
    explicit TEventProcessor(IRequestFilterPtr filter)
        : Filter(std::move(filter))
    {}

    void DoProcessEvent(const TEvent* ev, IOutputStream* out) override
    {
        auto* message =
            dynamic_cast<const NProto::TProfileLogRecord*>(ev->GetProto());
        if (message) {
            DumpDiscardedRequestCount(*message, out);

            const auto filtered_message = Filter->GetFilteredRecord(*message);
            const auto order = GetItemOrder(filtered_message);

            for (const auto i : order) {
                DumpRequest(filtered_message, i, out);
            }
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

class TDumpEventsCommand final
    : public TCommand
{
private:
    const TCommonFilterParams CommonFilterParams;
    const int OutputFd;
    const TDiskSpaceReader ReadDiskSpace;

    IRequestFilterPtr Filter = CreateRequestFilterAccept();

    THashMap<TString, ui32> RequestName2Type;
    TVector<TString> FilterRequestNames;
    TVector<ui32> FilterRequestTypes;
    bool FilterSystemRequests = false;
    bool FilterExternalRequests = false;
    bool IgnoreDiskSpace = false;

public:
    TDumpEventsCommand()
#if defined(_unix_)
        : TDumpEventsCommand(STDOUT_FILENO, ReportDumpSpace)
#else
        : TDumpEventsCommand(-1, nullptr)
#endif
    {}

    TDumpEventsCommand(int outputFd, TDiskSpaceReader readDiskSpace)
        : CommonFilterParams(Opts)
        , OutputFd(outputFd)
        , ReadDiskSpace(readDiskSpace)
    {
        const auto requestTypes = GetRequestTypes();
        TVector<TString> requestNames;
        TVector<TString> requestDescrs;
        requestDescrs.reserve(requestTypes.size());
        for (const auto& [id, name]: requestTypes) {
            RequestName2Type[name] = id;
            requestDescrs.push_back(TStringBuilder() << id << ": " << name);
            requestNames.push_back(name);
        }

        Opts.AddLongOption(
                "request-name",
                TStringBuilder()
                    << "comma separated request names, used for filtering."
                    << " Possible request names:\n"
                    << JoinSeq("\n", requestNames))
            .RequiredArgument("STRINGS")
            .SplitHandler(&FilterRequestNames, ',');

        Opts.AddLongOption(
                "request-type",
                TStringBuilder()
                    << "comma separated request types, used for filtering."
                    << " Possible request types:\n"
                    << JoinSeq("\n", requestDescrs))
            .RequiredArgument("NUMS")
            .SplitHandler(&FilterRequestTypes, ',');

        Opts.AddLongOption(
                "system-requests",
                "show internal tablet events")
            .NoArgument()
            .SetFlag(&FilterSystemRequests);

        Opts.AddLongOption(
                "external-requests",
                "show external requests events")
            .NoArgument()
            .SetFlag(&FilterExternalRequests);

        Opts.AddLongOption(
                "ignore-disk-space",
                "Skip the dump size estimate and free space check")
            .NoArgument()
            .SetFlag(&IgnoreDiskSpace);
    }

    bool Init(NLastGetopt::TOptsParseResultException& parseResult) override
    {
        const auto nodeId = CommonFilterParams.GetNodeId(parseResult);
        if (nodeId.Defined()) {
            Filter = CreateRequestFilterByNodeId(
                std::move(Filter),
                nodeId.GetRef());
        }

        const auto handle = CommonFilterParams.GetHandle(parseResult);
        if (handle.Defined()) {
            Filter = CreateRequestFilterByHandle(
                std::move(Filter),
                handle.GetRef());
        }

        for (const auto& name: FilterRequestNames) {
            FilterRequestTypes.push_back(RequestName2Type.at(name));
        }

        if (!FilterRequestTypes.empty()) {
            Filter = CreateRequestFilterByRequestType(
                std::move(Filter),
                {FilterRequestTypes.begin(), FilterRequestTypes.end()});
        }

        if (FilterSystemRequests) {
            TSet<ui32> systemRequests = ::xrange(
                NStorage::FileStoreSystemRequestStart,
                NStorage::FileStoreSystemRequestStart
                    + NStorage::FileStoreSystemRequestCount,
                1);

            Filter = CreateRequestFilterByRequestType(
                std::move(Filter),
                std::move(systemRequests));
        }

        if (FilterExternalRequests) {
            TSet<ui32> systemRequests = ::xrange(
                0u,
                static_cast<ui32>(EFileStoreRequest::MAX),
                1);

            Filter = CreateRequestFilterByRequestType(
                std::move(Filter),
                std::move(systemRequests));
        }

        const auto timeRange = CommonFilterParams.GetTimeRange(parseResult);
        if (timeRange.Until.Defined()) {
            Filter = CreateRequestFilterUntil(
                std::move(Filter),
                timeRange.Until.GetRef().MicroSeconds());
        }

        if (timeRange.Since.Defined()) {
            Filter = CreateRequestFilterSince(
                std::move(Filter),
                timeRange.Since.GetRef().MicroSeconds());
        }

        const auto fileSystemId =
            CommonFilterParams.GetFileSystemId(parseResult);
        if (fileSystemId.Defined()) {
            Filter = CreateRequestFilterByFileSystemId(
                std::move(Filter),
                fileSystemId.GetRef());
        }

        if (!parseResult.Has("no-skip-files")) {
            ProfileLogFiles = SelectProfileLogFiles(
                std::move(ProfileLogFiles), timeRange.Since, timeRange.Until);
        }

        return true;
    }

    int Execute() override
    {
        if (!IgnoreDiskSpace && !CheckDiskSpace()) {
            Cerr << "Dump aborted. Use --ignore-disk-space to bypass the disk "
                    "space check."
                 << Endl;
            return 1;
        }

        TEventProcessor processor(Filter);
        const int result = ProcessProfileLogs(processor);
        Cout.Flush();
        return result;
    }

private:
#if defined(_unix_)
    static constexpr const char* OutputFilesystem = "the output filesystem";

    static void PrintAvailableSpace(const char* location, ui64 availableBytes)
    {
        Cerr << "Free space on " << location << " is "
             << FormatByteSize(availableBytes) << " (" << availableBytes
             << " bytes)." << Endl;
    }

    static TMaybe<ui64> ReportAvailableSpace(const char* path)
    {
        std::error_code error;
        const auto space = std::filesystem::space(path, error);
        if (error) {
            Cerr << "Cannot check free space on " << path << ": "
                 << error.message() << Endl;
            return {};
        }

        // libc++ can report the unknown-size sentinel for zero free blocks.
        const ui64 availableBytes =
            space.available == std::numeric_limits<std::uintmax_t>::max()
                ? 0
                : space.available;
        PrintAvailableSpace(path, availableBytes);
        return availableBytes;
    }

    static TMaybe<ui64> ReportOutputFileSpace(int outputFd)
    {
        struct statvfs info;
        if (::fstatvfs(outputFd, &info) != 0) {
            const int error = LastSystemError();
            Cerr << "Cannot check free space on " << OutputFilesystem << ": "
                 << LastSystemErrorText(error) << Endl;
            return {};
        }

        const ui64 blockSize = info.f_frsize;
        const ui64 availableBlocks = info.f_bavail;
        constexpr ui64 MaxBytes = std::numeric_limits<ui64>::max();
        if (!blockSize || availableBlocks == MaxBytes ||
            availableBlocks > MaxBytes / blockSize)
        {
            Cerr << "Cannot determine free space on " << OutputFilesystem
                 << Endl;
            return {};
        }

        const ui64 availableBytes = availableBlocks * blockSize;
        PrintAvailableSpace(OutputFilesystem, availableBytes);
        return availableBytes;
    }

    static TMaybe<ui64> ReportDumpSpace(int outputFd, bool fileOutput)
    {
        if (fileOutput) {
            return ReportOutputFileSpace(outputFd);
        }

        const auto availableBytes = ReportAvailableSpace("/");
        struct stat rootStat;
        struct stat cwdStat;
        if (::stat("/", &rootStat) == 0 && ::stat(".", &cwdStat) == 0 &&
            rootStat.st_dev != cwdStat.st_dev)
        {
            ReportAvailableSpace(".");
        }
        return availableBytes;
    }
#endif

    bool CheckDiskSpace()
    {
#if defined(_unix_)
        struct stat info;
        if (::fstat(OutputFd, &info) != 0) {
            return true;
        }

        const bool fileOutput = S_ISREG(info.st_mode);
        if (!fileOutput && !S_ISFIFO(info.st_mode)) {
            return true;
        }

        const auto estimatedBytes =
            EstimateDumpSize(ProfileLogFiles, IgnoreErrors);
        if (!estimatedBytes) {
            return false;
        }
        if (*estimatedBytes == 0) {
            return true;
        }

        Cerr << "Estimated dump size is about "
             << FormatByteSize(*estimatedBytes) << " (" << *estimatedBytes
             << " bytes) at " << DumpSizeMultiplier
             << " times the compressed input size ("
             << FormatByteSize(*estimatedBytes / DumpSizeMultiplier) << ")."
             << Endl;

        const auto availableBytes = ReadDiskSpace(OutputFd, fileOutput);
        if (!availableBytes) {
            return false;
        }

        if (!HasSpaceForDump(*availableBytes, *estimatedBytes)) {
            Cerr << "Insufficient free space on "
                 << (fileOutput ? OutputFilesystem : "/")
                 << " for the dump. "
                 << FormatByteSize(GetDumpSpaceReserve(*estimatedBytes))
                 << " must remain after writing." << Endl;
            return false;
        }
#else
        Y_UNUSED(OutputFd, ReadDiskSpace);
#endif
        return true;
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TMaybe<ui64> EstimateDumpSize(
    const TVector<TProfileLogFile>& profileLogFiles,
    bool ignoreErrors)
{
    constexpr ui64 MaxInputBytes =
        std::numeric_limits<ui64>::max() / DumpSizeMultiplier;

    ui64 inputBytes = 0;
    for (const auto& file: profileLogFiles) {
        const TFileStat stat(file.Path);
        const bool isFile = stat.IsFile();
        if (!isFile && ignoreErrors) {
            continue;
        }
        if (!isFile || stat.Size > MaxInputBytes - inputBytes) {
            Cerr << "Cannot estimate dump size from profile log "
                 << file.Path << Endl;
            return {};
        }
        inputBytes += stat.Size;
    }
    return inputBytes * DumpSizeMultiplier;
}

bool HasSpaceForDump(ui64 availableBytes, ui64 estimatedBytes) noexcept
{
    const ui64 reserveBytes = GetDumpSpaceReserve(estimatedBytes);
    return availableBytes >= reserveBytes &&
           estimatedBytes <= availableBytes - reserveBytes;
}

TCommandPtr NewDumpEventsCommand()
{
    return std::make_shared<TDumpEventsCommand>();
}

TCommandPtr NewDumpEventsCommand(int outputFd, TDiskSpaceReader readDiskSpace)
{
    return std::make_shared<TDumpEventsCommand>(outputFd, readDiskSpace);
}

}   // namespace NCloud::NFileStore::NProfileTool
