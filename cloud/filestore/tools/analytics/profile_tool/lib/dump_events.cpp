#include "command.h"

#include "common_filter_params.h"
#include "dump_events.h"
#include "public.h"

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
#include <util/system/fstat.h>

#include <cstdint>
#include <filesystem>
#include <limits>
#include <system_error>

namespace NCloud::NFileStore::NProfileTool {

namespace {

////////////////////////////////////////////////////////////////////////////////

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

void PrintAvailableSpace(const char* location, ui64 availableBytes)
{
    Cerr << "Free space " << location << " is " << FormatByteSize(availableBytes)
         << " (" << availableBytes << " bytes)." << Endl;
}

TMaybe<ui64> ReportDumpSpace()
{
    constexpr auto Unknown = std::numeric_limits<std::uintmax_t>::max();
    std::error_code error;
    const auto rootSpace = std::filesystem::space("/", error);
    TMaybe<ui64> availableBytes;
    if (error) {
        Cerr << "Cannot check free space on /: " << error.message() << Endl;
    } else if (rootSpace.available == Unknown) {
        Cerr << "Cannot determine free space on /" << Endl;
    } else {
        availableBytes = rootSpace.available;
        PrintAvailableSpace("on /", *availableBytes);
    }

    const auto cwdSpace = std::filesystem::space(".", error);
    if (!error && cwdSpace.available != Unknown &&
        (!availableBytes || cwdSpace.available != *availableBytes))
    {
        PrintAvailableSpace("in the current directory", cwdSpace.available);
    }
    return availableBytes;
}

////////////////////////////////////////////////////////////////////////////////

class TDumpEventsCommand final
    : public TCommand
{
private:
    const TCommonFilterParams CommonFilterParams;
    const TDiskSpaceReader ReadDiskSpace;

    IRequestFilterPtr Filter = CreateRequestFilterAccept();

    THashMap<TString, ui32> RequestName2Type;
    TVector<TString> FilterRequestNames;
    TVector<ui32> FilterRequestTypes;
    bool FilterSystemRequests = false;
    bool FilterExternalRequests = false;
    bool SkipDiskSpaceCheck = false;

public:
    explicit TDumpEventsCommand(TDiskSpaceReader readDiskSpace = ReportDumpSpace)
        : CommonFilterParams(Opts)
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
                "skip-disk-space-check",
                "Skip the dump size estimate and free space check on /. "
                "Skipping this check is strongly discouraged because a large "
                "dump can fill the disk.")
            .NoArgument()
            .SetFlag(&SkipDiskSpaceCheck);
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
        if (!SkipDiskSpaceCheck && !CheckDiskSpace()) {
            Cerr << "Dump aborted. Skipping the disk space check can fill the "
                    "disk. Use --skip-disk-space-check only after verifying "
                    "there is enough free space for the dump."
                 << Endl;
            return 1;
        }

        TEventProcessor processor(Filter);
        const int result = ProcessProfileLogs(processor);
        // Flush while main can still report write errors such as ENOSPC.
        Cout.Flush();
        return result;
    }

private:
    bool CheckDiskSpace()
    {
        const auto estimatedBytes = EstimateDumpSize(ProfileLogFiles);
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

        const auto availableBytes = ReadDiskSpace();
        if (!availableBytes) {
            return false;
        }

        if (!HasSpaceForDump(*availableBytes, *estimatedBytes)) {
            Cerr << "Insufficient free space on / for the dump. "
                 << FormatByteSize(GetDumpSpaceReserve(*estimatedBytes))
                 << " must remain after writing." << Endl;
            return false;
        }
        return true;
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TMaybe<ui64> EstimateDumpSize(const TVector<TProfileLogFile>& profileLogFiles)
{
    constexpr ui64 MaxInputBytes =
        std::numeric_limits<ui64>::max() / DumpSizeMultiplier;

    ui64 inputBytes = 0;
    for (const auto& file: profileLogFiles) {
        const TFileStat fileStat(file.Path);
        if (!fileStat.IsFile()) {
            continue;
        }
        if (inputBytes > MaxInputBytes ||
            fileStat.Size > MaxInputBytes - inputBytes)
        {
            Cerr << "Cannot estimate dump size from profile log "
                 << file.Path << Endl;
            return {};
        }
        inputBytes += fileStat.Size;
    }
    return inputBytes * DumpSizeMultiplier;
}

TCommandPtr NewDumpEventsCommand()
{
    return std::make_shared<TDumpEventsCommand>();
}

TCommandPtr NewDumpEventsCommand(TDiskSpaceReader readDiskSpace)
{
    return std::make_shared<TDumpEventsCommand>(readDiskSpace);
}

}   // namespace NCloud::NFileStore::NProfileTool
