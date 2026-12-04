#include "dump_events.h"

#include "command.h"
#include "common_filter_params.h"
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

constexpr auto UnknownSpace = std::numeric_limits<std::uintmax_t>::max();

TMaybe<ui64> GetAvailableBytes(const TString& path)
{
    std::error_code error;
    const auto space = std::filesystem::space(path.c_str(), error);
    if (error) {
        Cerr << "Cannot check free space on " << path << ": "
             << error.message() << Endl;
        return Nothing();
    }
    if (space.available == UnknownSpace) {
        Cerr << "Cannot determine free space on " << path << Endl;
        return Nothing();
    }
    return space.available;
}

////////////////////////////////////////////////////////////////////////////////

class TDumpEventsCommand final
    : public TCommand
{
private:
    const TCommonFilterParams CommonFilterParams;

    IRequestFilterPtr Filter = CreateRequestFilterAccept();

    THashMap<TString, ui32> RequestName2Type;
    TVector<TString> FilterRequestNames;
    TVector<ui32> FilterRequestTypes;
    bool FilterSystemRequests = false;
    bool FilterExternalRequests = false;
    bool SkipDiskSpaceCheck = false;

public:
    TDumpEventsCommand()
        : CommonFilterParams(Opts)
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
        if (!SkipDiskSpaceCheck && !CheckDiskSpace(ProfileLogFiles, "/")) {
            Cerr << "Dump aborted. Skipping the disk space check can fill the "
                    "disk. Use --skip-disk-space-check only after verifying "
                    "there is enough free space for the dump."
                 << Endl;
            return 1;
        }

        TEventProcessor processor(Filter);
        return ProcessProfileLogs(processor);
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

ui64 EstimateDumpSize(const TVector<TProfileLogFile>& profileLogFiles)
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
            return std::numeric_limits<ui64>::max();
        }
        inputBytes += fileStat.Size;
    }
    return inputBytes * DumpSizeMultiplier;
}

bool CheckDiskSpace(
    const TVector<TProfileLogFile>& profileLogFiles,
    const TString& path)
{
    const ui64 estimatedBytes = EstimateDumpSize(profileLogFiles);
    if (estimatedBytes == 0) {
        return true;
    }
    if (estimatedBytes == std::numeric_limits<ui64>::max()) {
        Cerr << "Cannot estimate dump size: selected profile logs are too large."
             << Endl;
        return false;
    }
    Cerr << "Estimated dump size: " << FormatByteSize(estimatedBytes) << " ("
         << DumpSizeMultiplier << " times the compressed input size)" << Endl;

    const auto availableBytes = GetAvailableBytes(path);
    if (availableBytes) {
        Cerr << "Free space on " << path << " is "
             << FormatByteSize(*availableBytes) << " (" << *availableBytes
             << " bytes)." << Endl;
    }
    if (path == "/") {
        std::error_code error;
        const auto cwdSpace = std::filesystem::space(".", error);
        if (!error && cwdSpace.available != UnknownSpace &&
            (!availableBytes || cwdSpace.available != *availableBytes))
        {
            Cerr << "Free space in the current directory is "
                 << FormatByteSize(cwdSpace.available) << " ("
                 << cwdSpace.available << " bytes)." << Endl;
        }
    }
    if (!availableBytes) {
        return false;
    }
    if (!HasSpaceForDump(*availableBytes, estimatedBytes)) {
        Cerr << "Insufficient free space on " << path << " for the dump. "
             << FormatByteSize(GetDumpSpaceReserve(estimatedBytes))
             << " must remain after writing." << Endl;
        return false;
    }
    return true;
}

TCommandPtr NewDumpEventsCommand()
{
    return std::make_shared<TDumpEventsCommand>();
}

}   // namespace NCloud::NFileStore::NProfileTool
