#include "command.h"

#include "common_filter_params.h"
#include "dump_events.h"
#include "factory.h"

#include <cloud/filestore/libs/diagnostics/events/profile_events.ev.pb.h>

#include <library/cpp/eventlog/eventlog.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/folder/dirut.h>
#include <util/folder/tempdir.h>
#include <util/network/pair.h>
#include <util/network/socket.h>
#include <util/system/fstat.h>
#include <util/system/pipe.h>
#include <util/system/tempfile.h>

namespace NCloud::NFileStore::NProfileTool {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 SmallDumpEstimate = 10_KB;
constexpr ui64 SmallDumpReserve = 1_KB;
constexpr ui64 LargeDumpEstimate = 16_GB;

static_assert(!HasSpaceForDump(SmallDumpReserve - 1, SmallDumpEstimate));
static_assert(
    !HasSpaceForDump(SmallDumpEstimate + SmallDumpReserve - 1, SmallDumpEstimate));
static_assert(
    HasSpaceForDump(SmallDumpEstimate + SmallDumpReserve, SmallDumpEstimate));
static_assert(
    !HasSpaceForDump(
        LargeDumpEstimate + MaxDumpSpaceReserve - 1,
        LargeDumpEstimate));
static_assert(
    HasSpaceForDump(LargeDumpEstimate + MaxDumpSpaceReserve, LargeDumpEstimate));
static_assert(HasSpaceForDump(MaxDumpSpaceReserve, 0));
static_assert(HasSpaceForDump(0, 0));

////////////////////////////////////////////////////////////////////////////////

class TTestCommand final: public TCommand
{
    const TCommonFilterParams CommonFilterParams{Opts};

public:
    TVector<TString> Inputs;

    bool Init(NLastGetopt::TOptsParseResultException& parseResult) override
    {
        Y_UNUSED(parseResult);
        return true;
    }

    int Execute() override
    {
        for (const auto& file: ProfileLogFiles) {
            Inputs.push_back(file.Path);
        }
        return 0;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TCountingProcessor: public TProtobufEventProcessor
{
public:
    TVector<TString> FileSystems;
    bool FailProcessing = false;
    IOutputStream* Output = nullptr;

    void DoProcessEvent(const TEvent* event, IOutputStream*) override
    {
        if (const auto* record = dynamic_cast<const NProto::TProfileLogRecord*>(
                event->GetProto()))
        {
            FileSystems.push_back(record->GetFileSystemId());
            if (FailProcessing) {
                ythrow yexception() << "Processing failed";
            }
            if (Output) {
                *Output << record->GetFileSystemId();
            }
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

class TReadWithoutFiltersCommand: public TCommand
{
public:
    TCountingProcessor Processor;

    bool Init(NLastGetopt::TOptsParseResultException&) override
    {
        return true;
    }

    int Execute() override
    {
        return ProcessProfileLogs(Processor);
    }
};

////////////////////////////////////////////////////////////////////////////////

class TReadTestCommand: public TCommand
{
    const TCommonFilterParams CommonFilterParams{Opts};

public:
    TCountingProcessor Processor;
    size_t FilesSelected = 0;

    bool Init(NLastGetopt::TOptsParseResultException& parseResult) override
    {
        const auto timeRange = CommonFilterParams.GetTimeRange(parseResult);
        ProfileLogFiles = SelectProfileLogFiles(
            std::move(ProfileLogFiles),
            timeRange.Since,
            timeRange.Until);
        return true;
    }

    int Execute() override
    {
        FilesSelected = ProfileLogFiles.size();
        return ProcessProfileLogs(Processor);
    }
};

////////////////////////////////////////////////////////////////////////////////

class TFailingOutput: public IOutputStream
{
    void DoWrite(const void*, size_t) override
    {
        ythrow TFileError() << "Output write failed";
    }
};

////////////////////////////////////////////////////////////////////////////////

void WriteProfileLog(const TString& path, ui64 timestamp = 1000)
{
    TEventLog log(path, 0);
    {
        TSelfFlushLogFrame frame(log);
        NProto::TProfileLogRecord record;
        record.SetFileSystemId(path);
        record.AddRequests()->SetTimestampMcs((TInstant::ParseIso8601("2000-01-01T00:00:00Z") +
            TDuration::Seconds(timestamp)).MicroSeconds());
        frame.LogEvent(record);
        frame.Flush();
    }
    log.CloseLog();
}

TMaybe<ui64> FailIfDiskSpaceIsRead(int, bool)
{
    UNIT_FAIL("Unexpected disk space query");
    return {};
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TCommandTest)
{
    Y_UNIT_TEST(ShouldRejectMissingInput)
    {
        const char* dumpArgs[] = {"dumpevents", "--fs-id", "x"};
        UNIT_ASSERT_EXCEPTION_CONTAINS(
            GetCommand("dumpevents")->Run(3, dumpArgs),
            NLastGetopt::TUsageException,
            "At least one profile log is required");

        const char* findArgs[] = {
            "findbytesaccess", "--start", "0", "--count", "1"};
        UNIT_ASSERT_EXCEPTION_CONTAINS(
            GetCommand("findbytesaccess")->Run(5, findArgs),
            NLastGetopt::TUsageException,
            "At least one profile log is required");

        TTempDir directory;
        const auto output = directory.Path() / "out";
        const char* maskArgs[] = {
            "masksensitivedata", "--out-profile-log", output.c_str()};
        UNIT_ASSERT_EXCEPTION_CONTAINS(
            GetCommand("masksensitivedata")->Run(3, maskArgs),
            NLastGetopt::TUsageException,
            "At least one profile log is required");
        UNIT_ASSERT(!output.Exists());
    }

    Y_UNIT_TEST(ShouldAcceptPositionalInputWithoutProfileLogOption)
    {
        TTempFileHandle input;
        const char* args[] = {"test", input.Name().c_str()};
        TTestCommand command;
        UNIT_ASSERT_VALUES_EQUAL(command.Run(2, args), 0);
        UNIT_ASSERT_VALUES_EQUAL(command.Inputs.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(command.Inputs[0], RealPath(input.Name()));
    }

    Y_UNIT_TEST(ShouldSkipFilesUnlessDisabled)
    {
        TTempDir directory;
        TTempFileHandle oldFile(
            directory.Name() + "/profile.log.1970-01-01T00:16");
        TTempFileHandle currentFile(directory.Name() + "/profile.log");
        WriteProfileLog(oldFile.Name());
        WriteProfileLog(currentFile.Name(), 2400);
        WriteProfileLog(oldFile.Name(), 1000);
        oldFile.Resize(oldFile.GetLength() - 1);

        for (const auto* name: {"dumpevents", "findbytesaccess"}) {
            TVector<const char*> args = {
                name,
                "--profile-log",
                oldFile.Name().c_str(),
                currentFile.Name().c_str(),
                "--since",
                "2000-01-01T00:38:21Z",
                "--until",
                "2000-01-01T00:41:40Z"};
            if (TStringBuf(name) == "findbytesaccess") {
                args.insert(args.end(), {"--start", "0", "--count", "1"});
            } else {
                args.push_back("--ignore-disk-space");
            }
            // Default pruning skips the old, truncated log.
            UNIT_ASSERT_VALUES_EQUAL(
                GetCommand(name)->Run(args.size(), args.data()),
                0);
            args.push_back("--no-skip-files");
            // Disabling pruning exposes errors outside the estimated range.
            UNIT_ASSERT_VALUES_EQUAL(
                GetCommand(name)->Run(args.size(), args.data()),
                1);
        }
    }

    Y_UNIT_TEST(ShouldSkipDiskSpaceQueryForEmptyProfileLog)
    {
        TPipeHandle reader;
        TPipeHandle writer;
        TPipeHandle::Pipe(reader, writer);
        TTempFileHandle input;
        const char* args[] = {
            "dumpevents",
            "--profile-log",
            input.Name().c_str()};

        UNIT_ASSERT_VALUES_EQUAL(
            NewDumpEventsCommand(writer, FailIfDiskSpaceIsRead)
                ->Run(std::size(args), args),
            0);
    }

    Y_UNIT_TEST(ShouldAbortDumpWithInsufficientDiskSpace)
    {
        TPipeHandle reader;
        TPipeHandle writer;
        TPipeHandle::Pipe(reader, writer);
        SOCKET sockets[2];
        UNIT_ASSERT(SocketPair(sockets) == 0);
        const TSocketHolder socketReader(sockets[0]);
        const TSocketHolder socketWriter(sockets[1]);
        TTempFileHandle output;
        TTempFileHandle input;
        WriteProfileLog(input.Name());

        const auto noSpace = [](int fd, bool fileOutput) -> TMaybe<ui64>
        {
            UNIT_ASSERT_VALUES_EQUAL(fileOutput, TFileStat(fd).IsFile());
            return ui64{0};
        };
        const int outputFds[] = {writer, socketWriter, output.GetHandle()};
        for (const int fd: outputFds) {
            const char* args[] = {
                "dumpevents",
                "--profile-log",
                input.Name().c_str()};
            UNIT_ASSERT_VALUES_EQUAL(
                NewDumpEventsCommand(fd, noSpace)->Run(std::size(args), args),
                1);
        }
    }

    Y_UNIT_TEST(ShouldSkipDiskSpaceQueryWhenDisabled)
    {
        TPipeHandle reader;
        TPipeHandle writer;
        TPipeHandle::Pipe(reader, writer);
        TTempFileHandle input;
        WriteProfileLog(input.Name());
        const char* args[] = {
            "dumpevents",
            "--profile-log",
            input.Name().c_str(),
            "--ignore-disk-space"};

        UNIT_ASSERT_VALUES_EQUAL(
            NewDumpEventsCommand(writer, FailIfDiskSpaceIsRead)
                ->Run(std::size(args), args),
            0);
    }

    Y_UNIT_TEST(ShouldSkipDiskSpaceQueryForDeviceOutput)
    {
        const TFile output("/dev/null", OpenExisting | WrOnly);
        TTempFileHandle input;
        WriteProfileLog(input.Name());
        const char* args[] = {
            "dumpevents",
            "--profile-log",
            input.Name().c_str()};

        UNIT_ASSERT_VALUES_EQUAL(
            NewDumpEventsCommand(output.GetHandle(), FailIfDiskSpaceIsRead)
                ->Run(std::size(args), args),
            0);
    }

    Y_UNIT_TEST(ShouldSkipInvalidInputWhenEstimatingDumpSize)
    {
        TTempFileHandle input;
        WriteProfileLog(input.Name());
        TTempDir directory;

        const TVector<TProfileLogFile> files = {
            {directory.Name(), {}, {}},
            {input.Name(), {}, {}}};

        UNIT_ASSERT(!EstimateDumpSize(files, false));

        const auto estimatedBytes = EstimateDumpSize(files, true);
        UNIT_ASSERT(estimatedBytes);
        UNIT_ASSERT_VALUES_EQUAL(
            *estimatedBytes,
            DumpSizeMultiplier * static_cast<ui64>(input.GetLength()));
    }

    Y_UNIT_TEST(ShouldProcessLogsWithoutCommonFilterParams)
    {
        TTempFileHandle input;
        WriteProfileLog(input.Name());
        const char* args[] = {
            "test",
            "--profile-log",
            input.Name().c_str(),
            "--ignore-errors"};
        for (const bool ignoreErrors: {false, true}) {
            TReadWithoutFiltersCommand command;
            UNIT_ASSERT_VALUES_EQUAL(
                command.Run(ignoreErrors ? 4 : 3, args),
                0);
            UNIT_ASSERT_VALUES_EQUAL(command.Processor.FileSystems.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(
                command.Processor.FileSystems[0],
                input.Name());
        }
    }

    Y_UNIT_TEST(ShouldPropagateProcessingFailures)
    {
        TTempFileHandle first;
        TTempFileHandle second;
        WriteProfileLog(first.Name());
        WriteProfileLog(second.Name());
        const char* args[] = {
            "test",
            "--profile-log",
            first.Name().c_str(),
            second.Name().c_str(),
            "--ignore-errors"};
        for (const bool ignoreErrors: {false, true}) {
            TReadTestCommand command;
            command.Processor.FailProcessing = true;
            UNIT_ASSERT_EXCEPTION_CONTAINS(
                command.Run(ignoreErrors ? 5 : 4, args),
                yexception,
                "Processing failed");
            UNIT_ASSERT_VALUES_EQUAL(command.Processor.FileSystems.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(
                command.Processor.FileSystems[0],
                first.Name());
        }
    }

    Y_UNIT_TEST(ShouldPropagateOutputFailures)
    {
        TTempFileHandle input;
        WriteProfileLog(input.Name());
        const char* args[] = {
            "test",
            "--profile-log",
            input.Name().c_str(),
            "--ignore-errors"};
        for (const bool ignoreErrors: {false, true}) {
            TFailingOutput output;
            TReadTestCommand command;
            command.Processor.Output = &output;
            UNIT_ASSERT_EXCEPTION_CONTAINS(
                command.Run(ignoreErrors ? 4 : 3, args),
                TFileError,
                "Output write failed");
        }
    }

    Y_UNIT_TEST(ShouldReadOnlyPreselectedFiles)
    {
        TTempDir directory;
        TTempFileHandle first(directory.Name() + "/log.1970-01-01T00:16");
        TTempFileHandle second(directory.Name() + "/log.1970-01-01T00:33");
        TTempFileHandle third;
        WriteProfileLog(first.Name(), 1000);
        WriteProfileLog(second.Name(), 2000);
        {
            TEventLog log(third.Name(), 0);
            TSelfFlushLogFrame frame(log);
            NProto::TProfileLogRecord record;
            record.SetFileSystemId("selected");
            record.AddRequests()->SetTimestampMcs(TInstant::ParseIso8601("2000-01-01T00:40:00Z").MicroSeconds());
            frame.LogEvent(record);
            frame.Flush();
            log.CloseLog();
        }
        const char* args[] = {
            "test",
            "--profile-log",
            third.Name().c_str(),
            first.Name().c_str(),
            second.Name().c_str(),
            "--since",
            "2000-01-01T00:38:21Z",
            "--until",
            "2000-01-01T00:41:40Z"};
        TReadTestCommand command;
        UNIT_ASSERT_VALUES_EQUAL(command.Run(9, args), 0);
        UNIT_ASSERT_VALUES_EQUAL(command.FilesSelected, 1);
        UNIT_ASSERT_VALUES_EQUAL(command.Processor.FileSystems.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(command.Processor.FileSystems[0], "selected");
    }

    Y_UNIT_TEST(ShouldFailOnTruncatedInputUnlessErrorsIgnored)
    {
        TTempDir directory;
        TTempFileHandle broken(directory.Name() + "/log.2026-09-26T00:01");
        TTempFileHandle good(directory.Name() + "/log.2026-09-26T00:02");
        for (const auto* input: {&broken, &good}) {
            TEventLog log(input->Name(), 0);
            {
                TSelfFlushLogFrame frame(log);
                NProto::TProfileLogRecord record;
                record.SetFileSystemId(input->Name());
                record.AddRequests()->SetTimestampMcs(TInstant::ParseIso8601("2000-01-01T00:00:00Z").MicroSeconds());
                frame.LogEvent(record);
                frame.Flush();
            }
            log.CloseLog();
        }
        broken.Resize(broken.GetLength() - 1);

        const char* strictArgs[] = {
            "test",
            "--profile-log",
            broken.Name().c_str(),
            good.Name().c_str()};
        TReadTestCommand strict;
        UNIT_ASSERT_VALUES_EQUAL(strict.Run(4, strictArgs), 1);
        UNIT_ASSERT_VALUES_EQUAL(strict.FilesSelected, 2);
        // The readable file has known bounds and sorts before the broken file.
        UNIT_ASSERT_VALUES_EQUAL(strict.Processor.FileSystems.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(strict.Processor.FileSystems[0], good.Name());

        const char* tolerantArgs[] = {
            "test",
            "--ignore-errors",
            "--profile-log",
            broken.Name().c_str(),
            good.Name().c_str()};
        TReadTestCommand tolerant;
        UNIT_ASSERT_VALUES_EQUAL(tolerant.Run(5, tolerantArgs), 0);
        UNIT_ASSERT_VALUES_EQUAL(tolerant.FilesSelected, 2);
        UNIT_ASSERT_VALUES_EQUAL(tolerant.Processor.FileSystems.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(
            tolerant.Processor.FileSystems[0],
            good.Name());
    }

    Y_UNIT_TEST(ShouldAcceptSingleFile)
    {
        TTempFileHandle input;
        TTestCommand command;
        const char* args[] = {"test", "--profile-log", input.Name().c_str()};
        UNIT_ASSERT_VALUES_EQUAL(command.Run(3, args), 0);
        UNIT_ASSERT_VALUES_EQUAL(command.Inputs.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(command.Inputs[0], RealPath(input.Name()));
    }

    Y_UNIT_TEST(ShouldAcceptRepeatedOptionsAndExpandedWildcard)
    {
        TTempFileHandle first;
        TTempFileHandle second;
        TTempFileHandle third;
        TTestCommand command;
        const char* args[] = {
            "test",
            "--profile-log",
            first.Name().c_str(),
            "--profile-log",
            second.Name().c_str(),
            third.Name().c_str()};
        UNIT_ASSERT_VALUES_EQUAL(command.Run(6, args), 0);
        UNIT_ASSERT_VALUES_EQUAL(command.Inputs.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(command.Inputs[0], RealPath(first.Name()));
        UNIT_ASSERT_VALUES_EQUAL(command.Inputs[1], RealPath(second.Name()));
        UNIT_ASSERT_VALUES_EQUAL(command.Inputs[2], RealPath(third.Name()));
    }

    Y_UNIT_TEST(ShouldCollectOptionValuesBeforePositionalPaths)
    {
        TTempFileHandle first;
        TTempFileHandle second;
        TTempFileHandle third;
        for (const bool knownTimes: {false, true}) {
            if (knownTimes) {
                for (const auto* file: {&first, &second, &third}) {
                    WriteProfileLog(file->Name(), 1000);
                }
            }
            const TString inlineOption = "--profile-log=" + third.Name();
            const char* args[] = {
                "test", "--profile-log", first.Name().c_str(),
                second.Name().c_str(), inlineOption.c_str(),
                "--fs-id", second.Name().c_str(), "--", first.Name().c_str()};
            TTestCommand command;
            UNIT_ASSERT_VALUES_EQUAL(command.Run(9, args), 0);
            UNIT_ASSERT_VALUES_EQUAL(command.Inputs.size(), 4);
            UNIT_ASSERT_VALUES_EQUAL(command.Inputs[0], RealPath(first.Name()));
            UNIT_ASSERT_VALUES_EQUAL(command.Inputs[1], RealPath(third.Name()));
            UNIT_ASSERT_VALUES_EQUAL(command.Inputs[2], RealPath(second.Name()));
            UNIT_ASSERT_VALUES_EQUAL(command.Inputs[3], RealPath(first.Name()));
        }
    }

    Y_UNIT_TEST(ShouldSortByRecordEndRegardlessOfSkipping)
    {
        TTempFileHandle newer;
        TTempFileHandle older;
        WriteProfileLog(newer.Name(), 2000);
        WriteProfileLog(older.Name(), 1000);
        const char* args[] = {
            "test", "--profile-log", newer.Name().c_str(), older.Name().c_str(),
            "--no-skip-files"};
        TTestCommand unprobed;
        UNIT_ASSERT_VALUES_EQUAL(unprobed.Run(5, args), 0);
        UNIT_ASSERT_VALUES_EQUAL(unprobed.Inputs.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(unprobed.Inputs[0], RealPath(older.Name()));
        UNIT_ASSERT_VALUES_EQUAL(unprobed.Inputs[1], RealPath(newer.Name()));
        const char* probedArgs[] = {
            "test", "--profile-log", newer.Name().c_str(), older.Name().c_str()};
        TTestCommand probed;
        UNIT_ASSERT_VALUES_EQUAL(probed.Run(4, probedArgs), 0);
        UNIT_ASSERT_VALUES_EQUAL(probed.Inputs.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(probed.Inputs[0], RealPath(older.Name()));
        UNIT_ASSERT_VALUES_EQUAL(probed.Inputs[1], RealPath(newer.Name()));
    }

    Y_UNIT_TEST(ShouldSortByRecordsIgnoringFilenameAndKeepUnknownLast)
    {
        TTempDir directory;
        const TString base = directory.Name() + "/nfs-vhost-profile.log";
        TTempFileHandle current(base);
        TTempFileHandle newer(base + ".2026-09-22T15:22");
        TTempFileHandle older(base + ".2026-09-22T15:12");
        TTempFileHandle undated(base + ".other");
        WriteProfileLog(current.Name(), 3000);
        WriteProfileLog(newer.Name(), 1000);
        WriteProfileLog(older.Name(), 1000);
        TTestCommand command;
        const char* args[] = {
            "test", "--profile-log", current.Name().c_str(),
            newer.Name().c_str(), undated.Name().c_str(), older.Name().c_str()};
        UNIT_ASSERT_VALUES_EQUAL(command.Run(6, args), 0);
        UNIT_ASSERT_VALUES_EQUAL(command.Inputs.size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(command.Inputs[0], RealPath(newer.Name()));
        UNIT_ASSERT_VALUES_EQUAL(command.Inputs[1], RealPath(older.Name()));
        UNIT_ASSERT_VALUES_EQUAL(command.Inputs[2], RealPath(current.Name()));
        UNIT_ASSERT_VALUES_EQUAL(command.Inputs[3], RealPath(undated.Name()));
    }

    Y_UNIT_TEST(ShouldDeferPathValidationUntilInit)
    {
        TTempDir directory;
        const TString missing = directory.Name() + "/missing";
        const char* args[] = {"test", "--profile-log", missing.c_str()};
        TTestCommand command;
        const NLastGetopt::TOptsParseResultException parsed(
            &command.GetOpts(), 3, args);
        UNIT_ASSERT(parsed.Has("profile-log"));
    }

    Y_UNIT_TEST(ShouldValidateAllFilesBeforeExecuting)
    {
        TTempFileHandle input;
        const TString missing = input.Name() + ".missing";
        TTestCommand command;
        const char* args[] = {
            "test",
            "--profile-log",
            input.Name().c_str(),
            missing.c_str()};
        UNIT_ASSERT_VALUES_EQUAL(command.Run(4, args), 1);
        UNIT_ASSERT(command.Inputs.empty());

        TTestCommand optionCommand;
        const char* optionArgs[] = {
            "test",
            "--profile-log",
            input.Name().c_str(),
            "--profile-log",
            missing.c_str()};
        UNIT_ASSERT_VALUES_EQUAL(optionCommand.Run(5, optionArgs), 1);
        UNIT_ASSERT(optionCommand.Inputs.empty());
    }
}

}   // namespace NCloud::NFileStore::NProfileTool
