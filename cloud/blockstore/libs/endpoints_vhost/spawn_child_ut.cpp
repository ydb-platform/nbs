#include "spawn_child.h"

#include <library/cpp/testing/unittest/registar.h>

#include <util/folder/path.h>
#include <util/generic/maybe.h>
#include <util/generic/scope.h>
#include <util/generic/strbuf.h>
#include <util/generic/string.h>
#include <util/stream/file.h>
#include <util/string/cast.h>
#include <util/system/env.h>
#include <util/system/file.h>
#include <util/system/tempfile.h>

#include <pthread.h>
#include <sys/stat.h>
#include <sys/wait.h>

#include <cerrno>
#include <csignal>
#include <cstdlib>
#include <thread>
#include <utility>

namespace NCloud::NBlockStore::NServer {

namespace {

////////////////////////////////////////////////////////////////////////////////

TString ReadAll(TFileHandle& handle)
{
    return TUnbufferedFileInput(TFile(handle.Release())).ReadAll();
}

ui64 ReadSignalMask(TStringBuf status, TStringBuf field)
{
    TStringBuf prefix;
    TStringBuf signals;
    UNIT_ASSERT(status.TrySplit(field, prefix, signals));
    constexpr auto HexBase = 16;
    return IntFromString<ui64, HexBase>(signals.Before('\n'));
}

bool IsNotFound(const TServiceError& error)
{
    return error.GetCode() == MAKE_SYSTEM_ERROR(ENOENT);
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace

Y_UNIT_TEST_SUITE(TSpawnChildTest)
{
    Y_UNIT_TEST(ShouldSpawnProcessAndPassArgs)
    {
        auto child = SpawnChild(
            "/bin/sh",
            {
                "-c",
                R"(printf '%s' "$1" && printf '%s' "$2" >&2)",
                "sh",
                "a b",
                "err",
            },
            {});

        UNIT_ASSERT_VALUES_EQUAL(S_OK, child.Wait().GetCode());

        UNIT_ASSERT_VALUES_EQUAL("a b", ReadAll(child.StdOut));
        UNIT_ASSERT_VALUES_EQUAL("err", ReadAll(child.StdErr));
    }

    Y_UNIT_TEST(ShouldBlockRequestedSignalsOnlyInChild)
    {
        sigset_t original{};
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            ::pthread_sigmask(SIG_SETMASK, nullptr, &original));
        auto mask = original;
        ::sigdelset(&mask, SIGINT);
        ::sigdelset(&mask, SIGUSR1);
        ::sigaddset(&mask, SIGUSR2);
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            ::pthread_sigmask(SIG_SETMASK, &mask, nullptr));
        Y_DEFER
        {
            ::pthread_sigmask(SIG_SETMASK, &original, nullptr);
        };

        auto plain = SpawnChild("/bin/cat", {"/proc/self/status"}, {});
        UNIT_ASSERT_VALUES_EQUAL(S_OK, plain.Wait().GetCode());
        const auto inherited =
            ReadSignalMask(ReadAll(plain.StdOut), "SigBlk:\t");
        const auto requested = (1ULL << (SIGINT - 1)) | (1ULL << (SIGUSR1 - 1));
        UNIT_ASSERT_VALUES_EQUAL(0, inherited & requested);
        UNIT_ASSERT(inherited & (1ULL << (SIGUSR2 - 1)));

        auto child =
            SpawnChild("/bin/cat", {"/proc/self/status"}, {SIGINT, SIGUSR1});
        const auto sent = child.SendSignal(SIGUSR1);
        UNIT_ASSERT_VALUES_EQUAL(S_OK, child.Wait().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(0, sent);
        UNIT_ASSERT_VALUES_EQUAL(
            inherited | requested,
            ReadSignalMask(ReadAll(child.StdOut), "SigBlk:\t"));

        UNIT_ASSERT_VALUES_EQUAL(
            0,
            ::pthread_sigmask(SIG_SETMASK, nullptr, &mask));
        UNIT_ASSERT_VALUES_EQUAL(0, ::sigismember(&mask, SIGINT));
        UNIT_ASSERT_VALUES_EQUAL(0, ::sigismember(&mask, SIGUSR1));
        UNIT_ASSERT_VALUES_EQUAL(1, ::sigismember(&mask, SIGUSR2));
    }

    Y_UNIT_TEST(ShouldKeepBlockedSignalPendingWhenIgnoredByParent)
    {
        struct sigaction ignore{};
        ignore.sa_handler = SIG_IGN;
        ::sigemptyset(&ignore.sa_mask);
        struct sigaction original{};
        UNIT_ASSERT_VALUES_EQUAL(0, ::sigaction(SIGUSR1, &ignore, &original));
        Y_DEFER
        {
            ::sigaction(SIGUSR1, &original, nullptr);
        };

        auto child = SpawnChild("/bin/sleep", {"60"}, {SIGUSR1});
        UNIT_ASSERT_VALUES_EQUAL(0, child.SendSignal(SIGUSR1));

        const auto status =
            TFileInput("/proc/" + ToString(child.GetPid()) + "/status")
                .ReadAll();
        const auto usr1 = 1ULL << (SIGUSR1 - 1);
        UNIT_ASSERT(ReadSignalMask(status, "SigIgn:\t") & usr1);
        UNIT_ASSERT(ReadSignalMask(status, "SigBlk:\t") & usr1);
        UNIT_ASSERT(ReadSignalMask(status, "ShdPnd:\t") & usr1);
    }

    Y_UNIT_TEST(ShouldResolveBinaryPathThroughPath)
    {
        TTempFile script(MakeTempName(".", "spawn-child-"));
        const auto name = TFsPath(script.Name()).Basename();

        {
            TUnbufferedFileOutput out(script.Name());
            out << "#!/bin/sh\nprintf ok\n";
        }
        UNIT_ASSERT_VALUES_EQUAL(0, ::chmod(script.Name().c_str(), 0700));

        const auto oldPath = TryGetEnv("PATH");
        Y_DEFER {
            if (oldPath) {
                ::setenv("PATH", oldPath->c_str(), 1);
            } else {
                ::unsetenv("PATH");
            }
        };

        // PATH does not contain the current directory.
        SetEnv("PATH", "/nonexistent");
        UNIT_ASSERT_EXCEPTION_SATISFIES(
            SpawnChild(name, {}, {}),
            TServiceError,
            IsNotFound);

        auto child = SpawnChild(script.Name(), {}, {});

        UNIT_ASSERT_VALUES_EQUAL(S_OK, child.Wait().GetCode());
        UNIT_ASSERT_VALUES_EQUAL("ok", ReadAll(child.StdOut));

        // PATH contains the current directory.
        SetEnv("PATH", ".");
        auto pathChild = SpawnChild(name, {}, {});

        UNIT_ASSERT_VALUES_EQUAL(S_OK, pathChild.Wait().GetCode());
        UNIT_ASSERT_VALUES_EQUAL("ok", ReadAll(pathChild.StdOut));
    }

    Y_UNIT_TEST(ShouldThrowWhenExecFails)
    {
        UNIT_ASSERT_EXCEPTION_SATISFIES(
            SpawnChild("/nonexistent/binary", {}, {}),
            TServiceError,
            [](const TServiceError& error)
            {
                return IsNotFound(error) &&
                       error.GetMessage().Contains("/nonexistent/binary");
            });
    }

    Y_UNIT_TEST(ShouldClearPidIfChildWasAlreadyReaped)
    {
        auto child = SpawnChild("/bin/true", {}, {});
        const auto pid = child.GetPid();
        pid_t waited = 0;
        do {
            waited = ::waitpid(pid, nullptr, 0);
        } while (waited == -1 && errno == EINTR);

        UNIT_ASSERT_VALUES_EQUAL(pid, waited);
        UNIT_ASSERT_VALUES_EQUAL(
            MAKE_SYSTEM_ERROR(ECHILD),
            child.Wait().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(0, child.GetPid());
        UNIT_ASSERT_VALUES_EQUAL(E_INVALID_STATE, child.Wait().GetCode());
    }

    Y_UNIT_TEST(ShouldReapChildWithoutSupervisor)
    {
        pid_t pid = 0;
        {
            auto child = SpawnChild("/bin/sleep", {"5"}, {});
            pid = child.GetPid();
            auto owner = std::move(child);
        }

        const auto waited = ::waitpid(pid, nullptr, WNOHANG);
        const auto waitError = errno;
        UNIT_ASSERT_VALUES_EQUAL(-1, waited);
        UNIT_ASSERT_VALUES_EQUAL(ECHILD, waitError);
    }

    Y_UNIT_TEST(ShouldIgnoreSignalsAfterMoveAndWait)
    {
        auto child = SpawnChild("/bin/true", {}, {});
        auto owner = std::move(child);
        UNIT_ASSERT_VALUES_EQUAL(0, child.GetPid());
        UNIT_ASSERT_VALUES_EQUAL(0, child.SendSignal(-1));
        UNIT_ASSERT_VALUES_EQUAL(S_OK, owner.Wait().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(0, owner.SendSignal(-1));
    }

    Y_UNIT_TEST(ShouldKillChildWhileWaiting)
    {
        auto child = SpawnChild("/bin/sleep", {"5"}, {});
        std::thread stopper([&] { child.Kill(); });
        const auto result = child.Wait();
        stopper.join();

        UNIT_ASSERT_VALUES_EQUAL(MAKE_SYSTEM_ERROR(SIGKILL), result.GetCode());
        UNIT_ASSERT_VALUES_EQUAL(0, child.GetPid());
        UNIT_ASSERT_VALUES_EQUAL(E_INVALID_STATE, child.Wait().GetCode());
    }
}

}   // namespace NCloud::NBlockStore::NServer
