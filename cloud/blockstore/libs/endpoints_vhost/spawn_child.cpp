#include "spawn_child.h"

#include <util/generic/scope.h>
#include <util/string/builder.h>
#include <util/system/guard.h>

#include <fcntl.h>
#include <pthread.h>
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <csignal>
#include <system_error>
#include <utility>

namespace NCloud::NBlockStore::NServer {

namespace {

////////////////////////////////////////////////////////////////////////////////

TString FormatSystemError(const char* operation, int err)
{
    return TStringBuilder()
           << operation << ": " << std::generic_category().message(err);
}

void CheckSystemError(const char* operation, int err)
{
    if (err != 0) {
        STORAGE_THROW_SERVICE_ERROR(MAKE_SYSTEM_ERROR(err))
            << FormatSystemError(operation, err);
    }
}

struct TPipe
{
    TFileHandle R;
    TFileHandle W;

    TPipe()
    {
        std::array<int, 2> fds{};
        CheckSystemError(
            "pipe2",
            ::pipe2(fds.data(), O_CLOEXEC | O_NONBLOCK) == 0 ? 0 : errno);

        R = TFileHandle{fds.front()};
        W = TFileHandle{fds.back()};
    }
};

////////////////////////////////////////////////////////////////////////////////

}   // namespace

TChild::~TChild()
{
    if (GetPid() > 0) {
        Kill();
        Wait();
    }
}

int TChild::SendSignal(int sig) noexcept
{
    if (!State) {
        return 0;
    }

    TGuard<TMutex> guard(State->Mutex);
    return State->Pid > 0 ? ::kill(State->Pid, sig) : 0;
}

void TChild::Kill() noexcept
{
    SendSignal(SIGKILL);
}

NProto::TError TChild::Wait()
{
    const pid_t pid = GetPid();
    if (pid <= 0) {
        return MakeError(E_INVALID_STATE, "no process to wait for");
    }

    // The pid cannot be reused until the process is reaped below.
    siginfo_t info {};
    pid_t result = 0;

    do {
        result = ::waitid(P_PID, pid, &info, WEXITED | WNOWAIT);
    } while (result == -1 && errno == EINTR);

    const int waitError = result == -1 ? errno : 0;
    if (waitError == 0 || waitError == ECHILD) {
        TGuard<TMutex> guard(State->Mutex);
        State->Pid = 0;
    }

    if (waitError) {
        return MakeError(
            MAKE_SYSTEM_ERROR(waitError),
            FormatSystemError("waitid", waitError));
    }

    int status = 0;
    do {
        result = ::waitpid(pid, &status, 0);
    } while (result == -1 && errno == EINTR);

    if (result == -1) {
        int err = errno;
        return MakeError(
            MAKE_SYSTEM_ERROR(err),
            FormatSystemError("waitpid", err));
    }

    if (WIFSIGNALED(status)) {
        const char* message =
            WCOREDUMP(status) ? "core dump" : "terminated by a signal";

        return MakeError(MAKE_SYSTEM_ERROR(WTERMSIG(status)), message);
    }

    if (WIFEXITED(status) && WEXITSTATUS(status)) {
        return MakeError(MAKE_SYSTEM_ERROR(WEXITSTATUS(status)));
    }

    return {};
}

TChild SpawnChild(
    const TString& binaryPath,
    const TVector<TString>& args,
    std::initializer_list<int> signalsToBlock)
{
    TPipe stdOut;
    TPipe stdErr;

    TVector<char*> qargs;
    qargs.reserve(args.size() + 2);

    // The const_casts are safe: posix_spawnp() does not modify argv.
    qargs.push_back(const_cast<char*>(binaryPath.data()));
    for (const auto& arg: args) {
        qargs.push_back(const_cast<char*>(arg.data()));
    }
    qargs.emplace_back();

    posix_spawn_file_actions_t actions;
    CheckSystemError(
        "posix_spawn_file_actions_init",
        ::posix_spawn_file_actions_init(&actions));
    Y_DEFER {
        ::posix_spawn_file_actions_destroy(&actions);
    };

    CheckSystemError(
        "posix_spawn_file_actions_adddup2 stdout",
        ::posix_spawn_file_actions_adddup2(&actions, stdOut.W, STDOUT_FILENO));
    CheckSystemError(
        "posix_spawn_file_actions_adddup2 stderr",
        ::posix_spawn_file_actions_adddup2(&actions, stdErr.W, STDERR_FILENO));

    sigset_t mask{};
    CheckSystemError(
        "pthread_sigmask",
        ::pthread_sigmask(SIG_SETMASK, nullptr, &mask));
    for (int sig: signalsToBlock) {
        CheckSystemError("sigaddset", ::sigaddset(&mask, sig) == 0 ? 0 : errno);
    }

    posix_spawnattr_t attrs;
    CheckSystemError("posix_spawnattr_init", ::posix_spawnattr_init(&attrs));
    Y_DEFER
    {
        ::posix_spawnattr_destroy(&attrs);
    };

    CheckSystemError(
        "posix_spawnattr_setsigmask",
        ::posix_spawnattr_setsigmask(&attrs, &mask));
    CheckSystemError(
        "posix_spawnattr_setflags",
        ::posix_spawnattr_setflags(&attrs, POSIX_SPAWN_SETSIGMASK));

    TChild child;
    child.StdOut = std::move(stdOut.R);
    child.StdErr = std::move(stdErr.R);

    pid_t pid = 0;
    // No code of ours runs in the child process.
    const int err = ::posix_spawnp(
        &pid,
        binaryPath.c_str(),
        &actions,
        &attrs,
        qargs.data(),
        ::environ);
    if (err) {
        STORAGE_THROW_SERVICE_ERROR(MAKE_SYSTEM_ERROR(err))
            << FormatSystemError("posix_spawnp", err)
            << ", binary: " << binaryPath.Quote();
    }

    child.State->Pid = pid;
    return child;
}

}   // namespace NCloud::NBlockStore::NServer
