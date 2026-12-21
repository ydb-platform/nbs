#include "spawn_child.h"

#include <util/folder/path.h>
#include <util/generic/yexception.h>
#include <util/string/builder.h>
#include <util/string/cast.h>

#include <fcntl.h>
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cstring>

namespace NCloud::NBlockStore::NServer {

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TPipe
{
    TFileHandle R;
    TFileHandle W;

    TPipe()
    {
        int fds[2] {};
        Y_ENSURE(!::pipe2(fds, O_CLOEXEC | O_NONBLOCK));
        TFileHandle r {fds[0]};
        TFileHandle w {fds[1]};

        r.Swap(R);
        w.Swap(W);
    }

    void LinkTo(int fd)
    {
        R.Close();

        TFileHandle h {fd};

        h.LinkTo(W);
        h.Release();
    }
};

void WriteAll(int fd, const char* data, size_t size) noexcept
{
    while (size) {
        const ssize_t written = ::write(fd, data, size);
        if (written == -1 && errno == EINTR) {
            continue;
        }
        if (written <= 0) {
            return;
        }
        data += written;
        size -= static_cast<size_t>(written);
    }
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace

TChild::TChild(TChild&& rhs) noexcept
{
    Swap(rhs);
}

TChild& TChild::operator=(TChild&& rhs) noexcept
{
    Swap(rhs);

    return *this;
}

void TChild::Swap(TChild& rhs) noexcept
{
    std::swap(Pid, rhs.Pid);
    StdOut.Swap(rhs.StdOut);
    StdErr.Swap(rhs.StdErr);
}

int TChild::SendSignal(int sig) const noexcept
{
    return ::kill(Pid, sig);
}

void TChild::Terminate() const noexcept
{
    SendSignal(SIGTERM);
}

void TChild::Kill() const noexcept
{
    SendSignal(SIGKILL);
}

NProto::TError TChild::Wait() const
{
    int status = 0;

    if (::waitpid(Pid, &status, 0) == -1) {
        int err = errno;
        return MakeError(
            MAKE_SYSTEM_ERROR(err),
            TStringBuilder() << "waitpid: " << ::strerror(err));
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
    TVector<TString> args)
{
    args.push_back("--blockstore-service-pid=" + ToString(::getpid()));

    // Resolve the path before the fork: execvp() searches PATH for relative
    // names, which is not async-signal-safe, so use execv() with an absolute
    // path. VhostServerPath is a filesystem path (see PrefetchBinaryToCache).
    TFsPath binary = TFsPath{binaryPath};
    if (binary.IsRelative()) {
        binary = TFsPath::Cwd() / binary;
    }

    TPipe stdOut;
    TPipe stdErr;

    // Make allocations before the fork() call. In rare cases, the tcmalloc can
    // deadlock on allocation because other threads have locked mutexes that
    // would never be unlocked since the threads that placed the locks are not
    // duplicated in the child.
    TVector<char*> qargs;
    qargs.reserve(args.size() + 2);

    // Following "const_cast"s are safe:
    // http://pubs.opengroup.org/onlinepubs/9699919799/functions/exec.html
    qargs.push_back(const_cast<char*>(binaryPath.data()));
    for (auto& arg: args) {
        qargs.push_back(const_cast<char*>(arg.data()));
    }
    qargs.emplace_back();

    pid_t childPid = ::fork();

    // WARNING: Don't make heap allocations here!
    {
        if (childPid == -1) {
            int err = errno;
            char buf[64]{};
            STORAGE_THROW_SERVICE_ERROR(MAKE_SYSTEM_ERROR(err))
                << "fork error: " << ::strerror_r(err, buf, sizeof(buf));
        }

        if (childPid) {
            // Parent process.
            return TChild{childPid, std::move(stdOut.R), std::move(stdErr.R)};
        }

        // child process

        stdOut.LinkTo(STDOUT_FILENO);
        stdErr.LinkTo(STDERR_FILENO);

        ::execv(binary.c_str(), qargs.data());
    }

    // exec failed. Y_ABORT is not safe here: Panic() allocates memory and
    // locks a mutex, which can deadlock in the forked child. Report the error
    // with async-signal-safe calls and terminate the child.
    int err = errno;
    char buf[64] {};
    const char* message = ::strerror_r(err, buf, sizeof(buf));

    constexpr char prefix[] = "Process was not created: ";
    WriteAll(STDERR_FILENO, prefix, sizeof(prefix) - 1);
    WriteAll(STDERR_FILENO, message, ::strlen(message));
    WriteAll(STDERR_FILENO, "\n", 1);
    ::_exit(127);
}

}   // namespace NCloud::NBlockStore::NServer
