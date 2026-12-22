#include "spawn_child.h"

#include <util/generic/strbuf.h>
#include <util/generic/yexception.h>
#include <util/string/builder.h>
#include <util/string/split.h>
#include <util/system/sigset.h>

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

void WriteDecimal(int fd, int value) noexcept
{
    char buf[16] {};
    size_t pos = sizeof(buf);

    unsigned v = static_cast<unsigned>(value);
    do {
        buf[--pos] = static_cast<char>('0' + v % 10);
        v /= 10;
    } while (v);

    WriteAll(fd, buf + pos, sizeof(buf) - pos);
}

void ReportExecError(int err) noexcept
{
    // The parent logs stderr lines as JSON.
    constexpr char prefix[] =
        R"({"priority":3,"message":"Process was not created: errno=)";
    constexpr char suffix[] = "\"}\n";

    WriteAll(STDERR_FILENO, prefix, sizeof(prefix) - 1);
    WriteDecimal(STDERR_FILENO, err);
    WriteAll(STDERR_FILENO, suffix, sizeof(suffix) - 1);
}

void ResetCaughtSignalHandlers() noexcept
{
    struct sigaction sa;

    for (int sig = 1; sig < NSIG; ++sig) {
        if (::sigaction(sig, nullptr, &sa) != 0) {
            continue;
        }

        // Keep ignored signals ignored: vhost-server needs SIGUSR1 ignored.
        if (sa.sa_handler == SIG_IGN || sa.sa_handler == SIG_DFL) {
            continue;
        }

        sa.sa_handler = SIG_DFL;
        sa.sa_flags = 0;
        SigEmptySet(&sa.sa_mask);

        ::sigaction(sig, &sa, nullptr);
    }
}

TString ResolveBinaryPath(const TString& path)
{
    if (path.find('/') != TString::npos) {
        return path;
    }

    // execv() does not search PATH; doing it in the child is not
    // async-signal-safe.
    TString pathEnv;
    if (const char* env = ::getenv("PATH")) {
        pathEnv = env;
    } else {
        char buf[128] {};
        const size_t len = ::confstr(_CS_PATH, buf, sizeof(buf));
        pathEnv = TString(buf, len > 0 ? len - 1 : 0);
    }

    for (TStringBuf dir: StringSplitter(pathEnv).Split(':')) {
        const TString candidate =
            dir.empty() ? path : TString(dir) + "/" + path;

        if (::access(candidate.c_str(), X_OK) == 0) {
            return candidate;
        }
    }

    return path;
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
    pid_t result = 0;

    do {
        result = ::waitpid(Pid, &status, 0);
    } while (result == -1 && errno == EINTR);

    if (result == -1) {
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
    const TVector<TString>& args)
{
    const TString binary = ResolveBinaryPath(binaryPath);

    TPipe stdOut;
    TPipe stdErr;

    // Allocate before the fork: the child inherits the allocator state and can
    // deadlock on malloc.
    TVector<char*> qargs;
    qargs.reserve(args.size() + 2);

    // Following "const_cast"s are safe:
    // http://pubs.opengroup.org/onlinepubs/9699919799/functions/exec.html
    qargs.push_back(const_cast<char*>(binaryPath.data()));
    for (const auto& arg: args) {
        qargs.push_back(const_cast<char*>(arg.data()));
    }
    qargs.emplace_back();

    // Block all signals so inherited handlers cannot run in the child before
    // exec().
    sigset_t allSignals;
    SigFillSet(&allSignals);

    sigset_t oldSignals;
    const int maskError = SigProcMask(SIG_SETMASK, &allSignals, &oldSignals);
    if (maskError != 0) {
        char buf[64]{};
        STORAGE_THROW_SERVICE_ERROR(MAKE_SYSTEM_ERROR(maskError))
            << "pthread_sigmask error: "
            << ::strerror_r(maskError, buf, sizeof(buf));
    }

    const pid_t childPid = ::fork();

    if (childPid == -1) {
        SigProcMask(SIG_SETMASK, &oldSignals, nullptr);

        int err = errno;
        char buf[64]{};
        STORAGE_THROW_SERVICE_ERROR(MAKE_SYSTEM_ERROR(err))
            << "fork error: " << ::strerror_r(err, buf, sizeof(buf));
    }

    if (childPid == 0) {
        // Only async-signal-safe operations are allowed here.

        // Reset the inherited handlers while the signals are still blocked.
        ResetCaughtSignalHandlers();

        stdOut.LinkTo(STDOUT_FILENO);
        stdErr.LinkTo(STDERR_FILENO);

        const int childMaskError =
            SigProcMask(SIG_SETMASK, &oldSignals, nullptr);
        if (childMaskError != 0) {
            ReportExecError(childMaskError);
            ::_exit(127);
        }

        ::execv(binary.c_str(), qargs.data());

        // Y_ABORT is not safe here: Panic() allocates and locks a mutex.
        ReportExecError(errno);
        ::_exit(127);
    }

    SigProcMask(SIG_SETMASK, &oldSignals, nullptr);

    return TChild{childPid, std::move(stdOut.R), std::move(stdErr.R)};
}

}   // namespace NCloud::NBlockStore::NServer
