#pragma once

#include <cloud/storage/core/libs/common/error.h>

#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/system/file.h>
#include <util/system/mutex.h>

#include <sys/types.h>

namespace NCloud::NBlockStore::NServer {

////////////////////////////////////////////////////////////////////////////////

struct TChild
{
private:
    TMutex Mutex;
    pid_t Pid = 0;

public:
    TFileHandle StdOut;
    TFileHandle StdErr;

    explicit TChild(pid_t pid)
        : Pid{pid}
    {}

    TChild(pid_t pid, TFileHandle stdOut, TFileHandle stdErr)
        : Pid{pid}
        , StdOut{std::move(stdOut)}
        , StdErr{std::move(stdErr)}
    {}

    TChild(const TChild&) = delete;
    TChild& operator=(const TChild&) = delete;

    TChild(TChild&& rhs) noexcept;

    // Call only before Wait() starts or after it returns.
    [[nodiscard]] pid_t GetPid() const noexcept
    {
        return Pid;
    }

    int SendSignal(int sig) noexcept;
    void Terminate() noexcept;
    void Kill() noexcept;

    // Only one thread may wait. Signal methods may run concurrently with
    // Wait() and become no-ops once the child is reaped or ECHILD is reported.
    NProto::TError Wait();
};

// Spawns the binary with the given args; a name without a slash is searched in
// PATH. Executable scripts need a shebang. Throws TServiceError on failure.
TChild SpawnChild(const TString& binaryPath, const TVector<TString>& args);

}   // namespace NCloud::NBlockStore::NServer
