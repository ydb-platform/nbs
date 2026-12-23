#pragma once

#include <cloud/storage/core/libs/common/error.h>

#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/system/file.h>
#include <util/system/mutex.h>

#include <sys/types.h>

#include <initializer_list>
#include <memory>

namespace NCloud::NBlockStore::NServer {

////////////////////////////////////////////////////////////////////////////////

struct TChild
{
private:
    struct TState
    {
        TMutex Mutex;
        pid_t Pid = 0;
    };

    std::unique_ptr<TState> State = std::make_unique<TState>();

    friend TChild SpawnChild(
        const TString& binaryPath,
        const TVector<TString>& args,
        std::initializer_list<int> signalsToBlock);
    TChild() = default;

public:
    TFileHandle StdOut;
    TFileHandle StdErr;

    TChild(TChild&&) noexcept = default;

    // Kills and reaps the child if it has not been waited for.
    ~TChild();

    // Call only before Wait() starts or after it returns.
    [[nodiscard]] pid_t GetPid() const noexcept
    {
        return State ? State->Pid : 0;
    }

    int SendSignal(int sig) noexcept;
    void Kill() noexcept;

    // Only one thread may wait. Signal methods may run concurrently with
    // Wait() and become no-ops once the child is reaped or ECHILD is reported.
    NProto::TError Wait();
};

// Spawns the binary with the given args; a name without a slash is searched in
// PATH. Executable scripts need a shebang. Errors reported by posix_spawnp
// throw TServiceError. On Linux, reporting exec errors this way requires
// glibc 2.24 or newer. Older glibc may return a child that exits with 127.
// The child inherits the calling thread's signal mask and additionally
// blocks signalsToBlock before exec.
TChild SpawnChild(
    const TString& binaryPath,
    const TVector<TString>& args,
    std::initializer_list<int> signalsToBlock);

}   // namespace NCloud::NBlockStore::NServer
