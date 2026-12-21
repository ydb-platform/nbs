#pragma once

#include <cloud/storage/core/libs/common/error.h>

#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/system/file.h>

#include <sys/types.h>

namespace NCloud::NBlockStore::NServer {

////////////////////////////////////////////////////////////////////////////////

struct TChild
{
    pid_t Pid = 0;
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
    TChild& operator=(TChild&& rhs) noexcept;

    void Swap(TChild& rhs) noexcept;

    int SendSignal(int sig) const noexcept;
    void Terminate() const noexcept;
    void Kill() const noexcept;

    NProto::TError Wait() const;
};

// Spawns the binary with the given args. Appends
// "--blockstore-service-pid=<pid>" to args and resolves a relative path
// against the current directory before the fork. On exec failure the child
// writes "Process was not created: ..." to stderr and exits with code 127.
TChild SpawnChild(const TString& binaryPath, TVector<TString> args);

}   // namespace NCloud::NBlockStore::NServer
