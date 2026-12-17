#pragma once

#include "public.h"

#include <cloud/storage/core/libs/common/error.h>

#include <util/folder/path.h>
#include <util/generic/ptr.h>
#include <util/generic/string.h>

namespace NCloud::NFileStore::NFuse {

////////////////////////////////////////////////////////////////////////////////

// Holds the advisory lock on an acquired state file. The guard is owned by
// the loop that has acquired the file, so the lock lives as long as the loop
// does: destroying the guard releases the lock keeping the file alive, so
// that a future session can restore the state, e.g. when the loop is
// suspended or dropped because its start has failed. DeleteStateFile() is
// for the case when the state is not needed anymore, i.e. when the session
// is destroyed.
class TAcquireStateFileGuard
{
public:
    // Implementation detail of the persistent state manager.
    struct TImpl;

private:
    THolder<TImpl> Impl;

public:
    TAcquireStateFileGuard();
    explicit TAcquireStateFileGuard(THolder<TImpl> impl);
    TAcquireStateFileGuard(TAcquireStateFileGuard&& other) noexcept;
    TAcquireStateFileGuard& operator=(TAcquireStateFileGuard&& other) noexcept;
    ~TAcquireStateFileGuard();

    // Whether a state file is held.
    explicit operator bool() const;

    // Path to the held state file. Aborts if the guard holds none.
    const TFsPath& GetFilePath() const;

    // Target size selected during acquisition; may differ from the current
    // file size. Undersized requests for existing files use their current size.
    // Aborts if the guard holds none.
    ui64 GetTargetStateFileSize() const;

    // Releases the lock and removes the state file, and the session directory
    // too once it is empty. Leaves the guard holding nothing; no-op if it
    // holds nothing already.
    NProto::TError DeleteStateFile();

private:
    void Reset() noexcept;
};

////////////////////////////////////////////////////////////////////////////////

// Manages the local per-session state files of the FUSE driver components
// (HandleOpsQueue, WriteBackCache and DirectoryHandleStorage): their
// creation and advisory locking. The acquired files are handed out as guards
// which take care of the locks and of the cleanup.
//
// A single instance is shared by all filesystem loops, so it serves any
// number of filesystems and sessions at the same time.
struct IPersistentStateManager
{
    virtual ~IPersistentStateManager() = default;

    // HandleOpsQueue

    // Returns true iff the component is configured and the state file of the
    // given session is present, as known from the listing of the state
    // files (which is what the error, if any, is about).
    virtual TResultOrError<bool> HasHandleOpsQueueState(
        const TString& fileSystemId,
        const TString& sessionId) = 0;
    // If the corresponding state file exists, acquires the advisory lock and
    // returns the file, otherwise creates the file first, unless the total
    // size limit of the component is reached. That is the only case in which
    // an empty guard is returned without an error: it means the component is
    // not to be used, since there is no state file for it.
    // stateFileSize must be positive and is used to create and account a
    // new file. Zero returns E_ARGUMENT even if the file already exists.
    virtual TResultOrError<TAcquireStateFileGuard>
    AcquireHandleOpsQueueStateFile(
        const TString& fileSystemId,
        const TString& sessionId,
        ui64 stateFileSize) = 0;

    // WriteBackCache

    virtual TResultOrError<bool> HasWriteBackCacheState(
        const TString& fileSystemId,
        const TString& sessionId) = 0;
    // If the corresponding state file exists, acquires the advisory lock and
    // returns the file, otherwise creates the file first, unless the requested
    // size is below the minimum or the total size limit would be exceeded.
    // These cases return an empty guard without an error: the component is
    // not to be used, since there is no state file for it.
    // stateFileSize must be positive and is used to create and account a
    // new file. Zero returns E_ARGUMENT even if the file already exists.
    // Positive sizes below the minimum reject new-file creation and preserve
    // the current size of existing files. Both cases report a critical event.
    virtual TResultOrError<TAcquireStateFileGuard>
    AcquireWriteBackCacheStateFile(
        const TString& fileSystemId,
        const TString& sessionId,
        ui64 stateFileSize) = 0;

    // DirectoryHandleStorage

    virtual TResultOrError<bool> HasDirectoryHandleStorageState(
        const TString& fileSystemId,
        const TString& sessionId) = 0;
    // If the corresponding state file exists, acquires the advisory lock and
    // returns the file, otherwise creates the file first.
    virtual TResultOrError<TAcquireStateFileGuard>
    AcquireDirectoryHandleStorageStateFile(
        const TString& fileSystemId,
        const TString& sessionId) = 0;
};

////////////////////////////////////////////////////////////////////////////////

struct TPersistentStateManagerConfig
{
    // Directory where the state files of all the components are kept. Empty
    // means that no component is configured.
    TString PersistentStateDirectoryPath;

    // Limit of the total size of the HandleOpsQueue state files of all the
    // filesystems and sessions. 0 disables the limiting.
    ui64 HandleOpsQueueTotalSizeLimit = 0;

    ui64 WriteBackCacheMinStateFileSize = 0;
    ui64 WriteBackCacheTotalSizeLimit = 0;
};

// Creates the manager which keeps the state files under the configured
// directory, following the layout:
// <PersistentStateDirectoryPath>/<fileSystemId>/<sessionId>/<stateFileName>
// The components share the session directory, telling their state files
// apart by name.
//
// If the directory is not set, no component is configured: acquiring a state
// file fails with an error and Has*State() returns false.
//
// For HandleOpsQueue and WriteBackCache, quota accounting reserves the larger
// of each file's known size and effective target size. The limit applies only
// to new files; existing files bypass it with valid acquisition arguments.
IPersistentStateManagerPtr CreatePersistentStateManager(
    TPersistentStateManagerConfig config);

// Creates a manager which manages no state files at all: Has*State() returns
// false and Acquire*StateFile() fails. Suitable for the cases where no state
// files are used at all.
IPersistentStateManagerPtr CreatePersistentStateManagerStub();

}   // namespace NCloud::NFileStore::NFuse
