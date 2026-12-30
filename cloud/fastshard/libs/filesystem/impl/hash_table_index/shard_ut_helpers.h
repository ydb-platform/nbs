#pragma once

#include <cloud/fastshard/libs/filesystem/iface/fs.h>
#include <cloud/fastshard/libs/storage_group/storage_group.h>

#include <cloud/storage/core/libs/common/error.h>

#include <silk/fibers/event.h>

#include <library/cpp/threading/future/future.h>

#include <util/generic/buffer.h>
#include <util/generic/vector.h>

#include <atomic>
#include <functional>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

/**
 * An error which is returned a limited number of times and then turns into
 * S_OK.
 */
struct TInjectedError
{
    NCloud::NProto::TError E;
    ui64 Ttl = 0;

    /**
     * Arms the error.
     *
     * @param e - The error to return.
     * @param ttl - The number of calls which get the error.
     */
    void Set(NCloud::NProto::TError e, ui64 ttl);

    /**
     * Returns the armed error and decrements its ttl, or S_OK if the error
     * isn't armed.
     *
     * @return - The error to return from the current call.
     */
    NCloud::NProto::TError Get();
};

////////////////////////////////////////////////////////////////////////////////

/**
 * A storage group which keeps the pages in memory, applies each log record
 * at once and can fail reads and writes on demand.
 */
struct TInMemoryStorageGroup: IStorageGroup
{
    const ui64 PageSize;

    TVector<TBuffer> Pages;
    TInjectedError ReadError;
    TInjectedError WriteError;
    // Once the given number of writes succeeds, the rest are rejected.
    std::atomic<ui64> WritesBeforeRejection = Max<ui64>();
    // Once the given number of writes succeeds, the rest hang until TearDown.
    std::atomic<ui64> WritesBeforeHang = Max<ui64>();
    std::atomic<bool> HasHungWrite = false;
    silk::FiberEvent TornDown;
    ui64 LastLsn = 0;
    TVector<TLsnLink> WriteLinks;

    //
    // Called by the requests before they do anything, e.g. to block them.
    // Set before the requests which may call them are sent.
    //

    std::function<void(const TVector<TPageGroupRef>&)> OnReadPages;
    std::function<void(const TLsnLink&)> OnWriteLogRecord;

    TInMemoryStorageGroup(ui64 pageSize, ui64 pageCount);

    TResultOrError<ui64> Init(ui64 generation) override;
    void TearDown() override;

    NCloud::NProto::TError WriteLogRecord(
        NCloud::NProto::TDeviceRequestHeaders headers,
        TVector<TPageGroup> pageGroups,
        TLsnLink link) override;

    NCloud::NProto::TError ReadPages(
        NCloud::NProto::TDeviceRequestHeaders headers,
        const TVector<TPageGroupRef>& pageGroupRefs,
        TVector<TPageGroup>* pageGroups) override;
    TResultOrError<EDeviceReplicationState> MigrateDevice(
        const TString& sourceUUID,
        TStorageDevice target) override;
    NCloud::NProto::TError CompleteMigration(
        const TString& targetUUID) override;
    NCloud::NProto::TError AbortMigration(const TString& targetUUID) override;
};

////////////////////////////////////////////////////////////////////////////////

//
// Blocks the first storage request which passes it until Release. Passed in
// the fiber of the request, released from the test thread.
//

class TGate
{
private:
    NThreading::TPromise<void> Entered = NThreading::NewPromise<void>();
    silk::FiberEvent Released;
    std::atomic<bool> Armed = true;

public:
    ~TGate()
    {
        Release();
    }

    void Pass()
    {
        if (Armed.exchange(false)) {
            Entered.SetValue();
            Released.wait();
        }
    }

    void WaitEntered()
    {
        Entered.GetFuture().Wait();
    }

    void Release()
    {
        Released.set();
    }
};

////////////////////////////////////////////////////////////////////////////////

/**
 * Session setup helpers.
 */
NProto::TError TryInitSession(IFileSystemShard& shard);
void InitSession(IFileSystemShard& shard);
void SetSession(NFileStore::NProto::THeaders& headers);

}   // namespace NCloud::NFastShard
