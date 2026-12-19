#pragma once

#include "public.h"

#include <cloud/filestore/public/api/protos/data.pb.h>
#include <cloud/filestore/public/api/protos/locks.pb.h>
#include <cloud/filestore/public/api/protos/node.pb.h>
#include <cloud/filestore/public/api/protos/session.pb.h>

#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/startable.h>

#include <library/cpp/threading/future/future.h>

#include <util/stream/fwd.h>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

#define FAST_SHARD_PUBLIC_METHODS(xxx, ...)                                    \
    xxx(GetNodeAttr, __VA_ARGS__)                                              \
    xxx(GetNodeAttrBatch, __VA_ARGS__)                                         \
    xxx(SetNodeAttr, __VA_ARGS__)                                              \
    xxx(AccessNode, __VA_ARGS__)                                               \
    xxx(CreateNode, __VA_ARGS__)                                               \
    xxx(UnlinkNode, __VA_ARGS__)                                               \
    xxx(CreateHandle, __VA_ARGS__)                                             \
    xxx(DestroyHandle, __VA_ARGS__)                                            \
    xxx(AllocateData, __VA_ARGS__)                                             \
    xxx(AcquireLock, __VA_ARGS__)                                              \
    xxx(ReleaseLock, __VA_ARGS__)                                              \
    xxx(TestLock, __VA_ARGS__)                                                 \
    xxx(WriteData, __VA_ARGS__)                                                \
    xxx(ReadData, __VA_ARGS__)                                                 \
    xxx(RemoveNodeXAttr, __VA_ARGS__)                                          \
    xxx(GetNodeXAttr, __VA_ARGS__)                                             \
    xxx(SetNodeXAttr, __VA_ARGS__)                                             \
    xxx(ListNodeXAttr, __VA_ARGS__)                                            \
    xxx(CreateSessionInternal, __VA_ARGS__)                                    \
    xxx(ResetSession, __VA_ARGS__)                                             \
    xxx(DestroySessionInternal, __VA_ARGS__)                                   \
// FAST_SHARD_PUBLIC_METHODS

struct TFileSystemShardStats
{
    ui64 UsedNodeCount = 0;
    ui64 TotalNodeCount = 0;
    ui64 UsedNameCount = 0;
    ui64 TotalNameCount = 0;
    ui64 UsedHandleCount = 0;
    ui64 TotalHandleCount = 0;
    ui64 UsedPageCount = 0;
    ui64 TotalPageCount = 0;
    ui64 LastNodeId = 0;
    ui64 LastHandleId = 0;
    ui64 LastSessionKey = 0;
    ui64 TotalSessionCount = 0;
    ui64 UsedSessionCount = 0;
    ui64 UsedLockCount = 0;
    ui64 TotalLockCount = 0;
};

struct IFileSystemShard
{
    /**
     * Destruction joins every operation the shard is still running, so
     * once the shard is destroyed no shard-owned activity remains. As a
     * consequence, the last reference to the shard must never be
     * released from inside a completion callback of one of the shard's
     * own futures - the callback runs inside the operation being joined
     * and the destructor would wait for itself.
     */
    virtual ~IFileSystemShard() = default;

#define FAST_SHARD_DECLARE_METHOD(name, ns, ...)                               \
    virtual NThreading::TFuture<ns::T##name##Response> name(                   \
        ns::T##name##Request request) = 0;                                     \
    // FAST_SHARD_DECLARE_METHOD

    FAST_SHARD_PUBLIC_METHODS(FAST_SHARD_DECLARE_METHOD, NFileStore::NProto)

#undef FAST_SHARD_DECLARE_METHOD

    /**
     * Brings the shard's storage up and recovers if needed.
     */
    [[nodiscard]] virtual NThreading::TFuture<NCloud::NProto::TError>
    Init() = 0;

    /**
     * Wipes all shard data - both the metadata structures and the file
     * data. No other shard operation runs while the format is in
     * progress.
     *
     * @return - Error code future.
     */
    [[nodiscard]] virtual NThreading::TFuture<NCloud::NProto::TError>
    Format() = 0;

    /**
     * Releases the shard's storage and stops all internal activities.
     *
     * @return - Error code future.
     */
    virtual NThreading::TFuture<NCloud::NProto::TError> TearDown() = 0;

    /**
     * Collects the stats by scanning the shard's persistent data structures.
     * The scan is O(n) in the size of the structures, and the shard operations
     * wait for it - this is a diagnostic tool, not for regular reporting.
     *
     * @param stats - (out) The stats. Must stay alive until the future is
     *  set.
     * @return - Error code future.
     */
    [[nodiscard]] virtual NThreading::TFuture<NCloud::NProto::TError>
    CollectStats(TFileSystemShardStats* stats) const = 0;

    /**
     * Collects the same stats as CollectStats in O(1), from the counters
     * maintained by the shard operations. Cheap enough for regular reporting.
     *
     * @param stats - (out) The stats. Must stay alive until the future is
     *  set.
     * @return - Error code future.
     */
    [[nodiscard]] virtual NThreading::TFuture<NCloud::NProto::TError>
    CollectBasicStats(TFileSystemShardStats* stats) const = 0;

    /**
     * Writes an html page describing the layout of the shard's
     * persistent data structures.
     *
     * @param out - Stream the page is written to.
     */
    virtual void DumpLayoutHtml(IOutputStream& out) const = 0;

    /**
     * Writes a json document with the same layout data items as
     * DumpLayoutHtml.
     *
     * @param out - Stream the document is written to.
     */
    virtual void DumpLayoutJson(IOutputStream& out) const = 0;

    /**
     *
     * Validates proposed config update for fastshard.
     *
     * @param oldConfig - existing fastshard config.
     * @param newConfig - proposed updated fastshard config.
     */
    [[nodiscard]] virtual NProto::TError ValidateConfigUpdate(
        const NCloud::NProto::NFastShard::TFastShardConfig& oldConfig,
        const NCloud::NProto::NFastShard::TFastShardConfig& newConfig)
        const = 0;
};

////////////////////////////////////////////////////////////////////////////////

struct IFileSystemShardFactory: IStartable
{
    virtual ~IFileSystemShardFactory() = default;

    virtual TResultOrError<IFileSystemShardPtr> CreateShard(
        const TString& fileSystemId,
        const TString& clientId,
        const NCloud::NProto::NFastShard::TFastShardConfig& config,
        ui32 shardNo,
        ui64 generation) = 0;
};

////////////////////////////////////////////////////////////////////////////////

IFileSystemShardPtr CreateFileSystemShardStub();

/**
 * Converts the shard stats into their proto representation.
 *
 * @param stats - The stats.
 * @param proto - (out) The proto filled in with all the stats.
 */
void FillFastShardStats(
    const TFileSystemShardStats& stats,
    NCloud::NProto::NFastShard::TFastShardStats* proto);

}   // namespace NCloud::NFastShard
