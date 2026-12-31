#pragma once

#include "public.h"

#include "verbs.h"

#include <cloud/storage/core/libs/rdma/iface/buffer.h>
#include <cloud/storage/core/libs/rdma/iface/protocol.h>

namespace NCloud::NStorage::NRdma {

////////////////////////////////////////////////////////////////////////////////

struct TBufferPoolStats
{
    size_t ActiveChunksCount = 0;
    size_t CustomChunksCount = 0;
    size_t FreeChunksCount = 0;
};

////////////////////////////////////////////////////////////////////////////////

class TBufferPool
{
    class TImpl;
    class TChunk;

private:
    TBufferPoolConfig Config;
    std::unique_ptr<TImpl> Impl;

public:
    explicit TBufferPool(TBufferPoolConfig config);
    ~TBufferPool();

    void Init(NVerbs::IVerbsPtr verbs, ibv_pd* pd, int flags);

    struct TBuffer : TBufferDesc
    {
        TChunk* Chunk;
        ui32 LKey;

        ibv_mr* GetMemoryRegion() const;

        // Keep the storage alive across pool teardown without retaining the MR.
        // The buffer must still be returned to its pool before normal reuse.
        std::shared_ptr<void> ShareStorage() const;

        explicit operator TStringBuf() const;
    };

    TBuffer AcquireBuffer(size_t bytesCount, bool ignoreCache = false);
    void ReleaseBuffer(TBuffer& buffer);

    const TBufferPoolStats& GetStats() const;
    bool Initialized() const;
};

using TPooledBuffer = TBufferPool::TBuffer;

}   // namespace NCloud::NStorage::NRdma
