#include "buffer.h"

#include <cloud/storage/core/libs/common/page_size.h>

#include <util/generic/intrlist.h>
#include <util/system/align.h>

namespace NCloud::NStorage::NRdma {

////////////////////////////////////////////////////////////////////////////////

class TBufferPool::TChunk
    : public TIntrusiveListItem<TChunk>
{
private:
    std::shared_ptr<void> Storage;
    NVerbs::TMemoryRegionPtr MemoryRegion;

    ui32 Length;
    ui32 LKey;
    ui32 RKey;

    bool Custom = false;

    size_t AllocatedBytes = 0;
    size_t FreedBytes = 0;

public:
    TChunk(std::shared_ptr<void> storage, ui32 length,
           NVerbs::TMemoryRegionPtr mr, bool custom)
        : Storage(std::move(storage))
        , MemoryRegion(std::move(mr))
        , Length(length)
        , LKey(MemoryRegion ? MemoryRegion->lkey : 0)
        , RKey(MemoryRegion ? MemoryRegion->rkey : 0)
        , Custom(custom)
    {}

    std::shared_ptr<void> ShareStorage() const
    {
        return Storage;
    }

    bool IsCustom() const
    {
        return Custom;
    }

    bool IsFree() const
    {
        return AllocatedBytes == FreedBytes;
    }

    bool CanAllocate(size_t allocSize) const
    {
        return allocSize <= Length - AllocatedBytes;
    }

    TBuffer AcquireBuffer(size_t allocSize)
    {
        TBuffer buffer;
        buffer.Chunk = this;

        buffer.LKey = LKey;
        buffer.RKey = RKey;
        buffer.Address =
            reinterpret_cast<uintptr_t>(Storage.get()) + AllocatedBytes;
        buffer.Length = allocSize;

        AllocatedBytes += allocSize;
        Y_ABORT_UNLESS(AllocatedBytes <= Length);

        return buffer;
    }

    void ReleaseBuffer(TBuffer& buffer)
    {
        FreedBytes += buffer.Length;
        Zero(buffer);
    }

    void Reset()
    {
        AllocatedBytes = 0;
        FreedBytes = 0;
    }

    ibv_mr* GetMemoryRegion() const
    {
        return MemoryRegion.get();
    }
};

////////////////////////////////////////////////////////////////////////////////

TPooledBuffer::operator TStringBuf() const
{
    return {reinterpret_cast<char*>(Address), Length};
}

std::shared_ptr<void> TPooledBuffer::ShareStorage() const
{
    return Chunk->ShareStorage();
}

ibv_mr* TPooledBuffer::GetMemoryRegion() const
{
    return Chunk->GetMemoryRegion();
}

////////////////////////////////////////////////////////////////////////////////

class TBufferPool::TImpl
{
    using TChunkList = TIntrusiveListWithAutoDelete<TChunk, TDelete>;

private:
    const TBufferPoolConfig Config;
    NVerbs::IVerbsPtr Verbs;

    ibv_pd* const ProtectionDomain;
    const int Flags;

    TChunkList ActiveChunks;
    TChunkList CustomChunks;
    TChunkList FreeChunks;

    TBufferPoolStats Stats;

public:
    TImpl(
            TBufferPoolConfig config,
            NVerbs::IVerbsPtr verbs,
            ibv_pd* pd,
            int flags)
        : Config(config)
        , Verbs(std::move(verbs))
        , ProtectionDomain(pd)
        , Flags(flags)
    {
        Y_DEBUG_ABORT_UNLESS(Config.ChunkSize >= Config.MaxChunkAlloc);
    }

    TBuffer AcquireBuffer(size_t bytesCount, bool ignoreCache)
    {
        size_t allocSize = AlignUp(bytesCount, GetPlatformPageSize());

        TChunk* chunk;
        if (!ignoreCache && allocSize <= Config.MaxChunkAlloc) {
            chunk = AcquireChunk(allocSize);
        } else {
            // allocate custom chunk
            chunk = AllocateChunk(allocSize, true);

            CustomChunks.PushFront(chunk);
            ++Stats.CustomChunksCount;
        }

        return chunk->AcquireBuffer(allocSize);
    }

    void ReleaseBuffer(TBuffer& buffer)
    {
        if (!buffer.Chunk) {
            return;
        }

        auto* chunk = buffer.Chunk;
        chunk->ReleaseBuffer(buffer);

        if (!chunk->IsCustom()) {
            if (chunk->IsFree() && chunk != ActiveChunks.Front()) {
                ReleaseChunk(chunk);
            }
        } else {
            // free custom chunk
            CustomChunks.Remove(chunk);
            --Stats.CustomChunksCount;

            FreeChunk(chunk);
        }
    }

    const TBufferPoolStats& GetStats() const
    {
        return Stats;
    }

private:
    TChunk* AcquireChunk(size_t allocSize)
    {
        TChunk* chunk;

        if (ActiveChunks) {
            // check current chunk
            chunk = ActiveChunks.Front();
            if (chunk->CanAllocate(allocSize)) {
                return chunk;
            }

            if (chunk->IsFree()) {
                ReleaseChunk(chunk);
            }
        }

        if (FreeChunks) {
            // reuse cached chunk
            chunk = FreeChunks.Front();

            FreeChunks.PopFront();
            --Stats.FreeChunksCount;
        } else {
            // allocate new chunk
            chunk = AllocateChunk(Config.ChunkSize, false);
        }

        ActiveChunks.PushFront(chunk);
        ++Stats.ActiveChunksCount;

        return chunk;
    }

    void ReleaseChunk(TChunk* chunk)
    {
        ActiveChunks.Remove(chunk);
        --Stats.ActiveChunksCount;

        if (Stats.FreeChunksCount < Config.MaxFreeChunks) {
            // keep chunk cached
            chunk->Reset();

            FreeChunks.PushFront(chunk);
            ++Stats.FreeChunksCount;
        } else {
            FreeChunk(chunk);
        }
    }

    TChunk* AllocateChunk(size_t chunkSize, bool custom)
    {
        std::shared_ptr<void> storage(malloc(chunkSize), free);
        Y_ABORT_UNLESS(storage);

        NVerbs::TMemoryRegionPtr mr = NVerbs::NullPtr;
        if (ProtectionDomain) {
            mr = Verbs->RegisterMemoryRegion(ProtectionDomain, storage.get(),
                                             chunkSize, Flags);
        }
        return new TChunk(std::move(storage), chunkSize, std::move(mr), custom);
    }

    void FreeChunk(TChunk* chunk)
    {
        delete chunk;
    }
};

////////////////////////////////////////////////////////////////////////////////

TBufferPool::TBufferPool(TBufferPoolConfig config)
    : Config(config)
{}

TBufferPool::~TBufferPool()
{}

void TBufferPool::Init(NVerbs::IVerbsPtr verbs, ibv_pd* pd, int flags)
{
    Impl.reset(new TImpl(Config, std::move(verbs), pd, flags));
}

TBufferPool::TBuffer TBufferPool::AcquireBuffer(size_t bytesCount, bool ignoreCache)
{
    return Impl->AcquireBuffer(bytesCount, ignoreCache);
}

void TBufferPool::ReleaseBuffer(TBuffer& buffer)
{
    return Impl->ReleaseBuffer(buffer);
}

const TBufferPoolStats& TBufferPool::GetStats() const
{
    return Impl->GetStats();
}

bool TBufferPool::Initialized() const
{
    return Impl != nullptr;
}

}   // namespace NCloud::NStorage::NRdma
