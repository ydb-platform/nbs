#include "bad_xattr_cache.h"

#include <cloud/filestore/libs/vfs_fuse/directory_entry_version_cache.h>
#include <cloud/filestore/libs/vfs_fuse/node_attrs_cache.h>
#include <cloud/filestore/libs/vfs_fuse/node_ref_cache.h>
#include <cloud/filestore/libs/vfs_fuse/xattr_cache.h>

#include <cloud/storage/core/libs/common/timer.h>
#include <cloud/storage/core/libs/common/timer_test.h>

#include <library/cpp/testing/benchmark/bench.h>

#include <util/generic/singleton.h>
#include <util/generic/vector.h>
#include <util/random/fast.h>
#include <util/string/cast.h>
#include <util/system/event.h>
#include <util/thread/factory.h>

#include <atomic>

////////////////////////////////////////////////////////////////////////////////

using namespace NCloud::NFileStore;
using namespace NFuse;

namespace {

////////////////////////////////////////////////////////////////////////////////

void RunAdvanceEntryVersionBench(ui64 iters, ui32 threads, ui32 shards)
{
    TDirectoryEntryVersionCache cache(shards, CreateDirectoryHandleStatsStub());
    std::atomic<ui64> version = 0;
    const ui64 directoryCount = 4'096;

    TVector<TString> childNames;
    childNames.reserve(16);
    for (ui32 i = 0; i < 16; ++i) {
        childNames.push_back(ToString(i));
    }

    for (ui64 i = 0; i < directoryCount; ++i) {
        cache.RegisterHandle(i);
    }

    struct TContext
    {
        TManualEvent Ev;
        std::atomic<ui32> Todo;
    };

    auto context = std::make_shared<TContext>();
    context->Todo = threads;

    for (ui32 i = 0; i < threads; ++i) {
        SystemThreadFactory()->Run(
            [&cache, &version, &childNames, iters, threads, context] ()
            {
                TReallyFastRng32 rng(777);
                for (size_t i = 0; i < iters / threads; ++i) {
                    cache.AdvanceVersion(
                        rng.Uniform(directoryCount),
                        childNames[rng.Uniform(childNames.size())],
                        version.fetch_add(1, std::memory_order_release));
                }

                context->Todo.fetch_sub(1, std::memory_order_release);
                context->Ev.Signal();
            });
    }

    while (context->Todo.load(std::memory_order_acquire)) {
        context->Ev.WaitI();
        context->Ev.Reset();
    }
}

////////////////////////////////////////////////////////////////////////////////

//
// Each cache bench first fills the cache up to its size limit (this part is not
// measured) and then adds or gets entries. So those adds trigger evictions.
// This is important because otherwise we won't see the effects of the terrible
// cache implementations that are unfortunately present in library/cpp/cache and
// which do O(n) ops for either Insert() or Promote(), namely TLFUCache and
// TLWCache.
//

constexpr ui32 MaxEntryCount = 1 << 20;
// Same as in TFileSystem.
constexpr ui32 CacheShardCount = 16;
constexpr ui64 ParentNodeCount = 1'024;

const TString XAttrName = "user.name";
const TString XAttrValue = "value";

auto MakeNames()
{
    TVector<TString> names;
    names.reserve(2 * MaxEntryCount);
    for (ui32 i = 0; i < 2 * MaxEntryCount; ++i) {
        names.push_back("file-" + ToString(i));
    }
    return names;
}

template <typename TCache>
struct TCacheBenchState
{
    TCache Cache;
    // Just a cache of pre-generated names.
    const TVector<TString> Names;
    ui64 NextKey = 0;

    template <typename... TArgs>
    explicit TCacheBenchState(TArgs&&... args)
        : Cache(std::forward<TArgs>(args)...)
        , Names(MakeNames())
    {
    }

    [[nodiscard]] const TString& GetName(ui64 key) const
    {
        return Names[key % Names.size()];
    }

    // Key of a random entry of the cache.
    ui64 GetCachedKey(TReallyFastRng32& rng) const
    {
        return NextKey - 1 - rng.Uniform(MaxEntryCount);
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TNodeAttrsCacheBench: TCacheBenchState<TNodeAttrsCache>
{
    TNodeAttrsCacheBench()
        : TCacheBenchState(MaxEntryCount, CacheShardCount)
    {
        Add(MaxEntryCount);
    }

    void Add(ui64 count)
    {
        NProto::TNodeAttr attrs;
        attrs.SetMode(0644);
        for (ui64 i = 0; i < count; ++i) {
            const ui64 key = NextKey++;
            attrs.SetId(key);
            attrs.SetSize(key);
            Cache.Add(
                attrs,
                0 /* version */,
                UnknownSourceId,
                TInstant::Max() /* deadline */);
        }
    }

    void Get(ui64 count)
    {
        //
        // Really-really-really fast. For a really fast cache.
        //

        TReallyFastRng32 rng(777);
        const auto now = TInstant::Now();
        for (ui64 i = 0; i < count; ++i) {
            const auto attrs = Cache.Get(GetCachedKey(rng), now);
            Y_ABORT_UNLESS(attrs);
        }
    }
};

struct TNodeRefCacheBench: TCacheBenchState<TNodeRefCache>
{
    TNodeRefCacheBench()
        : TCacheBenchState(MaxEntryCount, CacheShardCount)
    {
        Add(MaxEntryCount);
    }

    void Add(ui64 count)
    {
        for (ui64 i = 0; i < count; ++i) {
            const ui64 key = NextKey++;
            Cache.Add(
                key % ParentNodeCount,
                GetName(key),
                key /* nodeId */,
                0 /* version */,
                UnknownSourceId,
                TInstant::Max() /* deadline */);
        }
    }

    void Get(ui64 count)
    {
        TReallyFastRng32 rng(777);
        const auto now = TInstant::Now();
        for (ui64 i = 0; i < count; ++i) {
            const ui64 key = GetCachedKey(rng);
            const ui64 nodeId =
                Cache.Get(key % ParentNodeCount, GetName(key), now);
            Y_ABORT_UNLESS(nodeId == key);
        }
    }
};

//
// Both xattr caches use a test timer advanced by 1us upon every Add: the
// deadlines grow strictly, so TBadXAttrCache, which evicts the entry with the
// earliest deadline, evicts the least recently added one, like TXAttrCache.
//

template <typename TCache>
struct TXAttrCacheBenchBase: TCacheBenchState<TCache>
{
    const std::shared_ptr<NCloud::TTestTimer> Timer;

    template <typename... TArgs>
    explicit TXAttrCacheBenchBase(
            std::shared_ptr<NCloud::TTestTimer> timer,
            TArgs&&... args)
        : TCacheBenchState<TCache>(timer, std::forward<TArgs>(args)...)
        , Timer(std::move(timer))
    {
        Add(MaxEntryCount);
    }

    void Add(ui64 count)
    {
        for (ui64 i = 0; i < count; ++i) {
            Timer->AdvanceTime(TDuration::MicroSeconds(1));
            const ui64 key = this->NextKey++;
            this->Cache.Add(
                key /* ino */,
                XAttrName,
                XAttrValue,
                1 /* version */,
                0 /* cacheVersion */,
                UnknownSourceId,
                TDuration::Zero() /* cacheTTL */);
        }
    }

    void Get(ui64 count)
    {
        TReallyFastRng32 rng(777);
        for (ui64 i = 0; i < count; ++i) {
            const auto xattr =
                this->Cache.Get(this->GetCachedKey(rng), XAttrName);
            Y_ABORT_UNLESS(xattr);
        }
    }
};

struct TXAttrCacheBench: TXAttrCacheBenchBase<TXAttrCache>
{
    TXAttrCacheBench()
        : TXAttrCacheBenchBase(
              std::make_shared<NCloud::TTestTimer>(),
              MaxEntryCount,
              CacheShardCount,
              TDuration::Days(1) /* timeout */)
    {}
};

struct TBadXAttrCacheBench: TXAttrCacheBenchBase<TBadXAttrCache>
{
    TBadXAttrCacheBench()
        : TXAttrCacheBenchBase(
              std::make_shared<NCloud::TTestTimer>(),
              MaxEntryCount,
              TDuration::Days(1) /* timeout */)
    {}
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_CPU_BENCHMARK(AdvanceEntryVersion1, iface)
{
    RunAdvanceEntryVersionBench(iface.Iterations(), 1, 1);
}

Y_CPU_BENCHMARK(AdvanceEntryVersion2, iface)
{
    RunAdvanceEntryVersionBench(iface.Iterations(), 2, 1);
}

Y_CPU_BENCHMARK(AdvanceEntryVersion4, iface)
{
    RunAdvanceEntryVersionBench(iface.Iterations(), 4, 1);
}

Y_CPU_BENCHMARK(AdvanceEntryVersion8, iface)
{
    RunAdvanceEntryVersionBench(iface.Iterations(), 8, 1);
}

Y_CPU_BENCHMARK(AdvanceEntryVersion16, iface)
{
    RunAdvanceEntryVersionBench(iface.Iterations(), 16, 1);
}

Y_CPU_BENCHMARK(AdvanceEntryVersion1_16, iface)
{
    RunAdvanceEntryVersionBench(iface.Iterations(), 1, 16);
}

Y_CPU_BENCHMARK(AdvanceEntryVersion2_16, iface)
{
    RunAdvanceEntryVersionBench(iface.Iterations(), 2, 16);
}

Y_CPU_BENCHMARK(AdvanceEntryVersion4_16, iface)
{
    RunAdvanceEntryVersionBench(iface.Iterations(), 4, 16);
}

Y_CPU_BENCHMARK(AdvanceEntryVersion8_16, iface)
{
    RunAdvanceEntryVersionBench(iface.Iterations(), 8, 16);
}

Y_CPU_BENCHMARK(AdvanceEntryVersion16_16, iface)
{
    RunAdvanceEntryVersionBench(iface.Iterations(), 16, 16);
}

Y_CPU_BENCHMARK(NodeAttrsCacheAdd, iface)
{
    Singleton<TNodeAttrsCacheBench>()->Add(iface.Iterations());
}

Y_CPU_BENCHMARK(NodeAttrsCacheGet, iface)
{
    Singleton<TNodeAttrsCacheBench>()->Get(iface.Iterations());
}

Y_CPU_BENCHMARK(NodeRefCacheAdd, iface)
{
    Singleton<TNodeRefCacheBench>()->Add(iface.Iterations());
}

Y_CPU_BENCHMARK(NodeRefCacheGet, iface)
{
    Singleton<TNodeRefCacheBench>()->Get(iface.Iterations());
}

Y_CPU_BENCHMARK(XAttrCacheAdd, iface)
{
    Singleton<TXAttrCacheBench>()->Add(iface.Iterations());
}

Y_CPU_BENCHMARK(XAttrCacheGet, iface)
{
    Singleton<TXAttrCacheBench>()->Get(iface.Iterations());
}

Y_CPU_BENCHMARK(BadXAttrCacheAdd, iface)
{
    Singleton<TBadXAttrCacheBench>()->Add(iface.Iterations());
}

Y_CPU_BENCHMARK(BadXAttrCacheGet, iface)
{
    Singleton<TBadXAttrCacheBench>()->Get(iface.Iterations());
}
