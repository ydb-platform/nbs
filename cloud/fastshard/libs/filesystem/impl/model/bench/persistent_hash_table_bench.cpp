#include <cloud/fastshard/libs/filesystem/impl/model/page_store.h>
#include <cloud/fastshard/libs/filesystem/impl/model/persistent_hash_table.h>

#include <cloud/storage/core/libs/common/error.h>

#include <util/digest/city.h>
#include <util/generic/size_literals.h>
#include <util/generic/vector.h>
#include <util/random/fast.h>
#include <util/system/hp_timer.h>

#include <benchmark/benchmark.h>

#include <silk/util/logger.h>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 PageSize = 4_KB;
constexpr ui64 RecordSize = 256;
constexpr ui64 SlotCount = 1ULL << 20;
constexpr ui64 PageCount = SlotCount * RecordSize / PageSize;

// Insert + lookup + delete triples per load factor.
constexpr ui64 IterationCount = 1ULL << 14;

////////////////////////////////////////////////////////////////////////////////

struct TKey
{
    ui64 Lo = 0;
    ui64 Hi = 0;

    bool operator==(const TKey& rhs) const
    {
        return Lo == rhs.Lo && Hi == rhs.Hi;
    }
};

struct TRecord
{
    TKey Key;
    char Payload[RecordSize - sizeof(TKey)];
};

static_assert(sizeof(TRecord) == RecordSize);

constexpr TKey TombstoneKey{.Lo = Max<ui64>(), .Hi = Max<ui64>()};

TRecord MakeTombstone()
{
    TRecord tombstone{};
    tombstone.Key = TombstoneKey;
    return tombstone;
}

////////////////////////////////////////////////////////////////////////////////

//
// A table over a mem page store which keeps all the pages in the cache, plus
// the keys of the values in the table.
//

struct TBench
{
    IPageStorePtr PageStore = CreateMemPageStore({
        .PageSize = PageSize,
        .PinnedPageCount = PageCount,
        .MaxCachedPageCount = PageCount,
    });
    TPersistentHashTable<TKey, TRecord> Ht{
        0 /* firstPageNo */,
        PageCount,
        PageSize,
        RecordSize,
        MakeTombstone(),
        PageStore,
        [](const TRecord& r) { return r.Key; },
        [](const TKey& k)
        { return CityHash64(reinterpret_cast<const char*>(&k), sizeof(k)); }};
    TFastRng64 Rng{42};
    TVector<TKey> Keys;

    TRecord MakeRecord()
    {
        TRecord record;
        do {
            record.Key = {.Lo = Rng.GenRand(), .Hi = Rng.GenRand()};
        } while (record.Key == TKey{} || record.Key == TombstoneKey);

        memset(record.Payload, record.Key.Lo & 0xFF, sizeof(record.Payload));
        return record;
    }

    void Commit(TWriteContext& writeContext)
    {
        PageStore->CommitPages(writeContext.Lsn, CollectPages(writeContext));
    }

    void Insert()
    {
        const auto record = MakeRecord();

        TWriteContext writeContext;
        writeContext.Lsn = PageStore->AllocateLsn();
        const auto error =
            Ht.Put(writeContext.Lsn, record, writeContext.PageGroups);
        Y_ABORT_UNLESS(!HasError(error), "%s", FormatError(error).c_str());
        Commit(writeContext);

        Keys.push_back(record.Key);
    }

    void Lookup()
    {
        const auto& key = Keys[Rng.Uniform(Keys.size())];

        TRecord record;
        ui64 slotNo = 0;
        const auto error = Ht.GetForLookup(key, &record, &slotNo);
        Y_ABORT_UNLESS(!HasError(error), "%s", FormatError(error).c_str());
        Y_ABORT_UNLESS(record.Key == key);
    }

    void Delete()
    {
        const ui64 i = Rng.Uniform(Keys.size());
        const auto key = Keys[i];
        Keys[i] = Keys.back();
        Keys.pop_back();

        TRecord record;
        TWriteContext writeContext;
        writeContext.Lsn = PageStore->AllocateLsn();
        const auto error =
            Ht.Delete(writeContext.Lsn, key, &record, writeContext.PageGroups);
        Y_ABORT_UNLESS(!HasError(error), "%s", FormatError(error).c_str());
        Commit(writeContext);
    }
};

////////////////////////////////////////////////////////////////////////////////

//
// Fills the table up to the load factor, then runs insert + lookup + delete
// triples which keep the load factor. The keys are random, the lookups hit.
//

void BenchLoadFactor(benchmark::State& state)
{
    silk::Logger::setLevel(silk::LogLevel::WARN);

    const ui64 loadPercent = state.range(0);
    const ui64 valueCount = SlotCount * loadPercent / 100;

    TBench bench;
    bench.Keys.reserve(valueCount + 1);
    while (bench.Keys.size() < valueCount) {
        bench.Insert();
    }

    double insertTime = 0;
    double lookupTime = 0;
    double deleteTime = 0;

    //
    // The first call calibrates the clock rate: tens of milliseconds which
    // would land in the measurement.
    //

    Y_UNUSED(NHPTimer::GetClockRate());

    NHPTimer::STime timer;
    for (auto _: state) {
        NHPTimer::GetTime(&timer);
        bench.Insert();
        insertTime += NHPTimer::GetTimePassed(&timer);
        bench.Lookup();
        lookupTime += NHPTimer::GetTimePassed(&timer);
        bench.Delete();
        deleteTime += NHPTimer::GetTimePassed(&timer);
    }

    TPersistentHashTableStats stats;
    const auto error = bench.Ht.CollectStats(&stats);
    Y_ABORT_UNLESS(!HasError(error), "%s", FormatError(error).c_str());

    const double iterations = state.iterations();
    state.SetItemsProcessed(3 * state.iterations());
    state.counters["insert_iops"] = iterations / insertTime;
    state.counters["lookup_iops"] = iterations / lookupTime;
    state.counters["delete_iops"] = iterations / deleteTime;
    state.counters["values"] = stats.ValueCount;
    state.counters["tombstones"] = stats.TombstoneCount;
    state.counters["misplaced"] = stats.MisplacedValueCount;
}

BENCHMARK(BenchLoadFactor)
    ->ArgName("load%")
    ->Arg(50)
    ->Arg(75)
    ->Arg(90)
    ->Arg(95)
    ->Arg(99)
    ->Iterations(IterationCount)
    ->Unit(benchmark::kMicrosecond);

}   // namespace

}   // namespace NCloud::NFastShard
