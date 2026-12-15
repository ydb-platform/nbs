#include <cloud/filestore/libs/storage/tablet/model/block.h>
#include <cloud/filestore/libs/storage/tablet/model/split_range.h>
#include <cloud/filestore/libs/storage/testlib/tablet_client.h>
#include <cloud/filestore/libs/storage/testlib/test_env.h>

#include <contrib/ydb/core/base/memory_controller_iface.h>
#include <contrib/ydb/core/base/tablet.h>

#include <library/cpp/getopt/last_getopt.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/generic/map.h>
#include <util/generic/size_literals.h>
#include <util/generic/vector.h>
#include <util/random/fast.h>
#include <util/stream/output.h>
#include <util/string/builder.h>
#include <util/string/cast.h>
#include <util/string/printf.h>
#include <util/string/split.h>

#include <memory>

#include <unistd.h>

using namespace NCloud;
using namespace NCloud::NFileStore;
using namespace NCloud::NFileStore::NStorage;

// Tablet CPU of reads, writes and background compaction for the same workload
// on different range layouts (block group sizes), with compaction running
// concurrently with the reads.
//
// Why: the read cost of a range grows with the blobs and the deletion markers
// it holds (FindBlocks visits every blob, LoadMixedBlocks reads one row per
// blob and per deletion marker). How many blobs a
// range holds is not an input: it results from the write rate, the compaction
// thresholds (scaled by the hasher's GetCompactionThresholdScale in
// ScaleCompactionThreshold: x4 for g256, x2 for g256x2) and how fast
// compaction runs. So the real tablet runs a write + read workload with the
// background operations on and the preprod thresholds, and the blobs per range
// settle wherever compaction leaves them.
//
// How the CPU is measured: the bench's own timer is useless here (one request
// costs ~500K cycles in the test actor runtime). The tablet executor times
// every transaction and accumulates the time per tx type (ExecuteCPUTime,
// BookkeepingCPUTime, CommitedCPUTime, in microseconds, rounded down per tx).
// The bench reads these counters with TEvTablet::TEvGetCounters around each
// batch of reads. ReadData txs are only issued by the bench reads
// (DescribeData), so the ReadData delta around a batch is exactly the cost of
// that batch, while Compaction, AddBlob, Cleanup, ... show the background work.
//
// Concurrency: the test runtime is single threaded and interleaves the
// background operations with the client requests at event granularity. This
// gives the right state for the reads, but no contention: latency and tablet
// saturation are out of scope.
//
// Compaction lag: in-process BlobStorage makes compaction almost free, so it
// always keeps up. --max-compactions-per-round limits it: once that many
// compactions have completed in a round, the next completion
// (TEvCompactionCompleted) is held until the next round. Compaction and
// cleanup run one at a time, so this caps their throughput.
//
// Local DB state: the rows deleted by compaction, cleanup and garbage
// collection and the updated node rows stay in the local DB memtable until it
// is compacted. In the test that happens rarely, so the read cost drifts up
// with the run length (LoadMixedBlocks has to skip more and more erased rows).
// --localdb-compact-every N sends NMemory::TEvMemTableCompact for every table
// to the tablet executor every N rounds, the same event the memory controller
// sends in production, so the memtables are flushed regularly.
//
// Range cache check: MixedIndexLoadedRanges / MixedIndexOffloadedRanges are
// sampled every round. With --range-cache-capacity 0, a range should only be
// loaded while an operation uses it, so loaded ranges much above 0 mean that
// ranges are pinned (leaked references).
//
// One round:
//   writes:  --writes-per-round random 4 KiB writes (fresh blocks), then Flush
//   stats:   GetStorageStats, blobs and deletion markers of every range
//   reads:   --reads-4k random 4 KiB DescribeData
//            --reads-1m random aligned 1 MiB DescribeData
//
// The same random writes and reads are used for every layout.
//
// Layouts: --layouts takes <block group size>[x<compaction threshold scale>],
// e.g. 64,256,256x2. Without a scale the default one of the group is used
// (group / 64). The RangeIdHasherType is looked up among the types
// CreateRangeIdHasher supports: 64 = 1, 128 = 2, 256 = 3, 256x2 = 4.

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 BlockSize = 4_KB;
constexpr ui32 FillWriteSize = 1_MB;
constexpr ui32 SmallReadSize = 4_KB;
constexpr ui32 LargeReadSize = 1_MB;
constexpr ui32 MaxRangeStats = 10'000'000;

struct TLayout
{
    TString Name;
    ui32 HasherType = 0;
    ui32 BlockGroupSize = 0;
    ui32 CompactionThresholdScale = 0;
};

// RangeIdHasherType 0 (legacy) is skipped: the same group as type 1
constexpr ui32 FirstHasherType = 1;
constexpr ui32 MaxHasherType = 64;

TString ListLayouts()
{
    TStringBuilder result;
    for (ui32 type = FirstHasherType; type < MaxHasherType; ++type) {
        const auto hasher = CreateRangeIdHasher(type);
        if (!hasher) {
            continue;
        }
        result << (result.empty() ? "" : ", ") << hasher->GetBlockGroupSize()
               << "x" << hasher->GetCompactionThresholdScale() << " (type "
               << type << ")";
    }
    return result;
}

// "256" or "256x2"
TLayout ParseLayout(TStringBuf token)
{
    TStringBuf groupStr;
    TStringBuf scaleStr;
    const bool hasScale = token.TrySplit('x', groupStr, scaleStr);
    if (!hasScale) {
        groupStr = token;
    }

    const ui32 group = FromString<ui32>(groupStr);
    const ui32 scale =
        hasScale ? FromString<ui32>(scaleStr) : group / BlockGroupSize;

    for (ui32 type = FirstHasherType; type < MaxHasherType; ++type) {
        const auto hasher = CreateRangeIdHasher(type);
        if (hasher && hasher->GetBlockGroupSize() == group &&
            hasher->GetCompactionThresholdScale() == scale)
        {
            const bool defaultScale = scale == group / BlockGroupSize;
            return {
                .Name = defaultScale ? Sprintf("g%u", group)
                                     : Sprintf("g%ux%u", group, scale),
                .HasherType = type,
                .BlockGroupSize = group,
                .CompactionThresholdScale = scale};
        }
    }

    Y_ABORT(
        "unsupported layout %s (group %u, compaction threshold scale %u), "
        "supported: %s",
        TString(token).c_str(),
        group,
        scale,
        ListLayouts().c_str());
}

////////////////////////////////////////////////////////////////////////////////

struct TOptions
{
    TString Layouts = "64,256";
    ui32 NodeGroups = 4;
    ui32 FileMiB = 4;
    ui32 WarmupRounds = 50;
    ui32 Rounds = 200;
    ui32 WritesPerRound = 64;
    ui32 SmallReadsPerRound = 256;
    ui32 LargeReadsPerRound = 32;
    ui32 MaxCompactionsPerRound = 0;
    ui64 RangeCacheCapacity = 0;
    ui32 CompactionThreshold = 10;
    ui32 CompactionThresholdAverage = 4;
    ui32 ReportEvery = 0;
    ui32 Seed = 1;
    ui32 LocalDbCompactEvery = 0;

    TVector<TLayout> ParsedLayouts;

    void Parse(int argc, char** argv)
    {
        NLastGetopt::TOpts opts;
        opts.AddHelpOption('h');

        opts.AddLongOption("layouts",
                "comma separated layouts to compare, <block group size>"
                "[x<compaction threshold scale>], e.g. 64,256,256x2")
            .RequiredArgument("LIST")
            .DefaultValue(Layouts)
            .StoreResult(&Layouts);

        opts.AddLongOption("node-groups",
                "node groups of 16 files each (ranges = groups x file size / "
                "group size)")
            .RequiredArgument("NUM")
            .DefaultValue(NodeGroups)
            .StoreResult(&NodeGroups);

        opts.AddLongOption("file-mib", "file size in MiB")
            .RequiredArgument("NUM")
            .DefaultValue(FileMiB)
            .StoreResult(&FileMiB);

        opts.AddLongOption("warmup-rounds", "rounds before measuring")
            .RequiredArgument("NUM")
            .DefaultValue(WarmupRounds)
            .StoreResult(&WarmupRounds);

        opts.AddLongOption("rounds", "measured rounds")
            .RequiredArgument("NUM")
            .DefaultValue(Rounds)
            .StoreResult(&Rounds);

        opts.AddLongOption("writes-per-round", "random 4 KiB writes per round")
            .RequiredArgument("NUM")
            .DefaultValue(WritesPerRound)
            .StoreResult(&WritesPerRound);

        opts.AddLongOption("reads-4k", "random 4 KiB reads per round")
            .RequiredArgument("NUM")
            .DefaultValue(SmallReadsPerRound)
            .StoreResult(&SmallReadsPerRound);

        opts.AddLongOption("reads-1m", "random aligned 1 MiB reads per round")
            .RequiredArgument("NUM")
            .DefaultValue(LargeReadsPerRound)
            .StoreResult(&LargeReadsPerRound);

        opts.AddLongOption("max-compactions-per-round",
                "compaction throughput limit, 0 = unlimited")
            .RequiredArgument("NUM")
            .DefaultValue(MaxCompactionsPerRound)
            .StoreResult(&MaxCompactionsPerRound);

        opts.AddLongOption("range-cache-capacity",
                "MixedBlocksOffloadedRangesCapacity, 0 = every read loads its "
                "ranges from the local db (production default)")
            .RequiredArgument("NUM")
            .DefaultValue(RangeCacheCapacity)
            .StoreResult(&RangeCacheCapacity);

        opts.AddLongOption("compaction-threshold",
                "CompactionThreshold before the layout scaling")
            .RequiredArgument("NUM")
            .DefaultValue(CompactionThreshold)
            .StoreResult(&CompactionThreshold);

        opts.AddLongOption("compaction-threshold-average",
                "CompactionThresholdAverage before the layout scaling")
            .RequiredArgument("NUM")
            .DefaultValue(CompactionThresholdAverage)
            .StoreResult(&CompactionThresholdAverage);

        opts.AddLongOption("report-every",
                "print a line every N rounds, 0 = summary only")
            .RequiredArgument("NUM")
            .DefaultValue(ReportEvery)
            .StoreResult(&ReportEvery);

        opts.AddLongOption("localdb-compact-every",
                "flush the local db memtables every N rounds, 0 = never")
            .RequiredArgument("NUM")
            .DefaultValue(LocalDbCompactEvery)
            .StoreResult(&LocalDbCompactEvery);

        opts.AddLongOption("seed", "seed of the random writes and reads")
            .RequiredArgument("NUM")
            .DefaultValue(Seed)
            .StoreResult(&Seed);

        NLastGetopt::TOptsParseResult res(&opts, argc, argv);

        for (const auto& item: StringSplitter(Layouts).Split(',').SkipEmpty()) {
            ParsedLayouts.push_back(ParseLayout(item.Token()));
        }

        Y_ABORT_UNLESS(!ParsedLayouts.empty(), "no layouts");
        Y_ABORT_UNLESS(NodeGroups, "--node-groups must be positive");
        Y_ABORT_UNLESS(FileMiB, "--file-mib must be positive");
        Y_ABORT_UNLESS(Rounds, "--rounds must be positive");
    }

    ui32 GetFileBlocks() const
    {
        return FileMiB * (1_MB / BlockSize);
    }
};

////////////////////////////////////////////////////////////////////////////////

// Cumulative executor counters of one tx type, see ETxTypeCumulativeCounters
struct TTxStats
{
    ui64 ExecuteUs = 0;
    ui64 BookkeepingUs = 0;
    ui64 CompleteUs = 0;
    ui64 RoCompleted = 0;
    ui64 RwCompleted = 0;
    ui64 Postponed = 0;
    ui64 TouchedBlocks = 0;
    ui64 LoadedBlocks = 0;

    ui64 CpuUs() const
    {
        return ExecuteUs + BookkeepingUs + CompleteUs;
    }

    ui64 Count() const
    {
        return RoCompleted + RwCompleted;
    }

    void Set(TStringBuf counter, ui64 value)
    {
        if (counter == "ExecuteCPUTime") {
            ExecuteUs = value;
        } else if (counter == "BookkeepingCPUTime") {
            BookkeepingUs = value;
        } else if (counter == "CommitedCPUTime") {
            CompleteUs = value;
        } else if (counter == "RoCompleted") {
            RoCompleted = value;
        } else if (counter == "RwCompleted") {
            RwCompleted = value;
        } else if (counter == "Postponed") {
            Postponed = value;
        } else if (counter == "TouchedBlocks") {
            TouchedBlocks = value;
        } else if (counter == "LoadedBlocks") {
            LoadedBlocks = value;
        }
    }

    TTxStats& operator+=(const TTxStats& o)
    {
        ExecuteUs += o.ExecuteUs;
        BookkeepingUs += o.BookkeepingUs;
        CompleteUs += o.CompleteUs;
        RoCompleted += o.RoCompleted;
        RwCompleted += o.RwCompleted;
        Postponed += o.Postponed;
        TouchedBlocks += o.TouchedBlocks;
        LoadedBlocks += o.LoadedBlocks;
        return *this;
    }

    TTxStats operator-(const TTxStats& o) const
    {
        TTxStats r;
        r.ExecuteUs = ExecuteUs - o.ExecuteUs;
        r.BookkeepingUs = BookkeepingUs - o.BookkeepingUs;
        r.CompleteUs = CompleteUs - o.CompleteUs;
        r.RoCompleted = RoCompleted - o.RoCompleted;
        r.RwCompleted = RwCompleted - o.RwCompleted;
        r.Postponed = Postponed - o.Postponed;
        r.TouchedBlocks = TouchedBlocks - o.TouchedBlocks;
        r.LoadedBlocks = LoadedBlocks - o.LoadedBlocks;
        return r;
    }
};

// By tx name, e.g. "ReadData", "Compaction"
using TTxStatsMap = TMap<TString, TTxStats>;

TTxStatsMap Diff(const TTxStatsMap& end, const TTxStatsMap& start)
{
    TTxStatsMap result;
    for (const auto& [name, stats]: end) {
        const auto it = start.find(name);
        result[name] = it == start.end() ? stats : stats - it->second;
    }
    return result;
}

const TTxStats& FindTx(const TTxStatsMap& map, const TString& name)
{
    static const TTxStats empty;
    const auto it = map.find(name);
    return it == map.end() ? empty : it->second;
}

////////////////////////////////////////////////////////////////////////////////

struct TReadStats
{
    ui64 Requests = 0;
    ui64 Failed = 0;
    // Sum over the requests of the blobs and the deletion markers of the
    // ranges they touched (both are loaded and scanned by every read)
    ui64 BlobsScanned = 0;
    ui64 MarkersScanned = 0;
    TTxStats Tx;

    TReadStats& operator+=(const TReadStats& o)
    {
        Requests += o.Requests;
        Failed += o.Failed;
        BlobsScanned += o.BlobsScanned;
        MarkersScanned += o.MarkersScanned;
        Tx += o.Tx;
        return *this;
    }

    double PerRead(ui64 value) const
    {
        return Requests ? static_cast<double>(value) / Requests : 0;
    }
};

struct TLayoutResult
{
    TLayout Layout;
    ui32 Rounds = 0;

    // After the fill, before the rounds
    ui64 InitialRanges = 0;
    ui64 InitialBlobs = 0;

    // Sampled once per measured round
    ui64 StatSamples = 0;
    double SumAvgBlobsPerRange = 0;
    ui32 MaxBlobsPerRange = 0;
    double SumAvgMarkersPerRange = 0;
    ui32 MaxMarkersPerRange = 0;
    double SumDeletionMarkers = 0;
    double SumGarbageBlocks = 0;

    TReadStats Small;
    TReadStats Large;

    // All tx types over the measured rounds without ReadData
    TTxStatsMap Other;

    ui64 Writes = 0;
    ui64 RejectedWrites = 0;
    ui64 Compactions = 0;
    ui64 CompactedBytes = 0;
    ui64 RoundsWithHeldCompaction = 0;
    ui64 ReadDataMismatch = 0;

    // Mixed index ranges in memory, sampled once per measured round
    double SumLoadedRanges = 0;
    i64 MaxLoadedRanges = 0;
    double SumOffloadedRanges = 0;
    ui64 LocalDbCompactions = 0;

    double PerRound(double value) const
    {
        return Rounds ? value / Rounds : 0;
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TFile
{
    ui64 NodeId = 0;
    ui64 Handle = 0;
};

// From the compaction map
struct TRangeInfo
{
    ui32 Blobs = 0;
    // Deletion marker blocks: one per 4 KiB overwrite until cleanup
    ui32 Markers = 0;
};

using TRangeMap = THashMap<ui32, TRangeInfo>;

class TLayoutRun
{
    using TRuntime = NActors::TTestActorRuntime;

private:
    const TOptions& Options;
    const TLayout Layout;
    const ui32 BlockGroupSize;
    const IBlockLocation2RangeIndexPtr Hasher;

    std::unique_ptr<TTestEnv> Env;
    ui32 NodeIdx = 0;
    std::unique_ptr<TIndexTabletClient> Tablet;

    TVector<TFile> Files;

    // Compaction throughput limit, see TOptions::MaxCompactionsPerRound
    // Sender of TEvGetCountersResponse, see CompactLocalDb
    NActors::TActorId ExecutorId;

    // Last sample of the mixed index metrics
    i64 LoadedRanges = 0;
    i64 OffloadedRanges = 0;

    TRuntime::TEventObserver PrevObserver;
    bool LimitCompactions = false;
    bool Measuring = false;
    ui32 CompactionsThisRound = 0;
    TVector<TAutoPtr<NActors::IEventHandle>> HeldCompactions;

    TLayoutResult Result;

public:
    TLayoutRun(const TOptions& options, TLayout layout)
        : Options(options)
        , Layout(std::move(layout))
        , BlockGroupSize(Layout.BlockGroupSize)
        , Hasher(CreateRangeIdHasher(Layout.HasherType))
    {
        Y_ABORT_UNLESS(Hasher);
        Y_ABORT_UNLESS(Hasher->GetBlockGroupSize() == BlockGroupSize);
        Y_ABORT_UNLESS(
            Hasher->GetCompactionThresholdScale() ==
            Layout.CompactionThresholdScale);
        Result.Layout = Layout;
    }

    TLayoutResult Run()
    {
        Setup();
        CreateFiles();
        Fill();
        Settle();

        {
            const auto stats = GetStorageStats(*Tablet);
            Result.InitialRanges = stats.GetUsedCompactionRanges();
            Result.InitialBlobs = stats.GetMixedBlobsCount();
            Cerr << Sprintf(
                        "%s (RangeIdHasherType %u, compaction thresholds "
                        "x%u): %lu files, %lu ranges, %lu blobs after the "
                        "fill",
                        Layout.Name.c_str(),
                        Layout.HasherType,
                        Layout.CompactionThresholdScale,
                        Files.size(),
                        Result.InitialRanges,
                        Result.InitialBlobs)
                 << Endl;
        }

        // The same random writes and reads for every layout
        TReallyFastRng32 writeRng(Options.Seed);
        TReallyFastRng32 readRng(Options.Seed + 1);

        LimitCompactions = Options.MaxCompactionsPerRound > 0;

        const ui32 totalRounds = Options.WarmupRounds + Options.Rounds;
        TTxStatsMap start;
        for (ui32 round = 0; round < totalRounds; ++round) {
            if (round == Options.WarmupRounds) {
                Measuring = true;
                start = GetTxStats();
            }
            RunRound(round, writeRng, readRng);
        }

        const auto end = GetTxStats();
        Result.Rounds = Options.Rounds;
        Result.Other = Diff(end, start);
        Result.Other.erase("ReadData");

        Measuring = false;
        LimitCompactions = false;
        ReleaseHeldCompactions();
        Settle();

        return Result;
    }

private:
    TRuntime& Runtime()
    {
        return Env->GetRuntime();
    }

    void Setup()
    {
        NCloud::NFileStore::NProto::TStorageConfig storageConfig;

        // Preprod configuration (fr-g64-config.json)
        storageConfig.SetCompactionThreshold(Options.CompactionThreshold);
        storageConfig.SetCompactionThresholdAverage(
            Options.CompactionThresholdAverage);
        storageConfig.SetNewCompactionEnabled(true);
        storageConfig.SetNewCleanupEnabled(true);
        storageConfig.SetCompactRangeAverageBlobSizeThreshold(1_MB);
        storageConfig.SetCompactRangeGarbagePercentageThreshold(10);
        storageConfig.SetCleanupThreshold(512);
        storageConfig.SetCalculateCleanupScoreBasedOnUsedBlocksCount(true);
        storageConfig.SetUseMixedBlocksInsteadOfAliveBlocksInCompaction(true);

        storageConfig.SetMixedBlocksOffloadedRangesCapacity(
            Options.RangeCacheCapacity);

        // Every read must go through the executor (ReadData tx counters):
        // the in-memory index cache would serve some of them without a tx.
        storageConfig.SetInMemoryIndexCacheEnabled(false);

        Env = std::make_unique<TTestEnv>(
            TTestEnvConfig{
                .LogPriority_NFS = NActors::NLog::PRI_ALERT,
                .LogPriority_KiKiMR = NActors::NLog::PRI_ALERT,
                .LogPriority_Others = NActors::NLog::PRI_ALERT},
            std::move(storageConfig));

        Runtime().SetDispatchedEventsLimit(Max<ui64>());

        NodeIdx = Env->AddDynamicNode();
        const ui64 tabletId = Env->BootIndexTablet(NodeIdx);

        Tablet = std::make_unique<TIndexTabletClient>(
            Runtime(),
            NodeIdx,
            tabletId,
            TFileSystemConfig{.BlockSize = BlockSize});

        // Must happen before the first session and node
        NCloud::NFileStore::NProtoPrivate::TUnsafeChangeTabletStateRequest
            request;
        request.SetRangeIdHasherType(Layout.HasherType);
        Tablet->UnsafeChangeTabletState(request);
        Y_ABORT_UNLESS(
            GetFileSystemConfig(*Tablet).GetRangeIdHasherType() ==
            Layout.HasherType);

        Tablet->InitSession("client", "session");

        PrevObserver = Runtime().SetObserverFunc(
            [this] (TAutoPtr<NActors::IEventHandle>& ev)
            {
                return Observe(ev);
            });
    }

    TRuntime::EEventAction Observe(TAutoPtr<NActors::IEventHandle>& ev)
    {
        if (ev->GetTypeRewrite() ==
            TEvIndexTabletPrivate::EvCompactionCompleted)
        {
            if (LimitCompactions &&
                CompactionsThisRound >= Options.MaxCompactionsPerRound)
            {
                HeldCompactions.emplace_back(ev.Release());
                return TRuntime::EEventAction::DROP;
            }

            ++CompactionsThisRound;
            if (Measuring) {
                ++Result.Compactions;
                Result.CompactedBytes +=
                    ev->Get<TEvIndexTabletPrivate::TEvCompactionCompleted>()
                        ->Size;
            }
        }

        return PrevObserver
            ? PrevObserver(ev)
            : TRuntime::DefaultObserverFunc(ev);
    }

    void ReleaseHeldCompactions()
    {
        auto held = std::move(HeldCompactions);
        HeldCompactions.clear();
        for (auto& ev: held) {
            // Goes through Observe again and counts for the current round
            Runtime().Send(ev.Release(), NodeIdx);
        }
    }

    // Files of NodeGroups complete node groups: all files of a group share
    // every range of the group
    void CreateFiles()
    {
        THashMap<ui64, TVector<TFile>> groups;
        ui32 completeGroups = 0;
        const ui32 maxFiles = NodeGroupSize * (Options.NodeGroups + 2);

        for (ui32 i = 0; completeGroups < Options.NodeGroups; ++i) {
            Y_ABORT_UNLESS(i < maxFiles, "node ids are not consecutive");

            const ui64 nodeId = CreateNode(
                *Tablet,
                TCreateNodeArgs::File(RootNodeId, "f" + ToString(i)));
            const ui64 handle = CreateHandle(*Tablet, nodeId);

            auto& group = groups[nodeId / NodeGroupSize];
            group.push_back({nodeId, handle});
            if (group.size() == NodeGroupSize) {
                ++completeGroups;
                Files.insert(Files.end(), group.begin(), group.end());
            }
        }
    }

    bool Write(const TFile& file, ui64 offset, ui64 length, char fill)
    {
        Tablet->SendWriteDataRequest(file.Handle, offset, length, fill);
        const auto response = Tablet->RecvWriteDataResponse();
        return SUCCEEDED(response->GetStatus());
    }

    // Aligned 1 MiB writes: 4 x 256 KiB blobs on g64, 1 x 1 MiB blob on g256
    void Fill()
    {
        const ui64 fileSize = static_cast<ui64>(Options.FileMiB) * 1_MB;
        for (const auto& file: Files) {
            for (ui64 offset = 0; offset < fileSize; offset += FillWriteSize) {
                ui32 attempts = 0;
                while (!Write(file, offset, FillWriteSize, 'f')) {
                    Y_ABORT_UNLESS(++attempts < 1000, "fill write rejected");
                    Runtime().DispatchEvents({}, TDuration::MilliSeconds(10));
                }
            }
        }
    }

    // Lets flush, compaction and cleanup finish
    void Settle()
    {
        Y_ABORT_UNLESS(!LimitCompactions);

        ui64 prevBlobs = Max<ui64>();
        for (ui32 i = 0; i < 10'000; ++i) {
            Runtime().DispatchEvents({}, TDuration::MilliSeconds(10));
            const auto stats = GetStorageStats(*Tablet);
            const bool idle = stats.GetBlobIndexOpState() == 0 &&
                              stats.GetFlushState() == 0;
            if (idle && stats.GetMixedBlobsCount() == prevBlobs) {
                return;
            }
            prevBlobs = stats.GetMixedBlobsCount();
        }
        Cerr << "warning: background operations did not settle" << Endl;
    }

    TTxStatsMap GetTxStats()
    {
        Tablet->SendRequest(std::make_unique<NKikimr::TEvTablet::TEvGetCounters>());

        // The executor replies itself, remember its actor id
        TAutoPtr<NActors::IEventHandle> handle;
        const auto* response = Runtime().GrabEdgeEventRethrow<
            NKikimr::TEvTablet::TEvGetCountersResponse>(handle);
        Y_ABORT_UNLESS(response);
        ExecutorId = handle->Sender;

        TTxStatsMap result;
        const auto& counters =
            response->Record.GetTabletCounters().GetAppCounters();
        for (const auto& counter: counters.GetCumulativeCounters()) {
            // "Tx/ReadData/ExecuteCPUTime"
            TStringBuf name = counter.GetName();
            TStringBuf tx;
            TStringBuf type;
            if (!name.TryRSplit('/', tx, type)) {
                continue;
            }
            tx.SkipPrefix("Tx/");
            result[TString(tx)].Set(type, counter.GetValue());
        }
        return result;
    }

    // Flushes the memtables of all local db tables. Unknown table ids are
    // ignored by the executor.
    void CompactLocalDb()
    {
        if (!ExecutorId) {
            GetTxStats();
        }
        Y_ABORT_UNLESS(ExecutorId);

        constexpr ui32 MaxTableId = 64;
        for (ui32 table = 0; table < MaxTableId; ++table) {
            Runtime().Send(
                new NActors::IEventHandle(
                    ExecutorId,
                    NActors::TActorId(),
                    new NKikimr::NMemory::TEvMemTableCompact(
                        table,
                        0)),   // expectedSize: compact whatever is there
                NodeIdx);
        }

        if (Measuring) {
            ++Result.LocalDbCompactions;
        }
    }

    // MixedIndexLoadedRanges / MixedIndexOffloadedRanges, must be called
    // after a request that followed TEvUpdateCounters
    void ReadMixedIndexMetrics()
    {
        TTestRegistryVisitor visitor;
        Env->GetRegistry()->Visit(TInstant::Zero(), visitor);

        bool loadedFound = false;
        bool offloadedFound = false;
        for (const auto& entry: visitor.GetEntries()) {
            const auto fs = entry.Labels.find("filesystem");
            const auto sensor = entry.Labels.find("sensor");
            if (fs == entry.Labels.end() || sensor == entry.Labels.end() ||
                fs->second != DefaultFileSystemId)
            {
                continue;
            }

            if (!loadedFound && sensor->second == "MixedIndexLoadedRanges") {
                LoadedRanges = entry.Value;
                loadedFound = true;
            } else if (
                !offloadedFound &&
                sensor->second == "MixedIndexOffloadedRanges")
            {
                OffloadedRanges = entry.Value;
                offloadedFound = true;
            }
        }
        Y_ABORT_UNLESS(
            loadedFound && offloadedFound,
            "mixed index metrics not found");
    }

    // Blobs and deletion markers of every range with data
    TRangeMap SampleRanges()
    {
        // Processed before GetStorageStats: the mixed index metrics are
        // fresh when it returns
        Tablet->SendRequest(Tablet->CreateUpdateCounters());

        const auto response = Tablet->GetStorageStats(
            0u,                 // compactionRangeCountByCompactionScore
            MaxRangeStats);     // compactionRangeCountByCleanupScore
        const auto& stats = response->Record.GetStats();

        ReadMixedIndexMetrics();

        // The cleanup score list includes the ranges marked compacted
        TRangeMap ranges;
        for (const auto& range: stats.GetCompactionRangeStats()) {
            ranges[range.GetRangeId()] = {
                .Blobs = range.GetBlobCount(),
                .Markers = range.GetDeletionCount()};
        }

        if (Measuring) {
            const ui64 usedRanges = stats.GetUsedCompactionRanges();
            ++Result.StatSamples;
            Result.SumAvgBlobsPerRange += usedRanges
                ? static_cast<double>(stats.GetMixedBlobsCount()) / usedRanges
                : 0;
            Result.MaxBlobsPerRange = Max(
                Result.MaxBlobsPerRange,
                MaxOf(ranges, &TRangeInfo::Blobs));
            Result.SumAvgMarkersPerRange += AvgOf(ranges, &TRangeInfo::Markers);
            Result.MaxMarkersPerRange = Max(
                Result.MaxMarkersPerRange,
                MaxOf(ranges, &TRangeInfo::Markers));
            Result.SumDeletionMarkers += stats.GetDeletionMarkersCount();
            Result.SumGarbageBlocks += stats.GetGarbageBlocksCount();
            Result.SumLoadedRanges += LoadedRanges;
            Result.MaxLoadedRanges = Max(Result.MaxLoadedRanges, LoadedRanges);
            Result.SumOffloadedRanges += OffloadedRanges;
        }

        return ranges;
    }

    TReadStats Read(
        ui32 count,
        ui32 size,
        TReallyFastRng32& rng,
        const TRangeMap& ranges)
    {
        const ui32 readBlocks = size / BlockSize;
        const ui32 slots = Options.GetFileBlocks() / readBlocks;
        Y_ABORT_UNLESS(slots, "file is smaller than a read");

        TReadStats stats;
        const auto before = FindTx(GetTxStats(), "ReadData");

        for (ui32 i = 0; i < count; ++i) {
            const auto& file = Files[rng.Uniform(Files.size())];
            const ui32 firstBlock = rng.Uniform(slots) * readBlocks;

            SplitRange(
                firstBlock,
                readBlocks,
                BlockGroupSize,
                [&] (ui32 blockOffset, ui32 blocksCount)
                {
                    Y_UNUSED(blocksCount);
                    const auto it = ranges.find(
                        Hasher->Calc(file.NodeId, firstBlock + blockOffset));
                    if (it != ranges.end()) {
                        stats.BlobsScanned += it->second.Blobs;
                        stats.MarkersScanned += it->second.Markers;
                    }
                });

            Tablet->SendDescribeDataRequest(
                file.Handle,
                static_cast<ui64>(firstBlock) * BlockSize,
                static_cast<ui64>(size));
            const auto response = Tablet->RecvDescribeDataResponse();
            if (FAILED(response->GetStatus())) {
                ++stats.Failed;
            }
        }

        stats.Requests = count;
        stats.Tx = FindTx(GetTxStats(), "ReadData") - before;
        if (Measuring && stats.Tx.RoCompleted != count) {
            // Some read did not run as a ReadData tx (or ran twice)
            ++Result.ReadDataMismatch;
        }
        return stats;
    }

    void RunRound(
        ui32 round,
        TReallyFastRng32& writeRng,
        TReallyFastRng32& readRng)
    {
        CompactionsThisRound = 0;
        ReleaseHeldCompactions();

        if (Options.LocalDbCompactEvery && round > 0 &&
            round % Options.LocalDbCompactEvery == 0)
        {
            CompactLocalDb();
        }

        const ui32 fileBlocks = Options.GetFileBlocks();
        const char fill = static_cast<char>('a' + round % 26);
        for (ui32 i = 0; i < Options.WritesPerRound; ++i) {
            const auto& file = Files[writeRng.Uniform(Files.size())];
            const ui32 block = writeRng.Uniform(fileBlocks);
            const bool ok = Write(
                file,
                static_cast<ui64>(block) * BlockSize,
                BlockSize,
                fill);
            if (Measuring) {
                ++Result.Writes;
                Result.RejectedWrites += ok ? 0 : 1;
            }
        }

        Tablet->SendFlushRequest();
        Tablet->RecvFlushResponse();

        const auto ranges = SampleRanges();
        const auto small =
            Read(Options.SmallReadsPerRound, SmallReadSize, readRng, ranges);
        const auto large =
            Read(Options.LargeReadsPerRound, LargeReadSize, readRng, ranges);

        if (Measuring) {
            Result.Small += small;
            Result.Large += large;
            Result.RoundsWithHeldCompaction += HeldCompactions.empty() ? 0 : 1;
        }

        if (Options.ReportEvery && round % Options.ReportEvery == 0) {
            Cerr << Sprintf(
                        "%s round %u%s: ranges %lu, per range blobs avg %.1f "
                        "max %u, markers avg %.1f max %u | 4k %.2f us "
                        "%.1f blobs %.1f markers | 1M %.2f us %.1f blobs "
                        "%.1f markers | compactions %u%s | loaded ranges %ld "
                        "offloaded %ld%s",
                        Layout.Name.c_str(),
                        round,
                        Measuring ? "" : " (warmup)",
                        ranges.size(),
                        AvgOf(ranges, &TRangeInfo::Blobs),
                        MaxOf(ranges, &TRangeInfo::Blobs),
                        AvgOf(ranges, &TRangeInfo::Markers),
                        MaxOf(ranges, &TRangeInfo::Markers),
                        small.PerRead(small.Tx.CpuUs()),
                        small.PerRead(small.BlobsScanned),
                        small.PerRead(small.MarkersScanned),
                        large.PerRead(large.Tx.CpuUs()),
                        large.PerRead(large.BlobsScanned),
                        large.PerRead(large.MarkersScanned),
                        CompactionsThisRound,
                        HeldCompactions.empty() ? "" : " (+1 held)",
                        LoadedRanges,
                        OffloadedRanges,
                        Options.LocalDbCompactEvery && round > 0 &&
                                round % Options.LocalDbCompactEvery == 0
                            ? " | localdb compacted"
                            : "")
                 << Endl;
        }
    }

    static double AvgOf(const TRangeMap& ranges, ui32 TRangeInfo::* field)
    {
        ui64 sum = 0;
        for (const auto& [_, info]: ranges) {
            sum += info.*field;
        }
        return ranges.empty() ? 0 : static_cast<double>(sum) / ranges.size();
    }

    static ui32 MaxOf(const TRangeMap& ranges, ui32 TRangeInfo::* field)
    {
        ui32 result = 0;
        for (const auto& [_, info]: ranges) {
            result = Max(result, info.*field);
        }
        return result;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TReport
{
private:
    const TVector<TLayoutResult>& Results;

public:
    explicit TReport(const TVector<TLayoutResult>& results)
        : Results(results)
    {}

    void Print(const TOptions& options)
    {
        Cout << Sprintf(
                    "\nrounds %u (+%u warmup), per round: %u x 4 KiB writes + "
                    "flush, %u x 4 KiB reads, %u x 1 MiB reads\n"
                    "%u node groups x 16 files x %u MiB, range cache capacity "
                    "%lu, max compactions per round %s, local db compaction "
                    "every %s rounds\n"
                    "CPU: executor time per tx (Execute + Bookkeeping + "
                    "Complete), microseconds rounded down per tx\n\n",
                    options.Rounds,
                    options.WarmupRounds,
                    options.WritesPerRound,
                    options.SmallReadsPerRound,
                    options.LargeReadsPerRound,
                    options.NodeGroups,
                    options.FileMiB,
                    options.RangeCacheCapacity,
                    options.MaxCompactionsPerRound
                        ? ToString(options.MaxCompactionsPerRound).c_str()
                        : "unlimited",
                    options.LocalDbCompactEvery
                        ? ToString(options.LocalDbCompactEvery).c_str()
                        : "(never)");

        Header();

        Section("layout");
        Row("RangeIdHasherType", [] (const auto& r) {
            return Num(r.Layout.HasherType);
        });
        Row("blocks per range group", [] (const auto& r) {
            return Num(r.Layout.BlockGroupSize);
        });
        Row("compaction threshold scale", [] (const auto& r) {
            return Num(r.Layout.CompactionThresholdScale);
        });
        Row("ranges after fill", [] (const auto& r) {
            return Num(r.InitialRanges);
        });
        Row("blobs after fill", [] (const auto& r) {
            return Num(r.InitialBlobs);
        });
        Row("blobs per range, avg", [] (const auto& r) {
            return Fmt(r.SumAvgBlobsPerRange / Max<ui64>(r.StatSamples, 1));
        });
        Row("blobs per range, max", [] (const auto& r) {
            return Num(r.MaxBlobsPerRange);
        });
        Row("deletion markers per range, avg", [] (const auto& r) {
            return Fmt(r.SumAvgMarkersPerRange / Max<ui64>(r.StatSamples, 1));
        });
        Row("deletion markers per range, max", [] (const auto& r) {
            return Num(r.MaxMarkersPerRange);
        });
        Row("deletion markers total, avg", [] (const auto& r) {
            return Fmt(r.SumDeletionMarkers / Max<ui64>(r.StatSamples, 1), 0);
        });
        Row("garbage blocks total, avg", [] (const auto& r) {
            return Fmt(r.SumGarbageBlocks / Max<ui64>(r.StatSamples, 1), 0);
        });

        ReadSection("4 KiB read", [] (const auto& r) -> const TReadStats& {
            return r.Small;
        });
        ReadSection("1 MiB read", [] (const auto& r) -> const TReadStats& {
            return r.Large;
        });

        Section("background, per round");
        Row("compactions (rewrites)", [] (const auto& r) {
            return Fmt(r.PerRound(r.Compactions), 2);
        });
        Row("compacted MiB", [] (const auto& r) {
            return Fmt(r.PerRound(r.CompactedBytes) / 1_MB, 2);
        });
        Row("rounds with held compaction", [] (const auto& r) {
            return Num(r.RoundsWithHeldCompaction);
        });
        Row("rejected writes", [] (const auto& r) {
            return Num(r.RejectedWrites);
        });

        Section("tablet tx CPU us per round");
        Row("ReadData 4 KiB", [] (const auto& r) {
            return Fmt(r.PerRound(r.Small.Tx.CpuUs()), 1);
        });
        Row("ReadData 1 MiB", [] (const auto& r) {
            return Fmt(r.PerRound(r.Large.Tx.CpuUs()), 1);
        });
        for (const auto& tx: OtherTxNames()) {
            Row(tx, [tx] (const auto& r) {
                return Fmt(r.PerRound(FindTx(r.Other, tx).CpuUs()), 1);
            });
        }
        Row("total", [] (const auto& r) {
            ui64 total = r.Small.Tx.CpuUs() + r.Large.Tx.CpuUs();
            for (const auto& [_, stats]: r.Other) {
                total += stats.CpuUs();
            }
            return Fmt(r.PerRound(total), 1);
        });

        Section("tx count per round");
        for (const auto& tx: OtherTxNames()) {
            Row(tx, [tx] (const auto& r) {
                return Fmt(r.PerRound(FindTx(r.Other, tx).Count()), 2);
            });
        }

        Section("mixed index in memory");
        Row("loaded ranges, avg", [] (const auto& r) {
            return Fmt(r.SumLoadedRanges / Max<ui64>(r.StatSamples, 1));
        });
        Row("loaded ranges, max", [] (const auto& r) {
            return Num(static_cast<ui64>(r.MaxLoadedRanges));
        });
        Row("offloaded ranges, avg", [] (const auto& r) {
            return Fmt(r.SumOffloadedRanges / Max<ui64>(r.StatSamples, 1));
        });
        Row("local db compactions", [] (const auto& r) {
            return Num(r.LocalDbCompactions);
        });

        Section("checks");
        Row("read batches with ReadData != reads", [] (const auto& r) {
            return Num(r.ReadDataMismatch);
        });
        Row("failed reads", [] (const auto& r) {
            return Num(r.Small.Failed + r.Large.Failed);
        });
        Cout << Endl;
    }

private:
    static TString Num(ui64 value)
    {
        return ToString(value);
    }

    static TString Fmt(double value, int precision = 2)
    {
        return Sprintf("%.*f", precision, value);
    }

    void Header()
    {
        Cout << Sprintf("%-40s", "");
        for (const auto& r: Results) {
            Cout << Sprintf("%14s", r.Layout.Name.c_str());
        }
        Cout << Endl;
    }

    void Section(const TString& name)
    {
        Cout << name << Endl;
    }

    template <typename TFunc>
    void Row(const TString& name, TFunc&& func)
    {
        Cout << Sprintf("  %-38s", name.c_str());
        for (const auto& r: Results) {
            Cout << Sprintf("%14s", func(r).c_str());
        }
        Cout << Endl;
    }

    template <typename TGetStats>
    void ReadSection(const TString& name, TGetStats getStats)
    {
        Section(name);
        Row("reads", [&] (const auto& r) {
            return Num(getStats(r).Requests);
        });
        Row("blobs scanned per read", [&] (const auto& r) {
            const auto& s = getStats(r);
            return Fmt(s.PerRead(s.BlobsScanned), 1);
        });
        Row("deletion markers scanned per read", [&] (const auto& r) {
            const auto& s = getStats(r);
            return Fmt(s.PerRead(s.MarkersScanned), 1);
        });
        Row("execute us per read", [&] (const auto& r) {
            const auto& s = getStats(r);
            return Fmt(s.PerRead(s.Tx.ExecuteUs));
        });
        Row("bookkeeping us per read", [&] (const auto& r) {
            const auto& s = getStats(r);
            return Fmt(s.PerRead(s.Tx.BookkeepingUs));
        });
        Row("complete us per read", [&] (const auto& r) {
            const auto& s = getStats(r);
            return Fmt(s.PerRead(s.Tx.CompleteUs));
        });
        Row("total us per read", [&] (const auto& r) {
            const auto& s = getStats(r);
            return Fmt(s.PerRead(s.Tx.CpuUs()));
        });
        Row("tx restarts per read", [&] (const auto& r) {
            const auto& s = getStats(r);
            return Fmt(s.PerRead(s.Tx.Postponed), 3);
        });
        Row("loaded pages per read", [&] (const auto& r) {
            const auto& s = getStats(r);
            return Fmt(s.PerRead(s.Tx.LoadedBlocks), 3);
        });
    }

    // Tx types with CPU in any layout, by CPU in the first layout
    TVector<TString> OtherTxNames() const
    {
        TMap<TString, ui64> cpu;
        for (const auto& r: Results) {
            for (const auto& [name, stats]: r.Other) {
                if (stats.CpuUs() || stats.Count()) {
                    cpu[name] = Max(cpu[name], stats.CpuUs());
                }
            }
        }

        TVector<std::pair<ui64, TString>> sorted;
        for (const auto& [name, value]: cpu) {
            sorted.emplace_back(value, name);
        }
        SortBy(sorted, [] (const auto& p) { return -static_cast<i64>(p.first); });

        TVector<TString> names;
        for (const auto& [_, name]: sorted) {
            names.push_back(name);
        }
        return names;
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

int main(int argc, char** argv)
{
    TOptions options;
    options.Parse(argc, argv);

    TVector<TLayoutResult> results;
    for (const auto& layout: options.ParsedLayouts) {
        TLayoutRun run(options, layout);
        results.push_back(run.Run());
    }

    TReport(results).Print(options);

    Cout.Flush();
    Cerr.Flush();

    // Same as tablet_bench: skip the static destructors of the actor runtime,
    // they can crash during process cleanup
    _exit(0);
}
