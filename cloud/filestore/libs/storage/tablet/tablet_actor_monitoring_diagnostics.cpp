#include "tablet_actor.h"

#include <cloud/filestore/libs/diagnostics/aggregate.h>
#include <cloud/filestore/libs/diagnostics/latency_normalization.h>
#include <cloud/filestore/libs/service/helpers.h>
#include <cloud/filestore/libs/storage/api/tablet.h>
#include <cloud/filestore/libs/storage/api/tablet_proxy.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/simple_template.h>

#include <contrib/ydb/core/base/appdata.h>

#include <library/cpp/json/writer/json.h>
#include <library/cpp/resource/resource.h>

#include <util/generic/hash.h>
#include <util/generic/vector.h>
#include <util/stream/str.h>
#include <util/string/builder.h>

#include <tuple>
#include <utility>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;
using namespace NActors::NMon;

namespace {

////////////////////////////////////////////////////////////////////////////////

void DumpDiagnosticsPage(IOutputStream& out, ui64 tabletId)
{
    OutputTemplate(
        NResource::Find("html/diagnostics-main.html"),
        {{"STYLE", NResource::Find("css/diagnostics.css")},
         {"JS", NResource::Find("js/diagnostics.js")},
         {"TABLET_ID", ToString(tabletId)}},
        out);
}

void ReplyDiagnosticsError(
    const TActorContext& ctx,
    const TRequestInfoPtr& requestInfo,
    TString message)
{
    TStringStream out;
    NJsonWriter::TBuf writer(NJsonWriter::HEM_DONT_ESCAPE_HTML, &out);
    writer.BeginObject();
    writer.WriteKey("error");
    writer.WriteString(message);
    writer.EndObject();

    NCloud::Reply(
        ctx,
        *requestInfo,
        std::make_unique<TEvRemoteJsonInfoRes>(std::move(out.Str())));
}

struct TShardRow
{
    TString ShardId;
    ui64 Load = 0;
    ui32 Suffer = 0;
    ui64 UsedBlocks = 0;
    ui64 TotalBlocks = 0;
    ui64 Nodes = 0;
};

struct TNodeRow
{
    TString ShardId;
    ui64 NodeId = 0;
    TString NodeType;
    ui64 Requests = 0;
    double AccessScore = 0;
    ui64 LastAccessedUs = 0;
};

struct TLatency
{
    ui64 RequestCount = 0;
    ui64 TotalLatencyUs = 0;
    double TotalDecayedLatencyUs = 0;
    ui64 LastAccessedTimestampUs = 0;
    double NormalizedAverageLatencyUs = 0;

    void Add(const TLatency& other)
    {
        RequestCount += other.RequestCount;
        TotalLatencyUs += other.TotalLatencyUs;
        TotalDecayedLatencyUs += other.TotalDecayedLatencyUs;
        LastAccessedTimestampUs =
            Max(LastAccessedTimestampUs, other.LastAccessedTimestampUs);
        NormalizedAverageLatencyUs += other.NormalizedAverageLatencyUs;
    }

    double GetAverageDecayedLatencyUs() const
    {
        return RequestCount ? TotalDecayedLatencyUs / RequestCount : 0;
    }
};

struct TLatencyRow
{
    TString NodeId;
    TString ShardId;
    TString RequestType;
    TString NodeType;
    TLatency Data;

    enum ELabelIndex
    {
        NODE_ID_LABEL,
        SHARD_ID_LABEL,
        REQUEST_TYPE_LABEL,
        NODE_TYPE_LABEL,
        LABEL_COUNT,
    };

    NAggregation::TRow<TLatency> ToAggregationRow() const
    {
        NAggregation::TRow<TLatency> row;
        row.Labels.resize(LABEL_COUNT);
        row.Labels[NODE_ID_LABEL] = NodeId;
        row.Labels[SHARD_ID_LABEL] = ShardId;
        row.Labels[REQUEST_TYPE_LABEL] = RequestType;
        row.Labels[NODE_TYPE_LABEL] = NodeType;
        row.Data = Data;
        return row;
    }

    static TResultOrError<TLatencyRow> FromAggregationResult(
        NAggregation::TResult<TLatency> result)
    {
        if (result.Labels.size() != LABEL_COUNT) {
            return MakeError(
                E_INVALID_STATE,
                TStringBuilder()
                    << "Invalid diagnostic latency aggregation: expected "
                    << static_cast<size_t>(LABEL_COUNT) << " labels, got "
                    << result.Labels.size());
        }
        TLatencyRow row;
        row.NodeId = std::move(result.Labels[NODE_ID_LABEL]);
        row.ShardId = std::move(result.Labels[SHARD_ID_LABEL]);
        row.RequestType = std::move(result.Labels[REQUEST_TYPE_LABEL]);
        row.NodeType = std::move(result.Labels[NODE_TYPE_LABEL]);
        row.Data = result.GroupAggregate;
        return row;
    }
};

TResultOrError<TVector<TLatencyRow>> AggregateLatencyStats(
    const TVector<TLatencyRow>& rows)
{
    TVector<NAggregation::TRow<TLatency>> aggregationRows;
    aggregationRows.reserve(rows.size());
    for (const auto& row: rows) {
        aggregationRows.push_back(row.ToAggregationRow());
    }

    auto aggregates = NAggregation::Aggregate(aggregationRows);
    TVector<TLatencyRow> result;
    result.reserve(aggregates.size());
    for (auto& aggregate: aggregates) {
        auto row = TLatencyRow::FromAggregationResult(std::move(aggregate));
        if (HasError(row.GetError())) {
            return row.GetError();
        }
        result.push_back(row.ExtractResult());
    }
    return result;
}

////////////////////////////////////////////////////////////////////////////////

class TDiagnosticsActor final: public TActorBootstrapped<TDiagnosticsActor>
{
private:
    const TRequestInfoPtr RequestInfo;
    const TString FileSystemId;
    ui32 TopLoaded;
    TString SortBy;
    ui32 TopAccessed;
    ui32 SlowestNodes;
    ui32 SlowestRequests;
    ui32 SlowestShards;

    TVector<TShardRow> Shards;
    TVector<TString> ShardIds;
    TVector<TNodeRow> Nodes;
    TVector<TLatencyRow> Latency;
    THashMap<TString, TLatency> RequestTypeTotals;
    TVector<TLatencyRow> NodeLatency;
    TVector<TLatencyRow> RequestLatency;
    TVector<TLatencyRow> ShardLatency;
    TVector<TString> Warnings;

    ui32 ShardIndex = 0;
    ui32 InFlight = 0;

public:
    TDiagnosticsActor(
        TRequestInfoPtr requestInfo,
        TString fileSystemId,
        ui32 topLoaded,
        TString sortBy,
        ui32 topAccessed,
        ui32 slowestNodes,
        ui32 slowestRequests,
        ui32 slowestShards)
        : RequestInfo(std::move(requestInfo))
        , FileSystemId(std::move(fileSystemId))
        , TopLoaded(topLoaded)
        , SortBy(std::move(sortBy))
        , TopAccessed(topAccessed)
        , SlowestNodes(slowestNodes)
        , SlowestRequests(slowestRequests)
        , SlowestShards(slowestShards)
    {}

    void Bootstrap(const TActorContext& ctx)
    {
        auto request =
            std::make_unique<TEvIndexTablet::TEvGetStorageStatsRequest>();
        request->Record.SetFileSystemId(FileSystemId);
        request->Record.SetCacheTTL(0);
        request->Record.SetMode(
            NProtoPrivate::STATS_REQUEST_MODE_FORCE_FETCH_SHARDS);
        ctx.Send(MakeIndexTabletProxyServiceId(), request.release());
        Become(&TThis::StateWork);
    }

private:
    STFUNC(StateWork)
    {
        switch (ev->GetTypeRewrite()) {
            HFunc(
                TEvIndexTablet::TEvGetStorageStatsResponse,
                HandleStorageStats);
            HFunc(
                TEvIndexTablet::TEvGetDiagnosticStatsResponse,
                HandleDiagnosticStats);
            HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);
            default:
                HandleUnexpectedEvent(
                    ev,
                    TFileStoreComponents::TABLET_WORKER,
                    __PRETTY_FUNCTION__);
                break;
        }
    }

    void HandleStorageStats(
        const TEvIndexTablet::TEvGetStorageStatsResponse::TPtr& ev,
        const TActorContext& ctx)
    {
        const auto& response = ev->Get()->Record;
        if (HasError(response.GetError())) {
            ReplyError(ctx, response.GetError());
            return;
        }

        for (const auto& stats: response.GetStats().GetShardStats()) {
            Shards.push_back(
                {stats.GetShardId(),
                 stats.GetCurrentLoad(),
                 stats.GetSuffer(),
                 stats.GetUsedBlocksCount(),
                 stats.GetTotalBlocksCount(),
                 stats.GetUsedNodesCount()});
            ShardIds.push_back(stats.GetShardId());
        }

        if (ShardIds.empty()) {
            ShardIds.push_back(FileSystemId);
        }

        SendDiagnosticRequests(ctx);
    }

    void SendDiagnosticRequests(const TActorContext& ctx)
    {
        while (ShardIndex < ShardIds.size()) {
            auto request = std::make_unique<
                TEvIndexTablet::TEvGetDiagnosticStatsRequest>();
            request->Record.SetFileSystemId(ShardIds[ShardIndex]);
            request->Record.SetLimit(
                Max(TopAccessed,
                    Max(SlowestNodes, Max(SlowestRequests, SlowestShards))));
            ctx.Send(
                MakeIndexTabletProxyServiceId(),
                request.release(),
                0,
                ShardIndex++);
            ++InFlight;
        }

        if (!InFlight && ShardIndex == ShardIds.size()) {
            Reply(ctx);
        }
    }

    void HandleDiagnosticStats(
        const TEvIndexTablet::TEvGetDiagnosticStatsResponse::TPtr& ev,
        const TActorContext& ctx)
    {
        const auto& response = ev->Get()->Record;
        --InFlight;
        if (HasError(response.GetError())) {
            const TString shardId = ev->Cookie < ShardIds.size()
                                        ? ShardIds[ev->Cookie]
                                        : TString("unknown");
            Warnings.push_back(
                TStringBuilder()
                << "Failed to read diagnostic stats for shard " << shardId
                << ": " << FormatError(response.GetError()));
        } else {
            ProcessAccessStats(response.GetNodeStats(), Nodes);
            ProcessLatencyStats(response.GetLatencyStats(), Latency);
            for (const auto& stats: response.GetRequestTypeStats()) {
                auto& totals = RequestTypeTotals[stats.GetRequestType()];
                totals.RequestCount += stats.GetRequestCount();
                totals.TotalLatencyUs += stats.GetTotalLatencyUs();
            }
        }

        SendDiagnosticRequests(ctx);
    }

    void ProcessAccessStats(
        const google::protobuf::RepeatedPtrField<
            NCloud::NFileStore::NProtoPrivate::TNodeStats>& accessStats,
        TVector<TNodeRow>& accessRows)
    {
        for (const auto& stats: accessStats) {
            accessRows.push_back(
                {stats.GetShardId(),
                 stats.GetNodeId(),
                 NodeTypeToString(
                     static_cast<NProto::ENodeType>(stats.GetNodeType())),
                 stats.GetRequestCount(),
                 stats.GetAccessScore(),
                 stats.GetLastAccessedTimestampUs()});
        }
    }

    void ProcessLatencyStats(
        const google::protobuf::RepeatedPtrField<
            NCloud::NFileStore::NProtoPrivate::TNodeLatencyStats>& latencyStats,
        TVector<TLatencyRow>& latencyRows)
    {
        for (const auto& stats: latencyStats) {
            TLatencyRow row;
            row.NodeId = ToString(stats.GetNodeId());
            row.ShardId = stats.GetShardId();
            row.RequestType = stats.GetRequestType();
            row.NodeType = NodeTypeToString(
                static_cast<NProto::ENodeType>(stats.GetNodeType()));
            row.Data.RequestCount = stats.GetRequestCount();
            row.Data.TotalLatencyUs = stats.GetTotalLatencyUs();
            row.Data.TotalDecayedLatencyUs =
                stats.GetAverageLatencyDecayedUs() * stats.GetRequestCount();
            row.Data.LastAccessedTimestampUs =
                stats.GetLastAccessedTimestampUs();
            latencyRows.push_back(std::move(row));
        }
    }

    void NormalizeNodeLatencyStats()
    {
        for (auto& row: Latency) {
            row.Data.NormalizedAverageLatencyUs =
                row.Data.GetAverageDecayedLatencyUs();
            const auto it = RequestTypeTotals.find(row.RequestType);
            if (!row.Data.RequestCount || it == RequestTypeTotals.end()) {
                continue;
            }

            const auto& totals = it->second;
            const auto otherRequestCount =
                totals.RequestCount - row.Data.RequestCount;
            const auto otherTotalLatencyUs =
                totals.TotalLatencyUs - row.Data.TotalLatencyUs;
            const double priorMeanLatencyUs =
                otherRequestCount
                    ? static_cast<double>(otherTotalLatencyUs) /
                          otherRequestCount
                    : static_cast<double>(row.Data.TotalLatencyUs) /
                          row.Data.RequestCount;

            const double rawMeanLatencyUs =
                static_cast<double>(row.Data.TotalLatencyUs) /
                row.Data.RequestCount;
            const double decayFactor =
                rawMeanLatencyUs > 0
                    ? row.Data.GetAverageDecayedLatencyUs() / rawMeanLatencyUs
                    : 1.0;

            row.Data.NormalizedAverageLatencyUs =
                NDiagnostics::NormalizeLatencyUs(
                    row.Data.TotalLatencyUs,
                    row.Data.RequestCount,
                    priorMeanLatencyUs,
                    decayFactor);
        }
    }

    void GroupLatencyCombinations(
        const TVector<TLatencyRow>& latencyAggregates,
        TVector<TLatencyRow>& nodeLatencyRows,
        TVector<TLatencyRow>& requestLatencyRows,
        TVector<TLatencyRow>& shardLatencyRows)
    {
        for (const auto& aggregate: latencyAggregates) {
            const bool hasNodeId = !aggregate.NodeId.empty();
            const bool hasShardId = !aggregate.ShardId.empty();
            const bool hasRequestType = !aggregate.RequestType.empty();
            const bool hasNodeType = !aggregate.NodeType.empty();

            if (hasNodeId && hasShardId && hasRequestType && hasNodeType) {
                nodeLatencyRows.push_back(aggregate);
            } else if (
                !hasNodeId && hasShardId && hasRequestType && !hasNodeType)
            {
                requestLatencyRows.push_back(aggregate);
            } else if (
                !hasNodeId && hasShardId && !hasRequestType && !hasNodeType)
            {
                shardLatencyRows.push_back(aggregate);
            }
        }
    }

    bool CompareShardRows(const TShardRow& lhs, const TShardRow& rhs) const
    {
        // CurrentLoad DESC, Suffer DESC, ShardId ASC
        return std::tie(rhs.Load, rhs.Suffer, lhs.ShardId) <
               std::tie(lhs.Load, lhs.Suffer, rhs.ShardId);
    }

    bool CompareAccessRows(const TNodeRow& lhs, const TNodeRow& rhs) const
    {
        // AccessScore DESC, ShardId ASC, NodeId ASC
        return std::tie(rhs.AccessScore, lhs.ShardId, lhs.NodeId) <
               std::tie(lhs.AccessScore, rhs.ShardId, rhs.NodeId);
    }

    bool CompareNodeLatencyRows(
        const TLatencyRow& lhs,
        const TLatencyRow& rhs) const
    {
        const auto lhsLatency = lhs.Data.NormalizedAverageLatencyUs;
        const auto rhsLatency = rhs.Data.NormalizedAverageLatencyUs;
        const auto lhsNodeId = FromString<ui64>(lhs.NodeId);
        const auto rhsNodeId = FromString<ui64>(rhs.NodeId);

        // NormalizedAverageLatencyUs DESC, NodeId ASC
        if (lhsLatency != rhsLatency) {
            return lhsLatency > rhsLatency;
        }

        return lhsNodeId < rhsNodeId;
    }

    bool CompareTotalLatency(
        const TLatencyRow& lhs,
        const TLatencyRow& rhs) const
    {
        const auto lhsLatency = lhs.Data.TotalDecayedLatencyUs;
        const auto rhsLatency = rhs.Data.TotalDecayedLatencyUs;

        // TotalLatencyDecayed DESC,  LastAccessedTimestamp DESC
        return std::tie(rhsLatency, rhs.Data.LastAccessedTimestampUs) <
               std::tie(lhsLatency, lhs.Data.LastAccessedTimestampUs);
    }

    template <typename T>
    void WriteTimestamp(NJsonWriter::TBuf& writer, const T& row) const
    {
        writer.WriteKey("last_accessed_us");
        writer.WriteString(ToString(row.Data.LastAccessedTimestampUs));
        writer.WriteKey("last_accessed");
        writer.WriteString(
            row.Data.LastAccessedTimestampUs
                ? TInstant::MicroSeconds(row.Data.LastAccessedTimestampUs)
                      .ToStringUpToSeconds()
                : "-");
    }

    void Reply(const TActorContext& ctx)
    {
        NormalizeNodeLatencyStats();
        auto latencyAggregates = AggregateLatencyStats(Latency);
        if (HasError(latencyAggregates.GetError())) {
            LOG_ERROR_S(
                ctx,
                TFileStoreComponents::TABLET_WORKER,
                "Failed to aggregate diagnostic latency stats for filesystem "
                    << FileSystemId << ": "
                    << FormatError(latencyAggregates.GetError()));
            ReplyError(ctx, latencyAggregates.GetError());
            return;
        }
        GroupLatencyCombinations(
            latencyAggregates.GetResult(),
            NodeLatency,
            RequestLatency,
            ShardLatency);

        if (SortBy == "load") {
            Sort(Shards, [this](const TShardRow& lhs, const TShardRow& rhs) {
                return CompareShardRows(lhs, rhs);
            });
        }
        Sort(Nodes, [this](const TNodeRow& lhs, const TNodeRow& rhs) {
            return CompareAccessRows(lhs, rhs);
        });
        Sort(NodeLatency, [this](const TLatencyRow& lhs, const TLatencyRow& rhs) {
            return CompareNodeLatencyRows(lhs, rhs);
        });
        const auto compareTotalLatency =
            [this](const TLatencyRow& lhs, const TLatencyRow& rhs) {
                return CompareTotalLatency(lhs, rhs);
            };
        Sort(RequestLatency, compareTotalLatency);
        Sort(ShardLatency, compareTotalLatency);

        TStringStream out;
        NJsonWriter::TBuf writer(NJsonWriter::HEM_DONT_ESCAPE_HTML, &out);
        writer.BeginObject();
        writer.WriteKey("filesystem_id");
        writer.WriteString(FileSystemId);
        writer.WriteKey("shard_count");
        writer.WriteULongLong(Shards.size());

        writer.WriteKey("shards");
        writer.BeginList();
        for (ui32 i = 0; i < Min<size_t>(TopLoaded, Shards.size()); ++i) {
            const auto& row = Shards[i];
            writer.BeginObject();
            writer.WriteKey("rank");
            writer.WriteULongLong(i + 1);
            writer.WriteKey("shard_id");
            writer.WriteString(row.ShardId);
            writer.WriteKey("load");
            writer.WriteULongLong(row.Load);
            writer.WriteKey("suffer");
            writer.WriteULongLong(row.Suffer);
            writer.WriteKey("used_blocks");
            writer.WriteULongLong(row.UsedBlocks);
            writer.WriteKey("total_blocks");
            writer.WriteULongLong(row.TotalBlocks);
            writer.WriteKey("nodes");
            writer.WriteULongLong(row.Nodes);
            writer.EndObject();
        }
        writer.EndList();

        writer.WriteKey("node_access");
        writer.BeginList();
        for (ui32 i = 0; i < Min<size_t>(TopAccessed, Nodes.size()); ++i) {
            const auto& row = Nodes[i];
            writer.BeginObject();
            writer.WriteKey("rank");
            writer.WriteULongLong(i + 1);
            writer.WriteKey("shard_id");
            writer.WriteString(row.ShardId);
            writer.WriteKey("node_id");
            writer.WriteString(ToString(row.NodeId));
            writer.WriteKey("node_type");
            writer.WriteString(row.NodeType);
            writer.WriteKey("requests");
            writer.WriteULongLong(row.Requests);
            writer.WriteKey("access_score");
            writer.WriteDouble(row.AccessScore);
            writer.WriteKey("last_accessed_us");
            writer.WriteString(ToString(row.LastAccessedUs));
            writer.WriteKey("last_accessed");
            writer.WriteString(
                row.LastAccessedUs ? TInstant::MicroSeconds(row.LastAccessedUs)
                                         .ToStringUpToSeconds()
                                   : "-");
            writer.EndObject();
        }
        writer.EndList();

        WriteLatencyList(writer, "node_latency", NodeLatency, SlowestNodes);
        WriteLatencyList(
            writer,
            "request_latency",
            RequestLatency,
            SlowestRequests);
        WriteLatencyList(writer, "shard_latency", ShardLatency, SlowestShards);

        writer.WriteKey("warnings");
        writer.BeginList();
        for (const auto& warning: Warnings) {
            writer.WriteString(warning);
        }
        writer.EndList();
        writer.EndObject();

        NCloud::Reply(
            ctx,
            *RequestInfo,
            std::make_unique<TEvRemoteJsonInfoRes>(std::move(out.Str())));
        Die(ctx);
    }

    void WriteLatencyList(
        NJsonWriter::TBuf& writer,
        TStringBuf name,
        const TVector<TLatencyRow>& rows,
        ui32 limit)
    {
        writer.WriteKey(name);
        writer.BeginList();
        for (ui32 i = 0; i < Min<size_t>(limit, rows.size()); ++i) {
            const auto& row = rows[i];
            writer.BeginObject();
            writer.WriteKey("rank");
            writer.WriteULongLong(i + 1);
            writer.WriteKey("shard_id");
            writer.WriteString(row.ShardId);
            if (row.NodeId) {
                writer.WriteKey("node_id");
                writer.WriteString(row.NodeId);
                writer.WriteKey("node_type");
                writer.WriteString(row.NodeType);
            }
            if (row.RequestType) {
                writer.WriteKey("request_type");
                writer.WriteString(row.RequestType);
            }
            writer.WriteKey("requests");
            writer.WriteULongLong(row.Data.RequestCount);
            writer.WriteKey("avg_decayed_us");
            writer.WriteDouble(row.Data.GetAverageDecayedLatencyUs());
            if (row.NodeId) {
                writer.WriteKey("normalized_avg_us");
                writer.WriteDouble(row.Data.NormalizedAverageLatencyUs);
            }
            writer.WriteKey("total_decayed_us");
            writer.WriteDouble(row.Data.TotalDecayedLatencyUs);
            writer.WriteKey("total_us");
            writer.WriteULongLong(row.Data.TotalLatencyUs);
            WriteTimestamp(writer, row);
            writer.EndObject();
        }
        writer.EndList();
    }

    void ReplyError(const TActorContext& ctx, const NProto::TError& error)
    {
        ReplyDiagnosticsError(ctx, RequestInfo, FormatError(error));
        Die(ctx);
    }

    void HandlePoisonPill(
        const TEvents::TEvPoisonPill::TPtr&,
        const TActorContext& ctx)
    {
        ReplyError(ctx, MakeError(E_REJECTED, "diagnostics request cancelled"));
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleHttpInfo_Diagnostics(
    const NActors::TActorContext& ctx,
    const TCgiParameters& params,
    TRequestInfoPtr requestInfo)
{
    if (params.Get("getContent") != "1") {
        TStringStream out;
        DumpDiagnosticsPage(out, TabletID());
        NCloud::Reply(
            ctx,
            *requestInfo,
            std::make_unique<TEvRemoteHttpInfoRes>(std::move(out.Str())));
        return;
    }

    const auto parseParams = [&](TStringBuf name, ui32& value)
    {
        if (!params.Has(name) || !TryFromString(params.Get(name), value)) {
            ReplyDiagnosticsError(
                ctx,
                requestInfo,
                TStringBuilder() << "Missing or invalid parameter: " << name);
            return false;
        }
        return true;
    };

    ui32 topLoaded;
    ui32 topAccessed;
    ui32 slowestNodes;
    ui32 slowestRequests;
    ui32 slowestShards;

    if (!parseParams("topLoaded", topLoaded) ||
        !parseParams("topAccessed", topAccessed) ||
        !parseParams("slowestNodes", slowestNodes) ||
        !parseParams("slowestRequests", slowestRequests) ||
        !parseParams("slowestShards", slowestShards))
    {
        return;
    }

    if (!params.Has("sortBy") || params.Get("sortBy") != "load") {
        ReplyDiagnosticsError(
            ctx,
            requestInfo,
            "Missing or invalid parameter: sortBy");
        return;
    }
    TString sortBy = params.Get("sortBy");

    auto actor = std::make_unique<TDiagnosticsActor>(
        std::move(requestInfo),
        GetFileSystemId(),
        topLoaded,
        std::move(sortBy),
        topAccessed,
        slowestNodes,
        slowestRequests,
        slowestShards);

    ctx.Register(
        actor.release(),
        TMailboxType::Revolving,
        NKikimr::AppData(ctx)->BatchPoolId);
}

}   // namespace NCloud::NFileStore::NStorage
