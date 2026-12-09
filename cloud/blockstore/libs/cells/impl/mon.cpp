#include "mon.h"

#include <cloud/blockstore/libs/cells/iface/inbound_activity.h>
#include <cloud/blockstore/libs/diagnostics/config.h>
#include <cloud/blockstore/libs/diagnostics/hostname.h>
#include <cloud/blockstore/libs/kikimr/components.h>

#include <cloud/storage/core/libs/actors/helpers.h>
#include <cloud/storage/core/libs/common/error.h>

#include <contrib/ydb/core/base/appdata.h>
#include <contrib/ydb/core/mon/mon.h>
#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>
#include <contrib/ydb/library/actors/core/events.h>
#include <contrib/ydb/library/actors/core/hfunc.h>
#include <contrib/ydb/library/actors/core/mon.h>

#include <library/cpp/cgiparam/cgiparam.h>
#include <library/cpp/html/pcdata/pcdata.h>
#include <library/cpp/monlib/service/pages/index_mon_page.h>
#include <library/cpp/monlib/service/pages/templates.h>
#include <library/cpp/string_utils/quote/quote.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>
#include <util/generic/utility.h>
#include <util/stream/str.h>
#include <util/string/builder.h>
#include <util/string/strip.h>

#include <array>

namespace NCloud::NBlockStore::NCells {

using namespace NActors;
using namespace NKikimr;
using namespace NMonitoring;

namespace {

////////////////////////////////////////////////////////////////////////////////

// the mon disk search never waits longer than this, and falls back to it when
// no describe timeout is configured - a zero would fire the result timer at
// once while the describes kept running on their own (grpc) default
constexpr TDuration MonitoringSearchTimeout = TDuration::Seconds(10);

////////////////////////////////////////////////////////////////////////////////

struct TEvPrivate
{
    enum EEv
    {
        EvSearchCompleted =
            TBlockStorePrivateEvents::CELLS_MONITORING_START,
        EvTransportChanged,
        EvEnd
    };

    static_assert(
        EvEnd <= static_cast<int>(
            TBlockStorePrivateEvents::CELLS_MONITORING_END));

    struct TEvSearchCompleted
        : public TEventLocal<TEvSearchCompleted, EvSearchCompleted>
    {
        const TActorId ReplyTo;
        const ui64 Cookie;
        const TString DiskId;
        const TVector<TCellDescribeResult> Results;

        TEvSearchCompleted(
            TActorId replyTo,
            ui64 cookie,
            TString diskId,
            TVector<TCellDescribeResult> results)
            : ReplyTo(replyTo)
            , Cookie(cookie)
            , DiskId(std::move(diskId))
            , Results(std::move(results))
        {}
    };

    struct TEvTransportChanged
        : public TEventLocal<TEvTransportChanged, EvTransportChanged>
    {
        const TActorId ReplyTo;
        const ui64 Cookie;
        const NProto::TError Error;

        TEvTransportChanged(TActorId replyTo, ui64 cookie, NProto::TError error)
            : ReplyTo(replyTo)
            , Cookie(cookie)
            , Error(std::move(error))
        {}
    };
};

////////////////////////////////////////////////////////////////////////////////

// the id is url-encoded, or a '#'/'&' in it would truncate or split the
// Volume query parameter
TString VolumeSearchPath(const TString& diskId)
{
    return "service?action=search&Volume=" + CGIEscapeRet(diskId);
}

// the disk's page on a remote host, under the deployment's hostname scheme
// (bastion, viewer, ...)
TString RemoteVolumeSearchUrl(
    const TString& fqdn,
    const TString& diskId,
    const TDiagnosticsConfig& diagnosticsConfig)
{
    return GetExternalHostUrl(fqdn, EHostService::Nbs, diagnosticsConfig) +
           "blockstore/" + VolumeSearchPath(diskId);
}

TString RemoteCellsUrl(
    const TString& fqdn,
    const TDiagnosticsConfig& diagnosticsConfig)
{
    return GetExternalHostUrl(fqdn, EHostService::Nbs, diagnosticsConfig) +
           "blockstore/cells";
}

void RenderLink(IOutputStream& out, const TString& url, const TString& text)
{
    out << "<a href='" << EncodeHtmlPcdata(url)
        << "' target='_blank' rel='noopener'>" << EncodeHtmlPcdata(text)
        << "</a>";
}

// a few rules bootstrap does not have; everything else is its classes, and
// folding is plain <details>, so the page needs no script of its own
constexpr TStringBuf PageStyle =
    "<style>"
    ".container:has(> .cells-page) > h2:first-child{display:none}"
    ".cells-page summary{cursor:pointer}"
    ".cells-page .stat{font-size:24px}"
    ".cells-page .panel>table{margin-bottom:0}"
    "</style>";

void RenderLabel(IOutputStream& out, TStringBuf kind, const TString& text)
{
    out << "<span class='label label-" << kind << "'>"
        << EncodeHtmlPcdata(text) << "</span>";
}

void RenderSearchPanel(
    IOutputStream& out,
    const TString& diskId,
    const TString& resultHtml)
{
    out << "<div class='panel panel-default'>"
        << "<div class='panel-heading'>"
        << "<h3 class='panel-title'>Search volume</h3></div>"
        << "<div class='panel-body'>"
        << "<form method='GET' class='form-inline'>"
        << "<div class='input-group'>"
        << "<span class='input-group-addon'>Volume</span>"
        << "<input type='text' class='form-control' name='Volume' value='"
        << EncodeHtmlPcdata(diskId) << "'/>"
        << "<span class='input-group-btn'>"
        << "<button class='btn btn-primary' type='submit'>Search</button>"
        << "</span></div>"
        << "<input type='hidden' name='action' value='search'/>"
        << "</form>" << resultHtml << "</div></div>";
}

TString RenderSearchResultTable(
    const TVector<TCellDescribeResult>& results,
    const TDiagnosticsConfig& diagnosticsConfig,
    const TString& localCellId,
    const TString& diskId)
{
    TStringStream out;
    HTML(out) {
        TAG(TH4) { out << "Search result for " << EncodeHtmlPcdata(diskId); }
        TABLE_CLASS("table table-bordered") {
            TABLEHEAD() {
                TABLER() {
                    TABLEH() { out << "Cell"; }
                    TABLEH() { out << "Volume"; }
                    TABLEH() { out << "Responding host"; }
                    TABLEH() { out << "Tablet host"; }
                    TABLEH() { out << "Status"; }
                }
            }
            TABLEBODY() {
                for (const auto& result: results) {
                    TABLER() {
                        TABLED() {
                            if (result.CellId) {
                                out << EncodeHtmlPcdata(*result.CellId);
                            } else {
                                out << "local ("
                                    << EncodeHtmlPcdata(localCellId) << ")";
                            }
                        }
                        TABLED() {
                            if (result.Status == ECellDescribeStatus::Found) {
                                // the local disk is on this same node: linked
                                // relative to /blockstore/cells so the Viewer
                                // node prefix is preserved
                                RenderLink(
                                    out,
                                    result.CellId
                                        ? RemoteVolumeSearchUrl(
                                              result.Fqdn,
                                              diskId,
                                              diagnosticsConfig)
                                        : VolumeSearchPath(diskId),
                                    diskId);
                            }
                        }
                        TABLED() {
                            if (result.Fqdn) {
                                RenderLink(
                                    out,
                                    result.CellId
                                        ? RemoteCellsUrl(
                                              result.Fqdn,
                                              diagnosticsConfig)
                                        : "cells",
                                    result.Fqdn);
                            }
                        }
                        TABLED() {
                            if (result.TabletHost) {
                                RenderLink(
                                    out,
                                    RemoteCellsUrl(
                                        result.TabletHost,
                                        diagnosticsConfig),
                                    result.TabletHost);
                            } else if (HasError(result.TabletHostError)) {
                                const auto code =
                                    result.TabletHostError.GetCode();
                                RenderLabel(
                                    out,
                                    "warning",
                                    code == E_TIMEOUT ||
                                            code == E_GRPC_DEADLINE_EXCEEDED
                                        ? "timeout"
                                        : "unavailable");
                            }
                        }
                        TABLED() {
                            switch (result.Status) {
                                case ECellDescribeStatus::Found:
                                    RenderLabel(out, "success", "found");
                                    break;
                                case ECellDescribeStatus::MigrationDestination:
                                    RenderLabel(out, "info", "migration copy");
                                    break;
                                case ECellDescribeStatus::NotFound:
                                    RenderLabel(out, "default", "not found");
                                    break;
                                case ECellDescribeStatus::Unavailable:
                                    RenderLabel(out, "warning", "unavailable");
                                    break;
                                case ECellDescribeStatus::Failed:
                                    RenderLabel(out, "danger", "failed");
                                    out << " "
                                        << EncodeHtmlPcdata(
                                               FormatError(result.Error));
                                    break;
                            }
                        }
                    }
                }
            }
        }
    }
    return out.Str();
}

void RenderStat(IOutputStream& out, size_t value, TStringBuf caption)
{
    out << "<div class='col-sm-3'><div class='well well-sm'>"
        << "<div class='stat'>" << value << "</div>"
        << "<small class='text-muted'>" << caption << "</small>"
        << "</div></div>";
}

// cells need no tile: each one's panel heading below is its summary
void RenderSummary(IOutputStream& out, const TCellsSnapshot& snapshot)
{
    THashSet<TString> outboundHosts;
    THashSet<TString> outboundDisks;
    for (const auto& mount: snapshot.Mounts) {
        if (mount.Host) {
            outboundHosts.insert(mount.Host);
        }
        outboundDisks.insert(mount.DiskId);
    }

    THashSet<TString> inboundClients;
    THashSet<TString> inboundDisks;
    for (const auto& row: snapshot.InboundActivity) {
        if (row.ClientId) {
            inboundClients.insert(row.ClientId);
        }
        inboundDisks.insert(row.DiskId);
    }

    out << "<div class='row'>";
    RenderStat(out, outboundHosts.size(), "outbound hosts");
    RenderStat(out, outboundDisks.size(), "outbound disks");
    RenderStat(out, inboundClients.size(), "inbound clients");
    RenderStat(out, inboundDisks.size(), "inbound disks");
    out << "</div>";
}

TString DescribeTransport(
    NProto::ECellDataTransport transport,
    bool grpcDataFallbackEnabled)
{
    switch (transport) {
        case NProto::CELL_DATA_TRANSPORT_GRPC:
            return "grpc";
        case NProto::CELL_DATA_TRANSPORT_RDMA:
            return grpcDataFallbackEnabled ? "rdma + grpc fallback" : "rdma";
        case NProto::CELL_DATA_TRANSPORT_ICV2:
            return grpcDataFallbackEnabled ? "icv2 + grpc fallback" : "icv2";
        default:
            return "unknown";
    }
}

TString FormatPort(ui32 port)
{
    return port ? ToString(port) : TString("&mdash;");
}

void RenderCell(
    IOutputStream& out,
    const TString& cellId,
    const TCellConfig& cellConfig,
    const TVector<TCellHostStatus>& statuses)
{
    const auto alive = static_cast<ui32>(CountIf(
        statuses,
        [](const auto& s) { return s.Liveness == EHostLiveness::Alive; }));
    const auto dead = static_cast<ui32>(CountIf(
        statuses,
        [](const auto& s) { return s.Liveness == EHostLiveness::Dead; }));
    const auto total = static_cast<ui32>(statuses.size());
    const auto unknown = total - alive - dead;

    // only the warm hosts are pinged, so most of a cell is never asked;
    // healthy means nothing has been found dead
    TStringBuf health = "warning";
    if (!total) {
        health = "default";
    } else if (dead == total) {
        health = "danger";
    } else if (!dead) {
        health = "success";
    }

    // a healthy cell folds away: its heading already says all there is
    out << "<details class='panel panel-" << health << "'"
        << (health == "success" ? "" : " open") << ">"
        << "<summary class='panel-heading'><strong>"
        << EncodeHtmlPcdata(cellId) << "</strong> ";
    // a host can override it, see the hosts' own column
    RenderLabel(
        out,
        "default",
        "default: " + DescribeTransport(
                          cellConfig.GetTransport(),
                          cellConfig.GetGrpcDataFallbackEnabled()));
    out << " ";
    TStringBuilder label;
    if (dead) {
        label << dead << " down";
    }
    if (alive) {
        label << (label.empty() ? "" : ", ") << alive << " alive";
    }
    if (unknown) {
        label << (label.empty() ? "" : ", ") << unknown << " not probed";
    }
    RenderLabel(out, health, label);
    out << "</summary>";

    HTML(out) {
        TABLE_CLASS("table table-striped table-condensed") {
            TABLEHEAD() {
                TABLER() {
                    TABLEH() { out << "Host"; }
                    TABLEH() { out << "State"; }
                    TABLEH() { out << "Connections"; }
                    TABLEH() { out << "Transport"; }
                    TABLEH() { out << "gRPC"; }
                    TABLEH() { out << "Secure gRPC"; }
                    TABLEH() { out << "RDMA"; }
                    TABLEH() { out << "IC V2"; }
                }
            }
            TABLEBODY() {
                for (const auto& status: statuses) {
                    // a host found by discovery takes the cell's ports
                    NProto::TCellHostConfig proto;
                    proto.SetFqdn(status.Fqdn);
                    const auto* known =
                        cellConfig.GetHosts().FindPtr(status.Fqdn);
                    const auto host =
                        known ? *known : TCellHostConfig(proto, cellConfig);

                    TABLER() {
                        TABLED() { out << EncodeHtmlPcdata(status.Fqdn); }
                        TABLED() {
                            switch (status.Liveness) {
                                case EHostLiveness::Dead:
                                    RenderLabel(out, "danger", "down");
                                    break;
                                case EHostLiveness::Alive:
                                    RenderLabel(out, "success", "alive");
                                    break;
                                case EHostLiveness::Unknown:
                                    RenderLabel(out, "default", "not probed");
                                    break;
                            }
                            if (status.Warm) {
                                out << " ";
                                RenderLabel(out, "info", "warm");
                            }
                        }
                        TABLED() {
                            out << "<span class='badge'>"
                                << status.Connections << "</span>";
                        }
                        TABLED() {
                            out << DescribeTransport(
                                host.GetTransport(),
                                host.GetGrpcDataFallbackEnabled());
                        }
                        TABLED() { out << FormatPort(host.GetGrpcPort()); }
                        TABLED() {
                            out << FormatPort(host.GetSecureGrpcPort());
                        }
                        TABLED() { out << FormatPort(host.GetRdmaPort()); }
                        TABLED() {
                            out << FormatPort(host.GetIcV2Port());
                        }
                    }
                }
            }
        }
    }
    out << "</details>";
}

void RenderCells(
    IOutputStream& out,
    const TCellsConfig& config,
    const THashMap<TString, TVector<TCellHostStatus>>& hostStatuses)
{
    HTML(out) {
        TAG(TH3) { out << "Neighbor cells"; }
    }

    TVector<TString> cellIds;
    for (const auto& [cellId, cellConfig]: config.GetCells()) {
        Y_UNUSED(cellConfig);
        cellIds.push_back(cellId);
    }
    Sort(cellIds);

    const TVector<TCellHostStatus> none;
    for (const auto& cellId: cellIds) {
        const auto* statuses = hostStatuses.FindPtr(cellId);
        RenderCell(
            out,
            cellId,
            *config.GetCells().at(cellId),
            statuses ? *statuses : none);
    }
}

TStringBuf TransportLabelKind(const TString& transport)
{
    if (transport == "rdma" || transport == "icv2") {
        return "success";
    }
    if (transport == "grpc fallback") {
        return "warning";
    }
    return "default";
}

void RenderTransportControl(IOutputStream& out, const TCellMountStatus& mount)
{
    out << "<form method='post' action='cells' class='form-inline'>"
        << "<input type='hidden' name='action' value='switchTransport'>"
        << "<input type='hidden' name='ConnectionId' value='"
        << EncodeHtmlPcdata(mount.ConnectionId) << "'>"
        << "<select name='Transport' class='form-control input-sm'>";
    constexpr std::array transports = {
        NProto::CELL_DATA_TRANSPORT_GRPC,
        NProto::CELL_DATA_TRANSPORT_RDMA,
        NProto::CELL_DATA_TRANSPORT_ICV2};
    constexpr std::array names = {"gRPC", "RDMA", "IC V2"};
    for (size_t i = 0; i < transports.size(); ++i) {
        out << "<option value='"
            << NProto::ECellDataTransport_Name(transports[i]) << "'";
        if (mount.SelectedTransport == transports[i]) {
            out << " selected";
        }
        if (UsesEndpointHandler(transports[i]) &&
            !mount.GrpcDataFallbackEnabled)
        {
            out << " disabled title='Requires gRPC data fallback'";
        }
        out << ">" << names[i] << "</option>";
    }
    out << "</select> <button type='submit' class='btn btn-default btn-sm'>"
        << "Apply</button></form>";
}

void RenderIcV2Channel(
    IOutputStream& out,
    const NCloud::NIcV2::TPeerStatus& channel)
{
    using NCloud::NIcV2::EPeerState;
    switch (channel.State) {
        case EPeerState::Idle:
            RenderLabel(out, "default", "idle");
            break;
        case EPeerState::Connecting:
            RenderLabel(out, "default", "connecting");
            break;
        case EPeerState::Connected:
            RenderLabel(out, "success", "connected");
            break;
        case EPeerState::Disconnected:
            RenderLabel(out, "warning", "disconnected");
            break;
    }
    out << " <small>attempts: " << channel.ConnectionAttempts
        << ", failures: " << channel.ConnectionFailures << "</small>";
}

void RenderMounts(
    IOutputStream& out,
    const TVector<TCellMountStatus>& mounts,
    const TDiagnosticsConfig& diagnosticsConfig)
{
    out << "<h3>Intercell mounts <small>disks this node serves through other "
           "cells</small></h3>";
    if (mounts.empty()) {
        out << "<p class='text-muted'>None.</p>";
        return;
    }

    HTML(out) {
        TABLE_SORTABLE_CLASS("table table-striped table-condensed") {
            TABLEHEAD() {
                TABLER() {
                    TABLEH() { out << "Disk"; }
                    TABLEH() { out << "Client"; }
                    TABLEH() { out << "Cell"; }
                    TABLEH() { out << "Host"; }
                    TABLEH() { out << "Transport"; }
                    TABLEH() { out << "IC V2 channel"; }
                    TABLEH() { out << "I/O (current transport)"; }
                    TABLEH() { out << "Tablet"; }
                }
            }
            TABLEBODY() {
                for (const auto& mount: mounts) {
                    const auto hostUrl =
                        RemoteCellsUrl(mount.Host, diagnosticsConfig);
                    TABLER() {
                        TABLED() {
                            RenderLink(
                                out,
                                RemoteVolumeSearchUrl(
                                    mount.Host,
                                    mount.DiskId,
                                    diagnosticsConfig),
                                mount.DiskId);
                        }
                        TABLED() { out << EncodeHtmlPcdata(mount.ClientId); }
                        TABLED() { out << EncodeHtmlPcdata(mount.CellId); }
                        TABLED() { RenderLink(out, hostUrl, mount.Host); }
                        TABLED() {
                            RenderLabel(
                                out,
                                TransportLabelKind(mount.DataTransport),
                                mount.DataTransport);
                            RenderTransportControl(out, mount);
                        }
                        TABLED() {
                            if (mount.IcV2Channel) {
                                RenderIcV2Channel(out, *mount.IcV2Channel);
                            } else if (
                                mount.SelectedTransport ==
                                NProto::CELL_DATA_TRANSPORT_ICV2)
                            {
                                RenderLabel(
                                    out,
                                    "warning",
                                    "endpoint not created");
                            }
                        }
                        TABLED() {
                            const auto& [read, write, zero] = mount.Io;
                            out << "R: " << read.SuccessCount << "/"
                                << read.ErrorCount
                                << "<br>W: " << write.SuccessCount << "/"
                                << write.ErrorCount
                                << "<br>Z: " << zero.SuccessCount << "/"
                                << zero.ErrorCount;
                        }
                        TABLED() {
                            // empty when the cell is older than the field
                            if (mount.TabletHost == mount.Host) {
                                RenderLink(out, hostUrl, "same host");
                            } else if (mount.TabletHost) {
                                RenderLink(
                                    out,
                                    RemoteCellsUrl(
                                        mount.TabletHost,
                                        diagnosticsConfig),
                                    mount.TabletHost);
                                out << " ";
                                RenderLabel(out, "warning", "elsewhere");
                            }
                        }
                    }
                }
            }
        }
    }
}

TString FormatAgo(TDuration age)
{
    if (age < TDuration::Minutes(1)) {
        return TStringBuilder() << age.Seconds() << " s ago";
    }
    return TStringBuilder() << age.Minutes() << " min ago";
}

void RenderInbound(
    IOutputStream& out,
    const TVector<TCellInboundActivity::TRow>& rows,
    TInstant now)
{
    out << "<h3>Inbound <small>other cells mounting disks here, last "
        << TCellInboundActivity::Ttl.Minutes() << " min</small></h3>";
    if (rows.empty()) {
        out << "<p class='text-muted'>None.</p>";
        return;
    }

    HTML(out) {
        TABLE_SORTABLE_CLASS("table table-striped table-condensed") {
            TABLEHEAD() {
                TABLER() {
                    TABLEH() { out << "Peer"; }
                    TABLEH() { out << "Disk"; }
                    TABLEH() { out << "Client"; }
                    TABLEH() { out << "Last mount"; }
                    TABLEH() { out << "I/O requests"; }
                }
            }
            TABLEBODY() {
                for (const auto& row: rows) {
                    TABLER() {
                        TABLED() { out << EncodeHtmlPcdata(row.Peer); }
                        TABLED() {
                            RenderLink(
                                out,
                                VolumeSearchPath(row.DiskId),
                                row.DiskId);
                        }
                        TABLED() { out << EncodeHtmlPcdata(row.ClientId); }
                        TABLED() { out << FormatAgo(now - row.LastSeen); }
                        TABLED() {
                            out << "R: " << row.ReadRequests
                                << "<br>W: " << row.WriteRequests
                                << "<br>Z: " << row.ZeroRequests;
                        }
                    }
                }
            }
        }
    }
}

void RenderConfig(IOutputStream& out, const TCellsConfig& config)
{
    out << "<details class='panel panel-default'>"
        << "<summary class='panel-heading'><strong>Cells config</strong> "
        << "<span class='text-muted'>raw</span></summary>"
        << "<div class='panel-body'>";
    config.DumpHtml(out);
    for (const auto& [cellId, cellConfig]: config.GetCells()) {
        out << "<h4>" << EncodeHtmlPcdata(cellId) << "</h4>";
        cellConfig->DumpHtml(out);
    }
    out << "</div></details>";
}

////////////////////////////////////////////////////////////////////////////////

// The /blockstore/cells page. Renders the manager's snapshot on a plain open;
// delegates a disk search to the manager's SearchVolume and renders the result
// once its future completes, so the mon thread never waits on RPCs.
class TCellsMonActor final
    : public TActorBootstrapped<TCellsMonActor>
{
private:
    const ICellManagerPtr CellManager;
    const TDiagnosticsConfigPtr DiagnosticsConfig;

public:
    TCellsMonActor(
            ICellManagerPtr cellManager,
            TDiagnosticsConfigPtr diagnosticsConfig)
        : CellManager(std::move(cellManager))
        , DiagnosticsConfig(std::move(diagnosticsConfig))
    {}

    void Bootstrap(const TActorContext& ctx)
    {
        auto* mon = AppData(ctx)->Mon;
        if (mon) {
            auto* root = mon->RegisterIndexPage("blockstore", "BlockStore");
            mon->RegisterActorPage(
                root, "cells", "Cells", false, ctx.ActorSystem(), SelfId());
        }
        Become(&TThis::StateWork);
    }

    STFUNC(StateWork)
    {
        switch (ev->GetTypeRewrite()) {
            HFunc(NMon::TEvHttpInfo, HandleHttpInfo);
            HFunc(TEvPrivate::TEvSearchCompleted, HandleSearchCompleted);
            HFunc(TEvPrivate::TEvTransportChanged, HandleTransportChanged);
            default:
                break;
        }
    }

private:
    void HandleHttpInfo(
        const NMon::TEvHttpInfo::TPtr& ev,
        const TActorContext& ctx)
    {
        const auto& request = ev->Get()->Request;
        const auto& params = request.GetMethod() == HTTP_METHOD_POST
                                 ? request.GetPostParams()
                                 : request.GetParams();
        if (params.Get("action") == "switchTransport") {
            HandleSwitchTransport(ev, ctx, params);
            return;
        }

        if (const auto diskId = StripString(params.Get("Volume"));
            params.Get("action") == "search" && !diskId.empty())
        {
            StartSearch(ctx, ev->Sender, ev->Cookie, diskId);
            return;
        }

        TStringStream out;
        if (const auto& error = params.Get("TransportError")) {
            out << "<div class='alert alert-danger'>" << EncodeHtmlPcdata(error)
                << "</div>";
        }
        RenderCellsPage(
            out,
            *CellManager->Config,
            CellManager->GetSnapshot(),
            *DiagnosticsConfig);

        ctx.Send(
            ev->Sender,
            new NMon::TEvHttpInfoRes(out.Str()),
            0,
            ev->Cookie);
    }

    void HandleSwitchTransport(
        const NMon::TEvHttpInfo::TPtr& ev,
        const TActorContext& ctx,
        const TCgiParameters& params)
    {
        const auto& request = ev->Get()->Request;
        NProto::ECellDataTransport transport;
        if (request.GetMethod() != HTTP_METHOD_POST ||
            !NProto::ECellDataTransport_Parse(
                params.Get("Transport"),
                &transport) ||
            (transport != NProto::CELL_DATA_TRANSPORT_GRPC &&
             !UsesEndpointHandler(transport)) ||
            params.Get("ConnectionId").empty())
        {
            ReplyTransportChanged(
                ctx,
                ev->Sender,
                ev->Cookie,
                MakeError(
                    E_ARGUMENT,
                    "Expected POST with connection and gRPC/RDMA/IC V2 "
                    "transport"));
            return;
        }
        auto* actorSystem = ctx.ActorSystem();
        const auto self = SelfId();
        CellManager->SwitchDataTransport(params.Get("ConnectionId"), transport)
            .Subscribe(
                [actorSystem, self, replyTo = ev->Sender, cookie = ev->Cookie](
                    const auto& future)
                {
                    actorSystem->Send(
                        self,
                        new TEvPrivate::TEvTransportChanged(
                            replyTo,
                            cookie,
                            future.GetValue()));
                });
    }

    static void ReplyTransportChanged(
        const TActorContext& ctx,
        TActorId replyTo,
        ui64 cookie,
        const NProto::TError& error)
    {
        TStringBuilder location;
        location << "/blockstore/cells";
        if (HasError(error)) {
            location << "?TransportError=" << CGIEscapeRet(FormatError(error));
        }
        // Land on a GET even after an error, so reload does not repeat Apply.
        // Viewer prepends /node/<id> to this root-relative location.
        ctx.Send(
            replyTo,
            new NMon::TEvHttpInfoRes(
                TStringBuilder() << "HTTP/1.1 303 See Other\r\n"
                                 << "Location: " << location << "\r\n"
                                 << "Content-Length: 0\r\n\r\n",
                0,
                NMon::IEvHttpInfoRes::Custom),
            0,
            cookie);
    }

    void HandleTransportChanged(
        const TEvPrivate::TEvTransportChanged::TPtr& ev,
        const TActorContext& ctx)
    {
        const auto& msg = *ev->Get();
        ReplyTransportChanged(ctx, msg.ReplyTo, msg.Cookie, msg.Error);
    }

    void StartSearch(
        const TActorContext& ctx,
        TActorId replyTo,
        ui64 cookie,
        const TString& diskId)
    {
        auto timeout = CellManager->Config->GetDescribeVolumeTimeout();
        if (!timeout || timeout > MonitoringSearchTimeout) {
            timeout = MonitoringSearchTimeout;
        }

        auto future =
            CellManager->SearchVolume(diskId, timeout);

        auto* actorSystem = ctx.ActorSystem();
        const auto self = SelfId();
        future.Subscribe(
            [actorSystem, self, replyTo, cookie, diskId] (const auto& f)
            {
                actorSystem->Send(
                    self,
                    new TEvPrivate::TEvSearchCompleted(
                        replyTo,
                        cookie,
                        diskId,
                        f.GetValue()));
            });
    }

    void HandleSearchCompleted(
        const TEvPrivate::TEvSearchCompleted::TPtr& ev,
        const TActorContext& ctx)
    {
        const auto* msg = ev->Get();

        TStringStream out;
        RenderCellsSearchResult(
            out,
            msg->Results,
            *DiagnosticsConfig,
            CellManager->Config->GetCellId(),
            msg->DiskId);

        ctx.Send(
            msg->ReplyTo,
            new NMon::TEvHttpInfoRes(out.Str()),
            0,
            msg->Cookie);
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void RenderCellsPage(
    IOutputStream& out,
    const TCellsConfig& config,
    const TCellsSnapshot& snapshot,
    const TDiagnosticsConfig& diagnosticsConfig)
{
    out << PageStyle << "<div class='cells-page'>"
        << "<h2><span class='label label-primary'>this node: "
        << EncodeHtmlPcdata(config.GetCellId()) << "</span></h2>";
    RenderSummary(out, snapshot);
    RenderSearchPanel(out, {}, {});
    RenderCells(out, config, snapshot.HostStatuses);
    RenderMounts(out, snapshot.Mounts, diagnosticsConfig);
    RenderInbound(out, snapshot.InboundActivity, snapshot.Taken);
    RenderConfig(out, config);
    out << "</div>";
}

void RenderCellsSearchResult(
    IOutputStream& out,
    const TVector<TCellDescribeResult>& results,
    const TDiagnosticsConfig& diagnosticsConfig,
    const TString& localCellId,
    const TString& diskId)
{
    out << PageStyle << "<div class='cells-page'>";
    RenderSearchPanel(
        out,
        diskId,
        RenderSearchResultTable(
            results,
            diagnosticsConfig,
            localCellId,
            diskId));
    out << "</div>";
}

////////////////////////////////////////////////////////////////////////////////

IActorPtr CreateCellsMonActor(
    ICellManagerPtr cellManager,
    TDiagnosticsConfigPtr diagnosticsConfig)
{
    return std::make_unique<TCellsMonActor>(
        std::move(cellManager),
        std::move(diagnosticsConfig));
}

}   // namespace NCloud::NBlockStore::NCells
