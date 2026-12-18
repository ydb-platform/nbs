#include "service_actor.h"

#include <cloud/storage/core/libs/common/format.h>
#include <cloud/storage/core/libs/common/media.h>

#include <library/cpp/monlib/service/pages/templates.h>
#include <library/cpp/resource/resource.h>

#include <util/generic/algorithm.h>
#include <util/generic/vector.h>
#include <util/stream/str.h>
#include <util/string/cast.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

namespace {

////////////////////////////////////////////////////////////////////////////////

void BuildSearchButton(IOutputStream& out)
{
    out <<
        "<form method=\"GET\" id=\"fsSearch\" name=\"fsSearch\">\n"
        "Filesystem: <input type=\"text\" id=\"Filesystem\" name=\"Filesystem\"/>\n"
        "<input class=\"btn btn-primary\" type=\"submit\" value=\"Search\"/>\n"
        "<input type='hidden' name='action' value='search'/>"
        "</form>\n";
}

////////////////////////////////////////////////////////////////////////////////

void DumpFsLink(IOutputStream& out, const ui64 tabletId, const TString& fsId)
{
    out << "<a href='../tablets?TabletID=" << tabletId << "'>"
        << fsId << "</a>";
}

////////////////////////////////////////////////////////////////////////////////

TString FormatSize(const TLocalFileStore& info)
{
    return FormatByteSize(
        info.Config.GetBlocksCount() * info.Config.GetBlockSize());
}

TString FormatMediaKind(const TLocalFileStore& info)
{
    return MediaKindToString(
        static_cast<NProto::EStorageMediaKind>(info.Config.GetStorageMediaKind()));
}

// Arrow at main filesystem row with collapsed shard rows.
void DumpLocalShardsMark(IOutputStream& out)
{
    out << " <span class='local-shards-mark'>&#x25B8;</span>";
}

TVector<TString> GetSortedShardIds(
    const TString& mainFileSystemId,
    const TLocalFileStoreGroup& group)
{
    TVector<TString> shardIds;
    for (const auto& [id, _]: group) {
        if (id != mainFileSystemId) {
            shardIds.push_back(id);
        }
    }
    Sort(shardIds);
    return shardIds;
}

// Collapsed row stays in page text, so browser search finds it.
void DumpLocalShardRow(IOutputStream& out, const TLocalFileStore& info)
{
    const TStringBuf cellBegin =
        "<td><div class='local-shard-cell' hidden='until-found'>";
    const TStringBuf cellEnd = "</div></td>";

    // Sorter keeps rows of this class under their main row.
    out << "<tr class='tablesorter-childRow local-shard-collapsed'>";
    out << cellBegin;
    DumpFsLink(out, info.TabletId, info.FileStoreId);
    out << cellEnd;
    out << cellBegin;
    DumpFsLink(out, info.TabletId, ToString(info.TabletId));
    out << cellEnd;
    out << cellBegin << FormatSize(info) << cellEnd;
    out << cellBegin << FormatMediaKind(info) << cellEnd;
    out << "<td></td>";
    out << "</tr>";
}

void BuildLocalShardsToggle(IOutputStream& out)
{
    out << "<style>" << NResource::Find("css/local-filestores.css")
        << "</style>\n"
        << "<script>" << NResource::Find("js/local-filestores.js")
        << "</script>\n"
        << "<p><button type='button' class='btn btn-default btn-sm'"
        << " onclick='toggleAllLocalShards(this)'>Expand all</button></p>\n";
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void TStorageServiceActor::HandleHttpInfo(
    const NMon::TEvHttpInfo::TPtr& ev,
    const TActorContext& ctx)
{
    const auto& request = ev->Get()->Request;
    TString uri{request.GetUri()};
    LOG_DEBUG(ctx, TFileStoreComponents::SERVICE,
        "HTTP request: %s", uri.c_str());

    const auto& params = (request.GetMethod() != HTTP_METHOD_POST) ?
        request.GetParams() : request.GetPostParams();

    const auto& filesystemId = params.Get("Filesystem");
    const auto& action = params.Get("action");

    if (filesystemId && (action == "search")) {
        HandleHttpInfo_Search(ev, filesystemId, ctx);
        return;
    }

    TStringStream out;
    if (State) {
        HTML(out) {
            TAG(TH3) { out << "Search Filesystem by id"; }
            BuildSearchButton(out);

            TAG(TH3) { out << "Local Sessions"; }
            RenderSessions(out);

            TAG(TH3) { out << "Local Filesystems"; }
            RenderLocalFileStores(out);

            TAG(TH3) { out << "Config"; }
            StorageConfig->DumpHtml(out);
        }
    } else {
        out << "State not ready yet" << Endl;
    }

    NCloud::Reply(
        ctx,
        *ev,
        std::make_unique<NMon::TEvHttpInfoRes>(out.Str()));
}

void TStorageServiceActor::RenderSessions(IOutputStream& out)
{
    HTML(out) {
        TABLE_SORTABLE_CLASS("table table-bordered") {
            TABLEHEAD() {
                TABLER() {
                    TABLEH() { out << "ClientId"; }
                    TABLEH() { out << "FileSystemId"; }
                    TABLEH() { out << "SessionId"; }
                }
            }

            State->VisitSessions([&] (const TSessionInfo& session) {
                TABLER() {
                    TABLED() { out << session.ClientId; }
                    TABLED() {
                        DumpFsLink(
                            out,
                            session.TabletId,
                            session.FileStore.GetFileSystemId()
                        );
                    }
                    TABLED() { out << session.SessionId; }
                }
            });
        }
    }
}

void TStorageServiceActor::RenderLocalFileStores(IOutputStream& out)
{
    BuildLocalShardsToggle(out);

    HTML(out) {
        TABLE_SORTABLE_CLASS("table table-bordered local-filestores") {
            TABLEHEAD() {
                TABLER() {
                    TABLEH() { out << "FileStore"; }
                    TABLEH() { out << "Tablet"; }
                    TABLEH() { out << "Size"; }
                    TABLEH() { out << "Media kind"; }
                    TABLEH() { out << "Local shards"; }
                }
            }

            for (const auto& [mainFileSystemId, group]:
                State->GetLocalFileStores())
            {
                const auto shardIds =
                    GetSortedShardIds(mainFileSystemId, group);

                if (shardIds) {
                    out << "<tr style='cursor: pointer'"
                        << " onclick='toggleLocalShards(this)'>";
                } else {
                    out << "<tr>";
                }

                const auto main = group.find(mainFileSystemId);
                if (main != group.end()) {
                    const auto& info = main->second;
                    TABLED() {
                        DumpFsLink(out, info.TabletId, info.FileStoreId);
                        if (shardIds) {
                            DumpLocalShardsMark(out);
                        }
                    }
                    TABLED() {
                        DumpFsLink(
                            out,
                            info.TabletId,
                            ToString(info.TabletId));
                    }
                    TABLED() { out << FormatSize(info); }
                    TABLED() { out << FormatMediaKind(info); }
                } else {
                    TABLED() {
                        out << mainFileSystemId;
                        DumpLocalShardsMark(out);
                    }
                    TABLED() { out << "main tablet is not local"; }
                    TABLED() {}
                    TABLED() {}
                }
                TABLED() { out << shardIds.size(); }
                out << "</tr>";

                for (const auto& id: shardIds) {
                    DumpLocalShardRow(out, group.at(id));
                }
            }
        }
    }
}

}   // namespace NCloud::NFileStore::NStorage
