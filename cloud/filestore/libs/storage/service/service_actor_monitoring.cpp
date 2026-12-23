#include "service_actor.h"

#include <cloud/storage/core/libs/common/format.h>
#include <cloud/storage/core/libs/common/media.h>

#include <library/cpp/monlib/service/pages/templates.h>
#include <library/cpp/resource/resource.h>

#include <util/generic/hash.h>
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

void DumpMainFileStore(
    IOutputStream& out,
    const TLocalFileStore& info,
    size_t shardCount)
{
    HTML(out) {
        TABLER() {
            TABLED() { DumpFsLink(out, info.TabletId, info.FileStoreId); }
            TABLED() {
                DumpFsLink(out, info.TabletId, ToString(info.TabletId));
            }
            TABLED() {
                out << FormatByteSize(
                    info.Config.GetBlocksCount() * info.Config.GetBlockSize());
            }
            TABLED() {
                out << MediaKindToString(info.Config.GetStorageMediaKind());
            }
            TABLED() { out << shardCount; }
        }
    }
}

void DumpNotLocalMainFileStore(
    IOutputStream& out,
    const TString& fileSystemId,
    const NProtoPrivate::TFileSystemConfig& shardConfig,
    size_t shardCount)
{
    HTML(out) {
        TABLER_CLASS("local-main-missing") {
            TABLED() {
                out << "<a href='?action=search&Filesystem=" << fileSystemId
                    << "'>" << fileSystemId << "</a>";
            }
            TABLED() { out << "main tablet is not local"; }
            TABLED() {
                out << FormatByteSize(
                    shardConfig.GetBlocksCount() * shardConfig.GetBlockSize());
            }
            TABLED() {
                out << MediaKindToString(shardConfig.GetStorageMediaKind());
            }
            TABLED() { out << shardCount; }
        }
    }
}

// Sorter keeps rows of class tablesorter-childRow under their main row.
// Page script collapses row by its cell blocks.
void DumpShard(IOutputStream& out, const TLocalFileStore& info)
{
    const TStringBuf cellBegin = "<td><div class='local-filestore-cell'>";
    const TStringBuf cellEnd = "</div></td>";

    out << "<tr class='tablesorter-childRow'>";
    out << cellBegin;
    DumpFsLink(out, info.TabletId, info.FileStoreId);
    out << cellEnd;
    out << cellBegin;
    DumpFsLink(out, info.TabletId, ToString(info.TabletId));
    out << cellEnd;
    out << cellBegin
        << FormatByteSize(
            info.Config.GetBlocksCount() * info.Config.GetBlockSize())
        << cellEnd;
    out << cellBegin
        << MediaKindToString(info.Config.GetStorageMediaKind())
        << cellEnd;
    out << "<td></td></tr>";
}

void BuildLocalFileStoresToggle(IOutputStream& out)
{
    // Without page resources table stays plain, with all rows shown.
    TString css;
    TString js;
    if (!NResource::FindExact("css/local-filestores.css", &css) ||
        !NResource::FindExact("js/local-filestores.js", &js))
    {
        return;
    }

    out << "<style>" << css << "</style>\n"
        << "<script>" << js << "</script>\n"
        << "<p><button type='button' class='btn btn-default btn-sm'"
        << " onclick='toggleAllLocalFileStores()'>Expand / collapse all</button>"
        << "</p>\n";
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
    BuildLocalFileStoresToggle(out);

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

            const auto& fileStores = State->GetLocalFileStores();

            // Main filesystem id -> ids of its local shards.
            THashMap<TString, TVector<TString>> shardIds;
            for (const auto& [id, info]: fileStores) {
                auto& ids = shardIds[info.MainFileSystemId];
                if (id != info.MainFileSystemId) {
                    ids.push_back(id);
                }
            }

            for (const auto& [mainFileSystemId, ids]: shardIds) {
                const auto main = fileStores.find(mainFileSystemId);
                if (main != fileStores.end()) {
                    DumpMainFileStore(out, main->second, ids.size());
                } else {
                    DumpNotLocalMainFileStore(
                        out,
                        mainFileSystemId,
                        fileStores.at(ids.front()).Config,
                        ids.size());
                }

                for (const auto& id: ids) {
                    DumpShard(out, fileStores.at(id));
                }
            }
        }
    }
}

}   // namespace NCloud::NFileStore::NStorage
