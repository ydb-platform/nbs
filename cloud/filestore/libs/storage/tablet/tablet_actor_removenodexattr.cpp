#include "tablet_actor.h"

#include "helpers.h"

#include <cloud/filestore/libs/storage/tablet/model/xattr_acl_helpers.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

using namespace NKikimr;
using namespace NKikimr::NTabletFlatExecutor;

namespace {

////////////////////////////////////////////////////////////////////////////////

NProto::TError ValidateRequest(const NProto::TRemoveNodeXAttrRequest& request)
{
    if (request.GetNodeId() == InvalidNodeId) {
        return ErrorInvalidArgument();
    }

    if (auto error = ValidateXAttrName(request.GetName()); HasError(error)) {
        return error;
    }

    return {};
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleRemoveNodeXAttr(
    const TEvService::TEvRemoveNodeXAttrRequest::TPtr& ev,
    const TActorContext& ctx)
{
    const bool accepted = AcceptRequest<TEvService::TRemoveNodeXAttrMethod>(
        ev,
        ctx,
        ValidateRequest);
    if (!accepted) {
        return;
    }

    auto* msg = ev->Get();
    auto requestInfo = CreateRequestInfo(
        ev->Sender,
        ev->Cookie,
        msg->CallContext);
    requestInfo->StartedTs = ctx.Now();

    AddInFlightRequest<TEvService::TRemoveNodeXAttrMethod>(*requestInfo);

    ExecuteTx<TRemoveNodeXAttr>(
        ctx,
        std::move(requestInfo),
        msg->Record);
}

////////////////////////////////////////////////////////////////////////////////

bool TIndexTabletActor::PrepareTx_RemoveNodeXAttr(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TRemoveNodeXAttr& args)
{
    Y_UNUSED(ctx);

    FILESTORE_VALIDATE_TX_SESSION(RemoveNodeXAttr, args);

    auto db = CreateIndexTabletDatabaseProxy(tx.DB, args.NodeUpdates);

    args.CommitId = GetCurrentCommitId();

    // parse path
    if (!ReadNode(*db, args.NodeId, args.CommitId, args.Node)) {
        return false;   // not ready
    }

    if (!args.Node) {
        args.Error = ErrorInvalidTarget(args.NodeId);
        return true;
    }

    // TODO: AccessCheck
    TABLET_VERIFY(args.Node);
    if (!ReadNodeAttr(*db, args.NodeId, args.CommitId, args.Name, args.Attr)) {
        return false;   // not ready
    }

    return true;
}

void TIndexTabletActor::ExecuteTx_RemoveNodeXAttr(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TRemoveNodeXAttr& args)
{
    FILESTORE_VALIDATE_TX_ERROR(RemoveNodeXAttr, args);

    Y_UNUSED(ctx);

    if (!args.Attr) {
        if (!IsPosixAcl(args.Name) ||
            !args.Request.GetHeaders().GetGuestPosixAclEnabled())
        {
            args.Error = ErrorAttributeDoesNotExist(args.Name);
        } else if (args.Node->Attrs.GetType() == NProto::E_LINK_NODE) {
            // Match ext4, where symlinks lack a set_acl callback and Linux
            // returns EOPNOTSUPP even when the POSIX ACL is absent.
            args.Error = MakeError(
                E_FS_NOTSUPP,
                "POSIX ACL removal is unsupported on symlinks");
        }
        return;
    }

    auto db = CreateIndexTabletDatabaseProxy(tx.DB, args.NodeUpdates);

    args.CommitId = GenerateCommitId();
    if (args.CommitId == InvalidCommitId) {
        args.OnCommitIdOverflow();
        return;
    }

    RemoveNodeAttr(
        *db,
        args.FileSystemEvents,
        args.NodeId,
        args.Attr->MinCommitId,
        args.CommitId,
        *args.Attr);

    UpdateNode(
        *db,
        args.FileSystemEvents,
        args.NodeId,
        args.Node->MinCommitId,
        args.CommitId,
        CopyAttrs(args.Node->Attrs, E_CM_CTIME),
        args.Node->Attrs);
}

void TIndexTabletActor::CompleteTx_RemoveNodeXAttr(
    const TActorContext& ctx,
    TTxIndexTablet::TRemoveNodeXAttr& args)
{
    RemoveInFlightRequest(*args.RequestInfo);

    auto response = std::make_unique<TEvService::TEvRemoveNodeXAttrResponse>(
        std::move(args.Error));
    CompleteResponse<TEvService::TRemoveNodeXAttrMethod>(
        response->Record,
        args.RequestInfo->CallContext,
        ctx);

    NCloud::Reply(ctx, *args.RequestInfo, std::move(response));
}

}   // namespace NCloud::NFileStore::NStorage
