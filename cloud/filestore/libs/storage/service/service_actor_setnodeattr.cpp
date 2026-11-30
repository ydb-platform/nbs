#include "service_actor.h"

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

////////////////////////////////////////////////////////////////////////////////

void TStorageServiceActor::HandleSetNodeAttr(
    const TEvService::TEvSetNodeAttrRequest::TPtr& ev,
    const TActorContext& ctx)
{
    TSessionInfo* session =
        GetAndValidateSession<TEvService::TSetNodeAttrMethod>(ctx, ev);
    if (!session) {
        return;
    }

    auto* msg = ev->Get();
    msg->Record.MutableHeaders()->SetGuestPosixAclEnabled(
        session->FileStore.GetFeatures().GetGuestPosixAclEnabled());

    ForwardRequestToShard<TEvService::TSetNodeAttrMethod>(
        ctx,
        ev,
        false /* forceBehaveAsShard */,
        ev->Get()->Record.GetNodeId(),
        session);
}

}   // namespace NCloud::NFileStore::NStorage
