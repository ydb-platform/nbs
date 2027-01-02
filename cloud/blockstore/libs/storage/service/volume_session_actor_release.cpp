#include "volume_session_actor.h"

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;
using namespace NKikimr;

////////////////////////////////////////////////////////////////////////////////

void TVolumeSessionActor::HandleReleaseVolumeToHiveRequest(
    const TEvServicePrivate::TEvReleaseVolumeToHiveRequest::TPtr& ev,
    const TActorContext& ctx)
{
    const auto& diskId = VolumeInfo->DiskId;

    if (!StartVolumeActor) {
        auto response =
            std::make_unique<TEvServicePrivate::TEvReleaseVolumeToHiveResponse>(
                MakeError(
                    S_ALREADY,
                    TStringBuilder()
                        << "Volume " << diskId << " is not running locally"));
        LOG_INFO(
            ctx,
            TBlockStoreComponents::SERVICE,
            "%s %s",
            LogTitle.GetWithTime().c_str(),
            FormatError(response->GetError()).c_str());
        NCloud::Reply(ctx, *ev, std::move(response));
        return;
    }

    if (VolumeInfo->State != TVolumeInfo::STARTED) {
        auto response =
            std::make_unique<TEvServicePrivate::TEvReleaseVolumeToHiveResponse>(
                MakeError(
                    E_INVALID_STATE,
                    TStringBuilder()
                        << "Volume " << diskId << " is not in running state"));
        LOG_INFO(
            ctx,
            TBlockStoreComponents::SERVICE,
            "%s %s",
            LogTitle.GetWithTime().c_str(),
            FormatError(response->GetError()).c_str());
        NCloud::Reply(ctx, *ev, std::move(response));
        return;
    }

    CurrentRequest = RELEASE_TO_HIVE_REQUEST;
    VolumeRequestInfo =
        CreateRequestInfo(ev->Sender, ev->Cookie, ev->Get()->CallContext);

    NCloud::Send<TEvServicePrivate::TEvReleaseVolumeToHiveRequest>(
        ctx,
        StartVolumeActor);
}

void TVolumeSessionActor::HandleReleaseVolumeToHiveResponse(
    const TEvServicePrivate::TEvReleaseVolumeToHiveResponse::TPtr& ev,
    const TActorContext& ctx)
{
    // Only release errors are reported here. Successful release is
    // completed in HandleStartVolumeActorStopped
    if (VolumeRequestInfo && CurrentRequest == RELEASE_TO_HIVE_REQUEST) {
        const auto* msg = ev->Get();

        const auto& error = msg->GetError();
        if (FAILED(error.GetCode())) {
            LOG_ERROR(
                ctx,
                TBlockStoreComponents::SERVICE,
                "%s Failed to release volume to Hive: %s",
                LogTitle.GetWithTime().c_str(),
                FormatError(error).c_str());

            NCloud::Reply(ctx, *VolumeRequestInfo,
                  IEventBasePtr(ev->ReleaseBase().Release()));
            VolumeRequestInfo = {};
            CurrentRequest = NONE;
        }
    }
}

}   // namespace NCloud::NBlockStore::NStorage
