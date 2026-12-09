#include "service_ut.h"

#include "service_events_private.h"

#include <cloud/blockstore/config/storage.pb.h>
#include <cloud/blockstore/libs/storage/api/ss_proxy.h>

#include <algorithm>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

////////////////////////////////////////////////////////////////////////////////

namespace {

// Request all local actors, even without clients mounted through ServiceActor.
auto ListLocalVolumeActors(TServiceClient& service)
{
    service.SendRequest(
        MakeStorageServiceId(),
        std::make_unique<TEvServicePrivate::TEvListLocalVolumeActorsRequest>());
    return service.RecvResponse<
        TEvServicePrivate::TEvListLocalVolumeActorsResponse>();
}

}   // namespace

Y_UNIT_TEST_SUITE(TServiceListVolumesTest)
{
    // Verify that actors without clients mounted through ServiceActor appear
    // once across disk IDs, and a replaced actor's unregister preserves its
    // replacement's registration.
    Y_UNIT_TEST(ShouldListRegisteredLocalVolumeActors)
    {
        // Register one actor for two disk IDs without mounting clients.
        TTestEnv env;
        const auto nodeIdx = SetupTestEnv(env);
        auto& runtime = env.GetRuntime();
        TServiceClient service(runtime, nodeIdx);
        TServiceClient oldVolume(runtime, nodeIdx);
        TServiceClient newVolume(runtime, nodeIdx);
        for (const auto& diskId: {"volume", "shadow"}) {
            oldVolume.SendRequest(
                MakeStorageServiceId(),
                std::make_unique<TEvService::TEvRegisterVolume>(
                    diskId, 1, NProto::TVolume{}));
        }
        auto response = ListLocalVolumeActors(service);
        UNIT_ASSERT_VALUES_EQUAL(1, response->Volumes.size());
        UNIT_ASSERT_VALUES_EQUAL(
            oldVolume.GetSender(), response->Volumes[0].VolumeActor);
        UNIT_ASSERT(!response->Volumes[0].HasLocalMountSession);

        // Replace the actor registered for the primary disk and ignore the old
        // actor's delayed unregister for that disk.
        newVolume.SendRequest(
            MakeStorageServiceId(),
            std::make_unique<TEvService::TEvRegisterVolume>(
                "volume", 1, NProto::TVolume{}));
        oldVolume.SendRequest(
            MakeStorageServiceId(),
            std::make_unique<TEvService::TEvUnregisterVolume>("volume"));
        response = ListLocalVolumeActors(service);
        UNIT_ASSERT_VALUES_EQUAL(2, response->Volumes.size());

        // Unregister the old actor's shadow disk; retain the new primary actor.
        oldVolume.SendRequest(
            MakeStorageServiceId(),
            std::make_unique<TEvService::TEvUnregisterVolume>("shadow"));
        response = ListLocalVolumeActors(service);
        UNIT_ASSERT_VALUES_EQUAL(1, response->Volumes.size());
        UNIT_ASSERT_VALUES_EQUAL(
            newVolume.GetSender(), response->Volumes[0].VolumeActor);

        // Remove the last registration and exclude the actor from the list.
        newVolume.SendRequest(
            MakeStorageServiceId(),
            std::make_unique<TEvService::TEvUnregisterVolume>("volume"));
        UNIT_ASSERT(ListLocalVolumeActors(service)->Volumes.empty());
    }

    // Verify that an actor with clients mounted through ServiceActor keeps
    // HasLocalMountSession when another disk alias has no mounted clients.
    Y_UNIT_TEST(ShouldReportLocalMountSessionForRegisteredActor)
    {
        // Mount through ServiceActor and check the reported client mount state.
        TTestEnv env;
        const auto nodeIdx = SetupTestEnv(env);
        auto& runtime = env.GetRuntime();
        TServiceClient service(runtime, nodeIdx);
        service.CreateVolume();
        service.MountVolume();
        auto response = ListLocalVolumeActors(service);
        UNIT_ASSERT_VALUES_EQUAL(1, response->Volumes.size());
        UNIT_ASSERT(response->Volumes[0].HasLocalMountSession);
        const auto actorId = response->Volumes[0].VolumeActor;

        // Register another disk ID for the actor without mounting clients.
        runtime.Send(
            new IEventHandle(
                MakeStorageServiceId(), actorId,
                new TEvService::TEvRegisterVolume(
                    "shadow", 1, NProto::TVolume{})),
            nodeIdx);
        response = ListLocalVolumeActors(service);
        UNIT_ASSERT_VALUES_EQUAL(1, response->Volumes.size());
        UNIT_ASSERT_VALUES_EQUAL(actorId, response->Volumes[0].VolumeActor);
        UNIT_ASSERT(response->Volumes[0].HasLocalMountSession);
    }

    Y_UNIT_TEST(ShouldListVolumes)
    {
        TTestEnv env;
        ui32 nodeIdx = SetupTestEnv(env);

        TVector<TString> expected = {"volume1", "volume2", "volume3", "volume4"};

        TServiceClient service(env.GetRuntime(), nodeIdx);

        for (const auto& diskId : expected) {
            service.CreateVolume(diskId);
        }

        auto response = service.ListVolumes();
        const auto& volumesProto = response->Record.GetVolumes();

        TVector<TString> volumes;
        Copy(volumesProto.begin(), volumesProto.end(), std::back_inserter(volumes));
        Sort(volumes);

        UNIT_ASSERT_VALUES_EQUAL(volumes, expected);
    }

    Y_UNIT_TEST(ShouldListVolumesBoundedConcurrency)
    {
        constexpr ui32 concurrency = 4;

        TTestEnv env;
        ui32 nodeIdx = SetupTestEnv(env);

        auto& runtime = env.GetRuntime();
        TServiceClient service(runtime, nodeIdx);

        for (int i = 0; i < 20; ++i) {
            service.CreateVolume("vol-seq-" + ToString(i));
        }

        size_t inFlight = 0;
        size_t maxInFlight = 0;

        runtime.SetObserverFunc(
            [&inFlight, &maxInFlight](TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvSSProxy::EvDescribeSchemeRequest:
                        maxInFlight = Max(maxInFlight, ++inFlight);
                        break;
                    case TEvSSProxy::EvDescribeSchemeResponse:
                        inFlight -= (inFlight > 0);
                        break;
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        auto request = service.CreateListVolumesRequest();
        request->Record.SetMaxConcurrency(concurrency);
        service.SendRequest(MakeStorageServiceId(), std::move(request));
        auto response = service.RecvListVolumesResponse();

        UNIT_ASSERT_C(
            SUCCEEDED(response->GetStatus()),
            response->GetErrorReason());
        UNIT_ASSERT_C(
            maxInFlight <= concurrency,
            TStringBuilder() << "maxInFlight=" << maxInFlight
                             << " exceeds MaxConcurrency=" << concurrency);
    }

    Y_UNIT_TEST(ShouldFailListVolumesIfDescribeSchemeFails)
    {
        TTestEnv env;
        ui32 nodeIdx = SetupTestEnv(env);

        auto& runtime = env.GetRuntime();

        TServiceClient service(runtime, nodeIdx);
        service.CreateVolume("volume1");
        service.CreateVolume("volume2");

        auto error = MakeError(E_ARGUMENT, "Error");

        runtime.SetObserverFunc( [nodeIdx, error, &runtime] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvSSProxy::EvDescribeSchemeRequest: {
                        auto response = std::make_unique<TEvSSProxy::TEvDescribeSchemeResponse>(
                            error);
                        runtime.Send(
                            new IEventHandle(
                                event->Sender,
                                event->Recipient,
                                response.release(),
                                0, // flags
                                event->Cookie),
                            nodeIdx);
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        service.SendListVolumesRequest();
        auto response = service.RecvListVolumesResponse();
        UNIT_ASSERT(response->GetStatus() == error.GetCode());
        UNIT_ASSERT(response->GetErrorReason() == error.GetMessage());
    }
}

}   // namespace NCloud::NBlockStore::NStorage
