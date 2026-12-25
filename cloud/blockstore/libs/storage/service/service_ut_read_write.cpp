#include "service_ut.h"

#include <cloud/blockstore/libs/storage/api/volume.h>
#include <cloud/blockstore/libs/storage/core/config.h>

// TODO: invalid reference
#include <cloud/blockstore/libs/storage/partition/part_events_private.h>
#include <cloud/blockstore/libs/storage/partition_common/events_private.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

using namespace NPartition;

namespace {

////////////////////////////////////////////////////////////////////////////////

template <typename TRequest>
void SendUndeliverableRequest(
    TTestActorRuntimeBase& runtime,
    ui32 nodeIdx,
    TAutoPtr<IEventHandle>& event)
{
    auto fakeRecipient = TActorId(
        event->Recipient.NodeId(),
        event->Recipient.PoolID(),
        0,
        event->Recipient.Hint());

    auto undeliveryActor = event->GetForwardOnNondeliveryRecipient();
    runtime.Send(
        new IEventHandle(
            fakeRecipient,
            event->Sender,
            event->Release<TRequest>().Release(),
            event->Flags,
            event->Cookie,
            &undeliveryActor),
        nodeIdx);
}

TString MountRemoteWriter(TServiceClient& service)
{
    auto response = service.MountVolume(
        DefaultDiskId,
        "",
        "",
        NProto::IPC_VHOST,
        NProto::VOLUME_ACCESS_READ_WRITE,
        NProto::VOLUME_MOUNT_REMOTE);
    return response->Record.GetSessionId();
}

auto ObserveVolumeClient(TTestActorRuntime& runtime, TActorId& volumeClient)
{
    // Capture the recipient before it creates the pipe and starts connecting.
    return runtime.AddObserver<TEvVolume::TEvAddClientRequest>(
        [&volumeClient](auto& event)
        {
            if (event->Recipient == event->GetRecipientRewrite()) {
                volumeClient = event->Recipient;
            }
        });
}

void StartVolumeLocally(TServiceClient& owner)
{
    owner.CreateVolume();
    owner.MountVolume(
        DefaultDiskId,
        "",
        "",
        NProto::IPC_GRPC,
        NProto::VOLUME_ACCESS_READ_ONLY,
        NProto::VOLUME_MOUNT_LOCAL);
}

void SendLocalWrite(
    TServiceClient& service,
    const TString& sessionId,
    TGuardedSgList sglist,
    ui32 blocksCount = 1)
{
    auto write = std::make_unique<TEvService::TEvWriteBlocksLocalRequest>();
    service.PrepareRequestHeaders(*write);
    write->Record.SetDiskId(DefaultDiskId);
    write->Record.SetSessionId(sessionId);
    write->Record.SetBlockSize(DefaultBlockSize);
    write->Record.BlocksCount = blocksCount;
    write->Record.Sglist = std::move(sglist);
    service.SendRequest(MakeStorageServiceId(), std::move(write));
}

};  // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TServiceReadWriteZeroBlocksTest)
{
    Y_UNIT_TEST(ShouldHandleWriteErrors)
    {
        TTestEnv env(1, 1, 4);
        ui32 nodeIdx = SetupTestEnv(env);

        auto& runtime = env.GetRuntime();

        TServiceClient service(runtime, nodeIdx);
        service.CreateVolume(DefaultDiskId, DefaultBlocksCount);

        TString sessionId;
        {
            auto response = service.MountVolume();
            sessionId = response->Record.GetSessionId();
        }

        runtime.SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvPartitionCommonPrivate::EvWriteBlobResponse: {
                        auto* msg = event->Get<
                            TEvPartitionCommonPrivate::TEvWriteBlobResponse>();
                        auto& e = const_cast<NProto::TError&>(msg->Error);
                        e.SetCode(E_REJECTED);
                        break;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        service.SendWriteBlocksRequest(
            DefaultDiskId,
            TBlockRange64::WithLength(0, 1024),
            sessionId);
        auto response = service.RecvWriteBlocksResponse();
        UNIT_ASSERT_C(
           FAILED(response->GetStatus()),
           response->GetErrorReason());
    }

    Y_UNIT_TEST(ShouldHandleWriteErrorsWhenUsingPipe)
    {
        TTestEnv env(1, 2, 4);
        ui32 nodeIdx1 = SetupTestEnv(env);
        ui32 nodeIdx2 = SetupTestEnv(env);

        auto& runtime = env.GetRuntime();

        TServiceClient service1(runtime, nodeIdx1);
        service1.CreateVolume(DefaultDiskId, DefaultBlocksCount);

        TString sessionId;
        {
            auto response = service1.MountVolume();
            sessionId = response->Record.GetSessionId();
        }

        TServiceClient service2(runtime, nodeIdx2);

        runtime.SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvPartitionCommonPrivate::EvWriteBlobResponse: {
                        auto* msg = event->Get<
                            TEvPartitionCommonPrivate::TEvWriteBlobResponse>();
                        auto& e = const_cast<NProto::TError&>(msg->Error);
                        e.SetCode(E_REJECTED);
                        break;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        service2.SendWriteBlocksRequest(
            DefaultDiskId,
            TBlockRange64::WithLength(0, 1024),
            sessionId);
        auto response = service2.RecvWriteBlocksResponse();
        UNIT_ASSERT_C(
            FAILED(response->GetStatus()),
            response->GetErrorReason());
    }

    Y_UNIT_TEST(ShouldRejectWriteAndZeroBlocksRequestsForReadOnlyMountedClients)
    {
        TTestEnv env;
        ui32 nodeIdx = SetupTestEnv(env);

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateVolume();
        service.AssignVolume(DefaultDiskId, "foo", "bar");

        TString sessionId;
        {
            auto response = service.MountVolume(
                DefaultDiskId,
                "foo",
                "bar",
                NProto::IPC_GRPC,
                NProto::VOLUME_ACCESS_READ_ONLY,
                NProto::VOLUME_MOUNT_LOCAL);
            sessionId = response->Record.GetSessionId();
        }

        {
            service.SendWriteBlocksRequest(
                DefaultDiskId,
                TBlockRange64::WithLength(0, 1024),
                sessionId,
                char(1));
            auto response = service.RecvWriteBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_ARGUMENT,
                response->GetStatus(),
                response->GetErrorReason()
            );
        }

        {
            service.SendZeroBlocksRequest(
                DefaultDiskId,
                0,
                sessionId);
            auto response = service.RecvZeroBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_ARGUMENT,
                response->GetStatus(),
                response->GetErrorReason()
            );
        }
    }

    Y_UNIT_TEST(ShouldNotConvertReadBlocksRequestsToLocalRequestsForRemotelyMountedVolumeTablet)
    {
        TTestEnv env(1, 2);
        ui32 nodeIdx1 = SetupTestEnv(env);
        ui32 nodeIdx2 = SetupTestEnv(env);

        TActorId volumeActorId;
        auto& runtime = env.GetRuntime();

        TServiceClient service1(runtime, nodeIdx1);
        service1.CreateVolume();
        service1.AssignVolume(DefaultDiskId, "foo", "bar");

        runtime.SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvServicePrivate::EvVolumeTabletStatus: {
                        auto* msg = event->Get<TEvServicePrivate::TEvVolumeTabletStatus>();
                        volumeActorId = msg->VolumeActor;
                        break;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        // First mount in read-write mode and write something to be read later
        TString sessionId;
        {
            auto response = service1.MountVolume(
                DefaultDiskId,
                "foo",
                "bar",
                NProto::IPC_GRPC,
                NProto::VOLUME_ACCESS_READ_WRITE,
                NProto::VOLUME_MOUNT_LOCAL);
            sessionId = response->Record.GetSessionId();
        }

        UNIT_ASSERT(volumeActorId);

        service1.WriteBlocks(
            DefaultDiskId,
            TBlockRange64::WithLength(0, 1024),
            sessionId,
            char(1));
        service1.UnmountVolume(DefaultDiskId, sessionId);

        // Re-mount in read-only mode
        service1.MountVolume(
            DefaultDiskId,
            "foo",
            "bar",
            NProto::IPC_GRPC,
            NProto::VOLUME_ACCESS_READ_ONLY,
            NProto::VOLUME_MOUNT_LOCAL);

        TServiceClient service2(runtime, nodeIdx2);

        {
            auto response = service2.MountVolume(
                DefaultDiskId,
                "foo",
                "bar",
                NProto::IPC_GRPC,
                NProto::VOLUME_ACCESS_READ_ONLY,
                NProto::VOLUME_MOUNT_REMOTE);
            sessionId = response->Record.GetSessionId();
        }

        bool detectedReadBlocksLocalRequestSentToVolumeActor = false;
        bool detectedReadBlocksLocalResponseFromVolumeActor = false;
        TActorId readBlocksLocalRequestSenderId;

        runtime.SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvService::EvReadBlocksLocalRequest: {
                        if (event->Recipient == volumeActorId) {
                            detectedReadBlocksLocalRequestSentToVolumeActor = true;
                            readBlocksLocalRequestSenderId = event->Sender;
                        }
                        break;
                    }
                    case TEvService::EvReadBlocksLocalResponse: {
                        if (readBlocksLocalRequestSenderId &&
                            event->Recipient == readBlocksLocalRequestSenderId)
                        {
                            detectedReadBlocksLocalResponseFromVolumeActor = true;
                        }
                        break;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        service2.ReadBlocks(DefaultDiskId, 0, sessionId);

        UNIT_ASSERT(!detectedReadBlocksLocalRequestSentToVolumeActor);
        UNIT_ASSERT(!detectedReadBlocksLocalResponseFromVolumeActor);
    }

    Y_UNIT_TEST(ShouldNotConvertWriteBlocksRequestsToLocalRequestsForRemotelyMountedVolumeTablet)
    {
        TTestEnv env;
        ui32 nodeIdx = SetupTestEnv(env);

        auto& runtime = env.GetRuntime();

        TServiceClient service(runtime, nodeIdx);
        service.CreateVolume();
        service.AssignVolume(DefaultDiskId, "foo", "bar");

        // Ensure the volume tablet is ready to prevent service from starting it
        service.WaitForVolume();

        TString sessionId;
        {
            auto response = service.MountVolume(
                DefaultDiskId,
                "foo",
                "bar",
                NProto::IPC_GRPC,
                NProto::VOLUME_ACCESS_READ_WRITE,
                NProto::VOLUME_MOUNT_REMOTE);
            sessionId = response->Record.GetSessionId();
        }

        bool detectedWriteBlocksLocalRequestSentToVolumeActor = false;
        runtime.SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvService::EvWriteBlocksLocalRequest: {
                        detectedWriteBlocksLocalRequestSentToVolumeActor = true;
                        break;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        service.WriteBlocks(
            DefaultDiskId,
            TBlockRange64::WithLength(0, 1024),
            sessionId,
            char(1));

        UNIT_ASSERT(!detectedWriteBlocksLocalRequestSentToVolumeActor);
    }

    Y_UNIT_TEST(ShouldConvertLocalReadsOnlyAfterVolumeMovesToAnotherNode)
    {
        TTestEnv env(1, 2);
        const auto nodeIdx = SetupTestEnv(env);
        auto& runtime = env.GetRuntime();
        TServiceClient service(runtime, nodeIdx);

        // Only this node can host the tablet until the second service starts.
        service.CreateVolume();
        service.WaitForVolume();

        TActorId volume;
        TActorId pipeServer;
        TActorId volumeClient;
        TVector<ui32> requests;
        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                const auto type = event->GetTypeRewrite();
                if (type == TEvVolume::EvAddClientRequest &&
                    event->Recipient != event->GetRecipientRewrite())
                {
                    const auto* msg =
                        event->Get<TEvVolume::TEvAddClientRequest>();
                    if (msg->Record.GetHeaders().GetClientId() ==
                        service.GetClientId())
                    {
                        volume = event->GetRecipientRewrite();
                        pipeServer = event->Recipient;
                        volumeClient = event->Sender;
                    }
                }

                // Converted requests must go straight to the pipe.
                if (volumeClient &&
                    event->GetRecipientRewrite() == volumeClient)
                {
                    UNIT_ASSERT(type != TEvService::EvWriteBlocksRequest);
                    UNIT_ASSERT(type != TEvService::EvReadBlocksRequest);
                }

                if (volume && event->GetRecipientRewrite() == volume) {
                    switch (type) {
                        case TEvService::EvWriteBlocksLocalRequest:
                        case TEvService::EvWriteBlocksRequest:
                        case TEvService::EvReadBlocksLocalRequest:
                        case TEvService::EvReadBlocksRequest:
                            UNIT_ASSERT_VALUES_EQUAL(
                                pipeServer, event->Recipient);
                            UNIT_ASSERT_VALUES_EQUAL(
                                volumeClient, event->Sender);
                            requests.push_back(type);
                            break;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        auto writeAndRead = [&](const TString& sessionId, char fill)
        {
            requests.clear();
            constexpr ui32 blocksCount = 1024;
            const auto content = GetBlockContent(fill);
            TSgList blocks(blocksCount, {content.data(), content.size()});
            SendLocalWrite(
                service,
                sessionId,
                TGuardedSgList(std::move(blocks)),
                blocksCount);
            auto written = service.RecvWriteBlocksLocalResponse();
            UNIT_ASSERT_C(SUCCEEDED(written->GetStatus()), written->GetError());

            TGuardedBuffer buffer(TString(DefaultBlockSize, 0));
            auto read = service.ReadBlocksLocal(
                DefaultDiskId, 0, buffer.GetGuardedSgList(), sessionId);
            UNIT_ASSERT_VALUES_EQUAL(content, buffer.Get());
            UNIT_ASSERT_VALUES_EQUAL(
                8, read->Record.GetUnencryptedBlockMask().size());
            UNIT_ASSERT_VALUES_EQUAL(2, requests.size());
        };

        const auto sessionId = MountRemoteWriter(service);
        UNIT_ASSERT_VALUES_EQUAL(service.GetSender().NodeId(), volume.NodeId());
        const auto localPipe = pipeServer;
        const auto client = volumeClient;
        writeAndRead(sessionId, 'A');
        // A write is copied even on a local pipe: the partition may still use
        // its buffers after a pipe reset has completed the request.
        UNIT_ASSERT(requests[0] == TEvService::EvWriteBlocksRequest);
        UNIT_ASSERT(requests[1] == TEvService::EvReadBlocksLocalRequest);

        // A local reader on the other node moves the tablet. The original
        // writer keeps its session and reconnects through a new pipe.
        TServiceClient reader(runtime, SetupTestEnv(env));
        reader.MountVolume(
            DefaultDiskId,
            "",
            "",
            NProto::IPC_GRPC,
            NProto::VOLUME_ACCESS_READ_ONLY,
            NProto::VOLUME_MOUNT_LOCAL);
        service.WaitForVolume();
        const auto newSessionId = MountRemoteWriter(service);
        UNIT_ASSERT_VALUES_EQUAL(sessionId, newSessionId);
        UNIT_ASSERT_VALUES_EQUAL(client, volumeClient);
        UNIT_ASSERT_UNEQUAL(localPipe, pipeServer);
        UNIT_ASSERT_VALUES_EQUAL(reader.GetSender().NodeId(), volume.NodeId());
        writeAndRead(newSessionId, 'B');
        UNIT_ASSERT(requests[0] == TEvService::EvWriteBlocksRequest);
        UNIT_ASSERT(requests[1] == TEvService::EvReadBlocksRequest);
    }

    Y_UNIT_TEST(ShouldSplitContiguousReadBufferIntoBlocksOverLocalPipe)
    {
        TTestEnv env;
        const auto nodeIdx = SetupTestEnv(env);
        auto& runtime = env.GetRuntime();
        TServiceClient service(runtime, nodeIdx);
        service.CreateVolume();
        service.WaitForVolume();
        TActorId volumeClient;
        auto observer = ObserveVolumeClient(runtime, volumeClient);
        const auto sessionId = MountRemoteWriter(service);

        // Partitions index the list by block. Check what reaches the volume.
        TVector<size_t> forwarded;
        ui32 converted = 0;
        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                const auto type = event->GetTypeRewrite();
                if (event->Sender == volumeClient &&
                    type == TEvService::EvReadBlocksLocalRequest)
                {
                    const auto* msg =
                        event->Get<TEvService::TEvReadBlocksLocalRequest>();
                    auto guard = msg->Record.Sglist.Acquire();
                    UNIT_ASSERT(guard);
                    for (const auto& block: guard.Get()) {
                        UNIT_ASSERT_VALUES_EQUAL(
                            DefaultBlockSize, block.Size());
                    }
                    forwarded.push_back(guard.Get().size());
                } else if (
                    type == NKikimr::TEvTabletPipe::EvSend &&
                    event->Sender == volumeClient &&
                    event->Type == TEvService::EvReadBlocksRequest)
                {
                    ++converted;
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        service.WriteBlocks(
            DefaultDiskId, TBlockRange64::MakeOneBlock(0), sessionId, 'A');

        auto read = [&](TGuardedSgList sglist, ui32 blocksCount)
        {
            auto request = service.CreateReadBlocksLocalRequest(
                DefaultDiskId, 0, std::move(sglist), sessionId);
            request->Record.SetBlocksCount(blocksCount);
            service.SendRequest(MakeStorageServiceId(), std::move(request));
            auto response = service.RecvReadBlocksLocalResponse();
            UNIT_ASSERT_C(
                SUCCEEDED(response->GetStatus()), response->GetError());
        };

        // One buffer for a written block followed by an unwritten one.
        const TString zeroes(DefaultBlockSize, 0);
        TGuardedBuffer buffer(TString(2 * DefaultBlockSize, 'x'));
        read(buffer.GetGuardedSgList(), 2);
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent('A') + zeroes, buffer.Get());
        UNIT_ASSERT_VALUES_EQUAL(1, forwarded.size());
        UNIT_ASSERT_VALUES_EQUAL(2, forwarded[0]);
        UNIT_ASSERT_VALUES_EQUAL(0, converted);

        // A block split across buffers cannot be referenced without a copy.
        TString head(DefaultBlockSize / 2, 'x');
        TString tail(DefaultBlockSize + DefaultBlockSize / 2, 'x');
        TGuardedSgList split(TSgList{
            {head.data(), head.size()},
            {tail.data(), tail.size()}});
        read(split, 2);
        split.Close();
        UNIT_ASSERT_VALUES_EQUAL(GetBlockContent('A') + zeroes, head + tail);
        UNIT_ASSERT_VALUES_EQUAL(1, forwarded.size());
        UNIT_ASSERT_VALUES_EQUAL(1, converted);
    }

    Y_UNIT_TEST(ShouldConvertLocalRequestsWhileReconnecting)
    {
        TTestEnv env;
        const auto nodeIdx = SetupTestEnv(env);
        auto& runtime = env.GetRuntime();
        TServiceClient service(runtime, nodeIdx);
        service.CreateVolume();
        service.WaitForVolume();
        const auto sessionId = MountRemoteWriter(service);

        // Break each pipe with a read in flight, before the pipe client
        // forwards it. The next read opens a pipe whose peer is unknown.
        TVector<ui32> requests;
        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == NKikimr::TEvTabletPipe::EvSend &&
                    (event->Type == TEvService::EvReadBlocksLocalRequest ||
                     event->Type == TEvService::EvReadBlocksRequest))
                {
                    requests.push_back(event->Type);
                    runtime.Send(
                        new IEventHandle(
                            event->Sender,
                            service.GetSender(),
                            new TEvServicePrivate::TEvResetPipeClient()),
                        nodeIdx);
                    return TTestActorRuntime::EEventAction::DROP;
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        for (ui32 i = 0; i < 2; ++i) {
            TGuardedBuffer buffer(TString(DefaultBlockSize, 0));
            service.SendReadBlocksLocalRequest(
                DefaultDiskId, 0, buffer.GetGuardedSgList(), sessionId);
            auto response = service.RecvReadBlocksLocalResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        }
        UNIT_ASSERT_VALUES_EQUAL(2, requests.size());
        UNIT_ASSERT(requests[0] == TEvService::EvReadBlocksLocalRequest);
        UNIT_ASSERT(requests[1] == TEvService::EvReadBlocksRequest);
    }

    Y_UNIT_TEST(ShouldRejectLocalRequestsWithoutBlockSizeBeforeConversion)
    {
        TTestEnv env(1, 2);
        auto& runtime = env.GetRuntime();
        TServiceClient owner(runtime, SetupTestEnv(env));
        StartVolumeLocally(owner);
        TServiceClient service(runtime, SetupTestEnv(env));

        TActorId volumeClient;
        auto observer = ObserveVolumeClient(runtime, volumeClient);
        const auto sessionId = MountRemoteWriter(service);
        UNIT_ASSERT(volumeClient);

        // Bypass the service which normally supplies the volume's block size.
        TGuardedBuffer buffer(GetBlockContent('A'));
        auto read = service.CreateReadBlocksLocalRequest(
            DefaultDiskId, 0, buffer.GetGuardedSgList(), sessionId);
        read->Record.ClearBlockSize();
        service.SendRequest(volumeClient, std::move(read));
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT, service.RecvReadBlocksLocalResponse()->GetStatus());

        auto write = std::make_unique<TEvService::TEvWriteBlocksLocalRequest>();
        service.PrepareRequestHeaders(*write);
        write->Record.SetDiskId(DefaultDiskId);
        write->Record.SetSessionId(sessionId);
        write->Record.BlocksCount = 1;
        write->Record.Sglist = buffer.GetGuardedSgList();
        service.SendRequest(volumeClient, std::move(write));
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT, service.RecvWriteBlocksLocalResponse()->GetStatus());
    }

    Y_UNIT_TEST(ShouldRejectLocalRequestsWithMismatchedBufferSize)
    {
        TTestEnv env(1, 2);
        auto& runtime = env.GetRuntime();
        TServiceClient owner(runtime, SetupTestEnv(env));
        StartVolumeLocally(owner);
        TServiceClient service(runtime, SetupTestEnv(env));
        const auto sessionId = MountRemoteWriter(service);

        // One block of memory for a two-block request and the other way round.
        TGuardedBuffer small(GetBlockContent('S'));
        TGuardedBuffer large(TString(3 * DefaultBlockSize, 'L'));

        for (auto* buffer: {&small, &large}) {
            auto read = service.CreateReadBlocksLocalRequest(
                DefaultDiskId, 0, buffer->GetGuardedSgList(), sessionId);
            read->Record.SetBlocksCount(2);
            service.SendRequest(MakeStorageServiceId(), std::move(read));
            UNIT_ASSERT_VALUES_EQUAL(
                E_ARGUMENT,
                service.RecvReadBlocksLocalResponse()->GetStatus());

            SendLocalWrite(service, sessionId, buffer->GetGuardedSgList(), 2);
            UNIT_ASSERT_VALUES_EQUAL(
                E_ARGUMENT,
                service.RecvWriteBlocksLocalResponse()->GetStatus());
        }

        UNIT_ASSERT_VALUES_EQUAL(GetBlockContent('S'), small.Get());
        UNIT_ASSERT_VALUES_EQUAL(TString(3 * DefaultBlockSize, 'L'), large.Get());
    }

    Y_UNIT_TEST(ShouldNotTouchClosedBufferAfterLocalPipeReset)
    {
        TTestEnv env;
        const auto nodeIdx = SetupTestEnv(env);
        auto& runtime = env.GetRuntime();
        TServiceClient service(runtime, nodeIdx);
        service.CreateVolume();
        service.WaitForVolume();
        TActorId volumeClient;
        auto observer = ObserveVolumeClient(runtime, volumeClient);
        const auto sessionId = MountRemoteWriter(service);

        TActorId volume;
        ui64 requestId = 0;
        TAutoPtr<IEventHandle> delayed;
        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() ==
                    TEvService::EvReadBlocksLocalRequest) {
                    if (event->Sender == volumeClient) {
                        volume = event->GetRecipientRewrite();
                        requestId = event->Cookie;
                    } else if (volume && event->Sender == volume) {
                        // The volume has accepted the read. Hold it just
                        // before the partition can access the client's buffer.
                        delayed = event;
                        service.SendRequest(
                            volumeClient,
                            std::make_unique<
                                TEvServicePrivate::TEvResetPipeClient>());
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        TGuardedBuffer buffer(GetBlockContent('B'));
        service.SendReadBlocksLocalRequest(
            DefaultDiskId, 0, buffer.GetGuardedSgList(), sessionId);
        auto response = service.RecvReadBlocksLocalResponse();
        UNIT_ASSERT(delayed);
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());

        // The owner closes the SgList on completion. Keep the memory alive
        // to detect a late zero-fill of the unwritten block.
        const auto content = buffer.Extract();
        const auto* read =
            delayed->Get<TEvService::TEvReadBlocksLocalRequest>();
        UNIT_ASSERT(!read->Record.Sglist.Acquire());

        runtime.SetObserverFunc(TTestActorRuntime::DefaultObserverFunc);
        runtime.Send(delayed.Release(), nodeIdx);
        TDispatchOptions options;
        options.FinalEvents.emplace_back(
            [&](IEventHandle& event)
            {
                return event.GetTypeRewrite() ==
                           TEvService::EvReadBlocksLocalResponse &&
                       event.GetRecipientRewrite() == volumeClient &&
                       event.Cookie == requestId;
            });
        UNIT_ASSERT(runtime.DispatchEvents(options, TDuration::Seconds(1)));
        UNIT_ASSERT_VALUES_EQUAL(GetBlockContent('B'), content);
    }

    Y_UNIT_TEST(ShouldNotCountThrottlingTwiceForLocalRequestsOverPipe)
    {
        TTestEnv env;
        const auto nodeIdx = SetupTestEnv(env);
        auto& runtime = env.GetRuntime();
        TServiceClient service(runtime, nodeIdx);
        service.CreateVolume();
        service.WaitForVolume();

        TActorId volumeClient;
        auto observer = ObserveVolumeClient(runtime, volumeClient);
        TAutoPtr<IEventHandle> connected;
        bool converted = false;
        bool traceInjected = false;
        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                using TPipe = NKikimr::TEvTabletPipe;
                const auto type = event->GetTypeRewrite();
                if (type == TPipe::EvClientConnected &&
                    event->Recipient == volumeClient && !converted)
                {
                    // Let the first read start before the client knows
                    // that the pipe is local.
                    connected = event;
                    return TTestActorRuntime::EEventAction::DROP;
                } else if (
                    type == TPipe::EvSend &&
                    event->Type == TEvService::EvReadBlocksRequest &&
                    event->Sender == volumeClient && connected)
                {
                    converted = true;
                    runtime.Send(connected.Release(), nodeIdx);
                } else if (
                    type == TEvService::EvReadBlocksLocalResponse &&
                    event->Recipient == volumeClient)
                {
                    auto* msg =
                        event->Get<TEvService::TEvReadBlocksLocalResponse>();
                    msg->Record.MutableHeaders()
                        ->MutableTrace()
                        ->SetRequestStartTime(1);
                    traceInjected = true;
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });
        const auto sessionId = MountRemoteWriter(service);
        UNIT_ASSERT(connected);

        auto check = [&](auto request,
                         auto receive,
                         TActorId recipient = MakeStorageServiceId())
        {
            const auto ctx = request->CallContext;
            const auto postponed = TDuration::MilliSeconds(10);
            const auto shaping = TDuration::MilliSeconds(5);
            ctx->AddTime(EProcessingStage::Postponed, postponed);
            ctx->AddTime(EProcessingStage::Shaping, shaping);
            service.SendRequest(recipient, std::move(request));
            auto response = (service.*receive)();
            UNIT_ASSERT_C(
                SUCCEEDED(response->GetStatus()), response->GetError());
            const auto& headers = response->Record.GetHeaders();
            UNIT_ASSERT(!headers.HasTrace());
            UNIT_ASSERT_VALUES_EQUAL(0, headers.GetThrottler().GetDelay());
            UNIT_ASSERT_VALUES_EQUAL(
                0, headers.GetThrottler().GetShapingDelay());
            UNIT_ASSERT_VALUES_EQUAL(
                postponed, ctx->Time(EProcessingStage::Postponed));
            UNIT_ASSERT_VALUES_EQUAL(
                shaping, ctx->Time(EProcessingStage::Shaping));
        };

        TGuardedBuffer buffer(TString(DefaultBlockSize, 0));
        auto read = [&]
        {
            check(
                service.CreateReadBlocksLocalRequest(
                    DefaultDiskId, 0, buffer.GetGuardedSgList(), sessionId),
                &TServiceClient::RecvReadBlocksLocalResponse);
        };
        read();
        UNIT_ASSERT(converted);
        read();
        UNIT_ASSERT(traceInjected);

        check(
            service.CreateReadBlocksRequest(DefaultDiskId, 0, sessionId),
            &TServiceClient::RecvReadBlocksResponse);
        check(
            service.CreateWriteBlocksRequest(
                DefaultDiskId, TBlockRange64::MakeOneBlock(0), sessionId),
            &TServiceClient::RecvWriteBlocksResponse);
        check(
            service.CreateZeroBlocksRequest(DefaultDiskId, 0, sessionId),
            &TServiceClient::RecvZeroBlocksResponse);

        // DescribeBlocks is a volume method. Exercise the same pipe directly.
        auto describe = std::make_unique<TEvVolume::TEvDescribeBlocksRequest>();
        service.PrepareRequestHeaders(*describe);
        describe->Record.SetDiskId(DefaultDiskId);
        describe->Record.SetBlocksCount(1);
        describe->Record.SetBlocksCountToRead(1);
        check(
            std::move(describe),
            &TServiceClient::RecvResponse<TEvVolume::TEvDescribeBlocksResponse>,
            volumeClient);
    }

    Y_UNIT_TEST(ShouldAllowReadWriteZeroBlocksRequestsFromRemotelyMountedService)
    {
        TTestEnv env(1, 2);
        ui32 nodeIdx1 = SetupTestEnv(env);
        ui32 nodeIdx2 = SetupTestEnv(env);

        auto& runtime = env.GetRuntime();

        TServiceClient service1(runtime, nodeIdx1);
        service1.CreateVolume();
        service1.AssignVolume(DefaultDiskId, "foo", "bar");

        TString service1SessionId;
        {
            auto response = service1.MountVolume(
                DefaultDiskId,
                "foo",
                "bar",
                NProto::IPC_GRPC,
                NProto::VOLUME_ACCESS_READ_ONLY,
                NProto::VOLUME_MOUNT_LOCAL);
            service1SessionId = response->Record.GetSessionId();
        }

        TServiceClient service2(runtime, nodeIdx2);

        TString service2SessionId;
        {
            auto response = service2.MountVolume(
                DefaultDiskId,
                "foo",
                "bar",
                NProto::IPC_GRPC,
                NProto::VOLUME_ACCESS_READ_WRITE,
                NProto::VOLUME_MOUNT_REMOTE);
            service2SessionId = response->Record.GetSessionId();
        }

        service2.WriteBlocks(
            DefaultDiskId,
            TBlockRange64::WithLength(0, 1024),
            service2SessionId);
        service2.ZeroBlocks(DefaultDiskId, 0, service2SessionId);
        service2.ReadBlocks(DefaultDiskId, 0, service2SessionId);

        service2.UnmountVolume(service2SessionId);
        service1.UnmountVolume(service1SessionId);
    }

    Y_UNIT_TEST(ShouldCancelConvertedRequestsWhenRemotePipeBreaks)
    {
        TTestEnv env(1, 2);
        auto& runtime = env.GetRuntime();
        TServiceClient owner(runtime, SetupTestEnv(env));
        StartVolumeLocally(owner);
        const auto nodeIdx = SetupTestEnv(env);
        TServiceClient service(runtime, nodeIdx);
        const auto sessionId = MountRemoteWriter(service);

        TActorId pipeClient;
        TActorId volumeClient;
        ui64 readId = 0;
        ui64 writeId = 0;
        bool disconnected = false;
        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() ==
                        NKikimr::TEvTabletPipe::EvClientDestroyed &&
                    pipeClient && event->Sender == pipeClient)
                {
                    UNIT_ASSERT_VALUES_EQUAL(volumeClient, event->Recipient);
                    disconnected = true;
                }

                if (event->GetTypeRewrite() != NKikimr::TEvTabletPipe::EvSend ||
                    (event->Type != TEvService::EvReadBlocksRequest &&
                     event->Type != TEvService::EvWriteBlocksRequest))
                {
                    return TTestActorRuntime::DefaultObserverFunc(event);
                }

                // Keep both requests in flight. Killing the real pipe client
                // must cancel both converters through the volume client.
                if (!pipeClient) {
                    pipeClient = event->GetRecipientRewrite();
                    volumeClient = event->Sender;
                }
                UNIT_ASSERT_VALUES_EQUAL(
                    pipeClient, event->GetRecipientRewrite());
                UNIT_ASSERT_VALUES_EQUAL(volumeClient, event->Sender);
                UNIT_ASSERT(event->Cookie);
                if (event->Type == TEvService::EvReadBlocksRequest) {
                    readId = event->Cookie;
                } else {
                    writeId = event->Cookie;
                }
                if (readId && writeId) {
                    UNIT_ASSERT_UNEQUAL(readId, writeId);
                    runtime.Send(
                        new IEventHandle(
                            pipeClient,
                            service.GetSender(),
                            new TEvents::TEvPoisonPill()),
                        nodeIdx);
                }
                return TTestActorRuntime::EEventAction::DROP;
            });

        TGuardedBuffer readBuffer(TString(DefaultBlockSize, 0));
        TGuardedBuffer writeBuffer(GetBlockContent('W'));
        service.SendReadBlocksLocalRequest(
            DefaultDiskId, 0, readBuffer.GetGuardedSgList(), sessionId);
        SendLocalWrite(service, sessionId, writeBuffer.GetGuardedSgList());
        auto read = service.RecvReadBlocksLocalResponse();
        auto write = service.RecvWriteBlocksLocalResponse();
        UNIT_ASSERT(disconnected);
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, read->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, write->GetStatus());
    }

    Y_UNIT_TEST(ShouldRejectUndeliveredConvertedRequest)
    {
        TTestEnv env(1, 2);
        auto& runtime = env.GetRuntime();
        TServiceClient owner(runtime, SetupTestEnv(env));
        StartVolumeLocally(owner);
        const auto nodeIdx = SetupTestEnv(env);
        TServiceClient service(runtime, nodeIdx);
        const auto sessionId = MountRemoteWriter(service);

        bool intercepted = false;
        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == NKikimr::TEvTabletPipe::EvSend &&
                    event->Type == TEvService::EvReadBlocksRequest)
                {
                    intercepted = true;
                    SendUndeliverableRequest<TEvService::TEvReadBlocksRequest>(
                        runtime,
                        nodeIdx,
                        event);
                    return TTestActorRuntime::EEventAction::DROP;
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        TGuardedBuffer buffer(TString(DefaultBlockSize, 0));
        service.SendReadBlocksLocalRequest(
            DefaultDiskId, 0, buffer.GetGuardedSgList(), sessionId);
        auto response = service.RecvReadBlocksLocalResponse();
        UNIT_ASSERT(intercepted);
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
    }

    Y_UNIT_TEST(ShouldRejectWriteWhenConversionCannotAcquireSgList)
    {
        TTestEnv env(1, 2);
        auto& runtime = env.GetRuntime();
        TServiceClient owner(runtime, SetupTestEnv(env));
        StartVolumeLocally(owner);
        TServiceClient service(runtime, SetupTestEnv(env));
        const auto sessionId = MountRemoteWriter(service);

        TGuardedBuffer buffer(GetBlockContent('W'));
        auto sglist = buffer.GetGuardedSgList();
        sglist.Close();
        SendLocalWrite(service, sessionId, std::move(sglist));
        auto response = service.RecvWriteBlocksLocalResponse();
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(
            "failed to create remote request",
            response->GetErrorReason());
    }

    Y_UNIT_TEST(ShouldRejectReadWhenConversionCannotAcquireSgList)
    {
        TTestEnv env(1, 2);
        auto& runtime = env.GetRuntime();
        TServiceClient owner(runtime, SetupTestEnv(env));
        StartVolumeLocally(owner);
        TServiceClient service(runtime, SetupTestEnv(env));
        const auto sessionId = MountRemoteWriter(service);

        TGuardedBuffer buffer(GetBlockContent('R'));
        auto sglist = buffer.GetGuardedSgList();
        sglist.Close();
        service.SendReadBlocksLocalRequest(
            DefaultDiskId, 0, std::move(sglist), sessionId);
        auto response = service.RecvReadBlocksLocalResponse();
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(GetBlockContent('R'), buffer.Get());
    }

    Y_UNIT_TEST(ShouldReceiveRemoteThrottlerDelay)
    {
        TTestEnv env(1, 2);
        auto& runtime = env.GetRuntime();
        TServiceClient owner(runtime, SetupTestEnv(env));
        StartVolumeLocally(owner);
        TServiceClient service(runtime, SetupTestEnv(env));
        const auto sessionId = MountRemoteWriter(service);

        // Add time at the volume, after the request crossed the node boundary.
        auto addDelay = [&](auto& event)
        {
            if (event->GetRecipientRewrite().NodeId() ==
                    owner.GetSender().NodeId() &&
                event->Recipient != event->GetRecipientRewrite())
            {
                const auto& ctx = event->Get()->CallContext;
                ctx->AddTime(
                    EProcessingStage::Postponed, TDuration::MicroSeconds(1000));
                ctx->AddTime(
                    EProcessingStage::Shaping, TDuration::MicroSeconds(500));
            }
        };
        auto readObserver =
            runtime.AddObserver<TEvService::TEvReadBlocksRequest>(addDelay);
        auto writeObserver =
            runtime.AddObserver<TEvService::TEvWriteBlocksRequest>(addDelay);

        auto check = [&](auto request, auto receive)
        {
            const auto ctx = request->CallContext;
            ctx->SetPossiblePostponeDuration(TDuration::MicroSeconds(1234));
            service.SendRequest(MakeStorageServiceId(), std::move(request));
            auto response = (service.*receive)();
            UNIT_ASSERT_C(
                SUCCEEDED(response->GetStatus()), response->GetError());
            const auto& throttler =
                response->Record.GetHeaders().GetThrottler();
            UNIT_ASSERT_VALUES_EQUAL(0, throttler.GetDelay());
            UNIT_ASSERT_VALUES_EQUAL(0, throttler.GetShapingDelay());
            UNIT_ASSERT_VALUES_EQUAL(
                TDuration::MicroSeconds(1000),
                ctx->Time(EProcessingStage::Postponed));
            UNIT_ASSERT_VALUES_EQUAL(
                TDuration::MicroSeconds(500),
                ctx->Time(EProcessingStage::Shaping));
            UNIT_ASSERT_VALUES_EQUAL(
                TDuration::Zero(), ctx->GetPossiblePostponeDuration());
        };

        check(
            service.CreateReadBlocksRequest(DefaultDiskId, 0, sessionId),
            &TServiceClient::RecvReadBlocksResponse);
        check(
            service.CreateWriteBlocksRequest(
                DefaultDiskId, TBlockRange64::MakeOneBlock(0), sessionId),
            &TServiceClient::RecvWriteBlocksResponse);
    }
}

}   // namespace NCloud::NBlockStore::NStorage
