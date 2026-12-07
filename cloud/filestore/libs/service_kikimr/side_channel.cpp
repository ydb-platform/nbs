#include "side_channel.h"

#include <cloud/filestore/libs/diagnostics/profile_log.h>
#include <cloud/filestore/libs/diagnostics/profile_log_events.h>
#include <cloud/filestore/libs/service/filestore.h>
#include <cloud/filestore/libs/service/request.h>
#include <cloud/filestore/libs/storage/model/utils.h>

#include <cloud/fastshard/libs/filesystem/server/protos/fastshard.pb.h>

#include <cloud/storage/core/libs/common/timer.h>

#include <cloud/filestore/public/api/protos/data.pb.h>
#include <cloud/filestore/public/api/protos/headers.pb.h>

#include <util/system/spinlock.h>

namespace NCloud::NFileStore {

using namespace NCloud::NFastShard;
using namespace NCloud::NProto::NFastShard::NFileSystem;
using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

void MoveIovecsToBuffer(NProto::TWriteDataRequest& request)
{
    ui64 totalLength = 0;
    for (const auto& iovec: request.GetIovecs()) {
        totalLength += iovec.GetLength();
    }

    TString buffer;
    buffer.ReserveAndResize(totalLength);
    char* dst = buffer.begin();
    for (const auto& iovec: request.GetIovecs()) {
        memcpy(
            dst,
            reinterpret_cast<const char*>(iovec.GetBase()),
            iovec.GetLength());
        dst += iovec.GetLength();
    }

    request.SetBuffer(std::move(buffer));
    request.SetBufferOffset(0);
    request.MutableIovecs()->Clear();
}

void MoveBufferToIovecs(
    NProto::TReadDataResponse& response,
    google::protobuf::RepeatedPtrField<NProto::TIovec>& iovecs)
{
    if (iovecs.empty() || response.GetBuffer().empty()) {
        return;
    }

    ui32 currentOffset = response.GetBufferOffset();
    const ui64 bufferSize = response.GetBuffer().size();
    const char* src = response.GetBuffer().data();
    for (const auto& iovec: iovecs) {
        if (currentOffset >= bufferSize) {
            break;
        }
        const ui64 bytesToCopy =
            Min<ui64>(iovec.GetLength(), bufferSize - currentOffset);
        memcpy(
            reinterpret_cast<char*>(iovec.GetBase()),
            src + currentOffset,
            bytesToCopy);
        currentOffset += bytesToCopy;
    }

    response.SetLength(bufferSize - response.GetBufferOffset());
    response.ClearBuffer();
    response.SetBufferOffset(0);
}

////////////////////////////////////////////////////////////////////////////////

class TEndpointPool: public TThrRefBase
{
private:
    TLog Log;
    TAdaptiveLock Lock;
    TDeque<IFileSystemAsyncEndpointPtr> Endpoints;
    ui32 Generation = 0;

public:
    explicit TEndpointPool(TLog log)
        : Log(std::move(log))
    {}

public:
    IFileSystemAsyncEndpointPtr Pop(ui32* generation)
    {
        IFileSystemAsyncEndpointPtr e;

        with_lock (Lock) {
            *generation = Generation;

            if (!Endpoints) {
                return nullptr;
            }

            e = Endpoints.front();
            Endpoints.pop_front();
        }

        STORAGE_DEBUG("endpoint popped from pool, generation=" << *generation);
        return e;
    }

    void Push(IFileSystemAsyncEndpointPtr e, ui32 generation)
    {
        if (!e) {
            return;
        }

        with_lock (Lock) {
            if (generation < Generation) {
                return;
            }

            Endpoints.push_back(std::move(e));
        }

        STORAGE_DEBUG("endpoint added to pool, generation=" << generation);
    }

    ui32 AddressChanged()
    {
        ui32 generation = 0;
        with_lock (Lock) {
            Endpoints.clear();
            generation = ++Generation;
        }

        STORAGE_DEBUG("address changed, generation=" << generation);
        return generation;
    }
};

using TEndpointPoolPtr = TIntrusivePtr<TEndpointPool>;

////////////////////////////////////////////////////////////////////////////////

class TFileSystemTCPSideChannel final
    : public std::enable_shared_from_this<TFileSystemTCPSideChannel>
{
private:
    TAdaptiveLock Lock;

    TString Host;
    ui16 Port = 0;

    const TString ActualFileSystemId;
    TLog Log;
    std::shared_ptr<IFileSystemAsyncClient> Client;
    TEndpointPoolPtr EndpointPool;

public:
    TFileSystemTCPSideChannel(
            TString actualFileSystemId,
            TLog log,
            std::shared_ptr<IFileSystemAsyncClient> client)
        : ActualFileSystemId(std::move(actualFileSystemId))
        , Log(std::move(log))
        , Client(std::move(client))
        , EndpointPool(MakeIntrusive<TEndpointPool>(Log))
    {}

public:
    void Update(const NProto::TBackendInfo& backendInfo)
    {
        const ui32 port = backendInfo.GetFastShardPort();
        const TString& host = backendInfo.GetFastShardHost();

        const ui32 generation =
            DoUpdate(backendInfo.GetActualFileSystemId(), host, port);

        auto connection = TryConnect();
        if (!connection.Initialized()) {
            return;
        }

        connection.Subscribe(
            [
                ep = EndpointPool,
                generation
            ] (const TFuture<IFileSystemAsyncEndpointPtr>& f) {
                // Copy instead of UnsafeExtractValue: this is a secondary
                // subscriber (TryConnect already attached a logging
                // subscriber to the same future). Moving the value out
                // races with the logging callback when SetValue is still
                // iterating callbacks on another thread while Subscribe
                // runs us synchronously here.
                ep->Push(f.GetValue(), generation);
            });
    }

    template <typename TReq,
              typename TResp,
              typename TFillBody,
              typename TExtractBody,
              typename TOnComplete>
    bool Dispatch(
        const TReq& request,
        TPromise<TResp> response,
        TFillBody fillBody,
        TExtractBody extractBody,
        TOnComplete onComplete)
    {
        STORAGE_TRACE("dispatching request for"
            << ": address=" << GetAddressDebugString()
            << ", fileSystemId=" << ActualFileSystemId);

        ui32 generation = 0;
        IFileSystemAsyncEndpointPtr e = EndpointPool->Pop(&generation);

        auto complete = [
            response = std::move(response),
            ep = EndpointPool,
            extractBody,
            onComplete = std::move(onComplete)
        ](IFileSystemAsyncEndpointPtr e, ui32 generation, TResponse r) mutable
        {
            TResp resp;
            bool dropEndpoint = false;
            if (r.HasError()) {
                if (r.GetError().GetCode() == E_NOT_FOUND) {
                    //
                    // Shard moved - the connection points to the wrong host.
                    //

                    dropEndpoint = true;
                    *resp.MutableError() = MakeError(
                        E_REJECTED,
                        TStringBuilder() << "shard moved: "
                            << FormatError(r.GetError()));
                } else {
                    //
                    // E_UNAVAILABLE is reported by the client for transport
                    // failures - the connection is broken and must not be
                    // reused.
                    //

                    dropEndpoint =
                        r.GetError().GetCode() == E_UNAVAILABLE;
                    *resp.MutableError() = r.GetError();
                }
            } else {
                extractBody(resp, r);
            }

            //
            // The hook must run before SetValue: the caller of the promise
            // extracts the value destructively, so nothing may touch the
            // response once it is published.
            //

            onComplete(resp);
            response.SetValue(std::move(resp));

            if (!dropEndpoint) {
                ep->Push(std::move(e), generation);
            }
        };

        TRequest req;
        req.SetFileSystemId(ActualFileSystemId);
        fillBody(req, request);

        if (e) {
            auto result = e->Send(std::move(req));
            result.Subscribe([
                complete = std::move(complete),
                ep = EndpointPool,
                e = std::move(e),
                generation
            ] (const TFuture<TResponse>& f) mutable {
                complete(std::move(e), generation, UnsafeExtractValue(f));
            });

            STORAGE_TRACE("sent request for"
                << ": address=" << GetAddressDebugString()
                << ", fileSystemId=" << ActualFileSystemId);

            return true;
        }

        auto connection = TryConnect();
        if (!connection.Initialized()) {
            STORAGE_TRACE("conn not initialized for"
                << ": address=" << GetAddressDebugString()
                << ", fileSystemId=" << ActualFileSystemId);
            return false;
        }

        auto weakPtr = weak_from_this();
        connection.Subscribe([
            req = std::move(req),
            complete = std::move(complete),
            ep = EndpointPool,
            generation,
            weakPtr
        ] (const TFuture<IFileSystemAsyncEndpointPtr>& f) mutable {
            // Copy instead of UnsafeExtractValue: this is a secondary
            // subscriber (TryConnect attached a logging subscriber to the
            // same future). Moving the value out races with the logging
            // callback when SetValue is still iterating callbacks on
            // another thread while Subscribe runs us synchronously here.
            IFileSystemAsyncEndpointPtr e = f.GetValue();

            if (!e) {
                if (auto self = weakPtr.lock()) {
                    //
                    // Failed connection attempt means that something might be
                    // wrong with the address. Resetting the address here -
                    // waiting for an update after one of the next requests gets
                    // processed by the main channel.
                    //
                    // Connection pool generation could be used here to avoid
                    // unneeded resets that may happen due to multiple
                    // concurrent failures and reconnect attempts but those are
                    // not a big issue - it will just slightly increase the
                    // percentage of the requests that go through the main
                    // channel if the number of connection attempts is high.
                    //

                    self->DoUpdate(
                        self->ActualFileSystemId,
                        {} /* host */,
                        0 /* port */);
                }

                TResponse errorResponse;
                errorResponse.MutableError()->SetCode(E_UNAVAILABLE);
                complete(nullptr, 0, std::move(errorResponse));
                return;
            }

            auto result = e->Send(std::move(req));
            result.Subscribe([
                complete = std::move(complete),
                ep = std::move(ep),
                e = std::move(e),
                generation
            ] (const TFuture<TResponse>& f) mutable {
                complete(std::move(e), generation, UnsafeExtractValue(f));
            });
        });

        STORAGE_TRACE("connecting:"
            << ": address=" << GetAddressDebugString()
            << ", fileSystemId=" << ActualFileSystemId);
        return true;
    }

private:
    TFuture<IFileSystemAsyncEndpointPtr> TryConnect()
    {
        TString host;
        ui16 port = 0;
        with_lock (Lock) {
            if (!Host || !Port) {
                return {};
            }

            host = Host;
            port = Port;
        }

        auto connection = Client->Connect(host, port);
        connection.Subscribe([
            Log = Log,
            host = std::move(host),
            port = port
        ] (const TFuture<IFileSystemAsyncEndpointPtr>& f) {
            if (f.GetValue()) {
                STORAGE_INFO("connected to host=" << host << ", port=" << port);
            } else {
                STORAGE_WARN("failed to connect to host=" << host
                    << ", port=" << port);
            }
        });

        return connection;
    }

    TString GetAddressDebugString() const
    {
        TString host;
        ui16 port = 0;
        with_lock(Lock) {
            host = Host;
            port = Port;
        }

        return TStringBuilder() << "[" << host << "]:" << port;
    }

    ui32 DoUpdate(
        const TString& actualFileSystemId,
        const TString& host,
        ui32 port)
    {
        ui32 generation = 0;
        with_lock (Lock) {
            if (Host != host || Port != port) {
                generation = EndpointPool->AddressChanged();
                STORAGE_INFO("updated side channel connection params"
                    << ": host=" << host
                    << ", port=" << port
                    << ", fileSystemId=" << actualFileSystemId
                    << ", generation=" << generation);
            }

            Host = host;
            Port = port;
        }

        return generation;
    }
};

using TFileSystemTCPSideChannelPtr = std::shared_ptr<TFileSystemTCPSideChannel>;

////////////////////////////////////////////////////////////////////////////////

class TTCPSideChannel: public ISideChannel
{
private:
    TAdaptiveLock Lock;

    THashMap<TString, TFileSystemTCPSideChannelPtr> Id2Channel;

    TLog Log;
    const IProfileLogPtr ProfileLog;
    const ITimerPtr Timer;
    std::shared_ptr<IFileSystemAsyncClient> Client;

public:
    TTCPSideChannel(
            ILoggingService& logging,
            IProfileLogPtr profileLog,
            ITimerPtr timer,
            std::shared_ptr<IFileSystemAsyncClient> client)
        : Log(logging.CreateLog("TCP_SIDE_CHANNEL"))
        , ProfileLog(std::move(profileLog))
        , Timer(std::move(timer))
        , Client(std::move(client))
    {}

private:
    //
    // Requests dispatched via the side channel bypass TStorageServiceActor,
    // so their profile log records are written by this completion hook.
    // The hook runs on the completion path strictly before the promise is
    // fulfilled - subscribing on the future instead would race with the
    // consumer which extracts the value destructively.
    //

    template <typename TResponse>
    auto MakeProfileLogHook(
        NProto::TProfileLogRequestInfo profileLogRequest,
        TString fileSystemId)
    {
        return [profileLog = ProfileLog,
                timer = Timer,
                fileSystemId = std::move(fileSystemId),
                profileLogRequest = std::move(profileLogRequest)] (
                   const TResponse& response) mutable
        {
            FinalizeProfileLogRequestInfo(profileLogRequest, response);
            NFuse::FinalizeProfileLogRequestInfo(
                std::move(profileLogRequest),
                timer->Now(),
                fileSystemId,
                response.GetError(),
                profileLog);
        };
    }

public:
    bool ExecuteRequest(
        TCallContextPtr callContext,
        std::shared_ptr<NProto::TReadDataRequest> request,
        TPromise<NProto::TReadDataResponse> response) override
    {
        Y_UNUSED(callContext);

        NProto::TProfileLogRequestInfo profileLogRequest;
        NFuse::InitProfileLogRequestInfo(
            profileLogRequest,
            EFileStoreRequest::ReadData,
            Timer->Now());
        InitProfileLogRequestInfo(profileLogRequest, *request);

        // Iovec base addresses are pointers in this process and cannot be
        // sent over the wire. Strip them from the request and copy data
        // from the response Buffer back into the original iovecs. The
        // holder is shared so that the iovecs can be swapped back into the
        // request if the dispatch is refused - the caller then forwards the
        // request to the main channel and it must not arrive corrupted.
        auto iovecs = std::make_shared<
            google::protobuf::RepeatedPtrField<NProto::TIovec>>();
        if (request->IovecsSize() > 0) {
            iovecs->Swap(request->MutableIovecs());
        }

        auto channel = AccessFileSystemChannel(*request);

        const bool dispatched = channel->Dispatch(
            *request,
            std::move(response),
            [](TRequest& req, const NProto::TReadDataRequest& body) {
                *req.MutableReadData() = body;
            },
            [iovecs](
                NProto::TReadDataResponse& resp,
                TResponse& r) mutable
            {
                resp = std::move(*r.MutableReadData());
                MoveBufferToIovecs(resp, *iovecs);
            },
            MakeProfileLogHook<NProto::TReadDataResponse>(
                std::move(profileLogRequest),
                request->GetFileSystemId()));

        if (!dispatched && !iovecs->empty()) {
            request->MutableIovecs()->Swap(iovecs.get());
        }

        return dispatched;
    }

    bool ExecuteRequest(
        TCallContextPtr callContext,
        std::shared_ptr<NProto::TWriteDataRequest> request,
        TPromise<NProto::TWriteDataResponse> response) override
    {
        Y_UNUSED(callContext);

        NProto::TProfileLogRequestInfo profileLogRequest;
        NFuse::InitProfileLogRequestInfo(
            profileLogRequest,
            EFileStoreRequest::WriteData,
            Timer->Now());
        InitProfileLogRequestInfo(profileLogRequest, *request);

        const ui64 iovecsSize = request->IovecsSize();
        const ui64 bufferOffset = request->GetBufferOffset();
        if (iovecsSize > 0 && bufferOffset > 0) {
            NProto::TWriteDataResponse errorResponse;
            *errorResponse.MutableError() = MakeError(
                E_ARGUMENT,
                TStringBuilder() << "BufferOffset=" << bufferOffset
                    << ", iovecsSize=" << iovecsSize << " are both nonzero");

            NFuse::FinalizeProfileLogRequestInfo(
                std::move(profileLogRequest),
                Timer->Now(),
                request->GetFileSystemId(),
                errorResponse.GetError(),
                ProfileLog);

            response.SetValue(std::move(errorResponse));
            return true;
        }

        auto channel = AccessFileSystemChannel(*request);

        return channel->Dispatch(
            *request,
            std::move(response),
            [](TRequest& req, const NProto::TWriteDataRequest& body) {
                auto& writeData = *req.MutableWriteData();
                writeData = body;

                // Iovec base addresses are pointers in this process and cannot
                // be sent over the wire. Materialize them into Buffer before
                // dispatching.
                if (writeData.IovecsSize() > 0) {
                    MoveIovecsToBuffer(writeData);
                }
            },
            [](NProto::TWriteDataResponse& resp, TResponse& r) {
                resp = std::move(*r.MutableWriteData());
            },
            MakeProfileLogHook<NProto::TWriteDataResponse>(
                std::move(profileLogRequest),
                request->GetFileSystemId()));
    }

    void Update(const NProto::TBackendInfo& backendInfo) override
    {
        auto channel = AccessFileSystemChannel(
            backendInfo.GetActualFileSystemId());

        channel->Update(backendInfo);
    }

private:

    TString MakeFileSystemId(const TString& mainFileSystemId, ui32 shardNo)
        const
    {
        // TODO(#5894): Properly obtain shardNo -> shardFileSystemId mapping.
        //  This code is a temporary hack intended to be used in the prototype.
        if (!shardNo) {
            return mainFileSystemId;
        }

        constexpr TStringBuf ShardNumPrefix = "_s";
        return TStringBuilder() << mainFileSystemId
            << ShardNumPrefix << shardNo;
    }

    TFileSystemTCPSideChannelPtr AccessFileSystemChannel(
        const TString& actualFileSystemId)
    {
        with_lock (Lock) {
            auto& channel = Id2Channel[actualFileSystemId];
            if (!channel) {
                STORAGE_INFO("initializing channel for fileSystemId="
                    << actualFileSystemId);
                channel = std::make_shared<TFileSystemTCPSideChannel>(
                    actualFileSystemId,
                    Log,
                    Client);
            }

            return channel;
        }
    }

    template <typename T>
    TFileSystemTCPSideChannelPtr AccessFileSystemChannel(const T& request)
    {
        //
        // A handleless request carries no handle to infer the shard from -
        // the shard is inferred from its NodeId, the same way the storage
        // service routes such requests.
        //

        const ui64 shardedId = request.GetHandle() == InvalidHandle
            ? request.GetNodeId()
            : request.GetHandle();

        auto fileSystemId = MakeFileSystemId(
            request.GetFileSystemId(),
            NStorage::ExtractShardNo(shardedId));

        return AccessFileSystemChannel(fileSystemId);
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

ISideChannelPtr CreateTCPSideChannel(
    ILoggingService& logging,
    IProfileLogPtr profileLog,
    ITimerPtr timer,
    std::shared_ptr<IFileSystemAsyncClient> client)
{
    return std::make_shared<TTCPSideChannel>(
        logging,
        std::move(profileLog),
        std::move(timer),
        std::move(client));
}

}   // namespace NCloud::NFileStore
