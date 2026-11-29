#pragma once

#include "public.h"

#include "buffer.h"

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/public.h>
#include <cloud/storage/core/libs/common/startable.h>
#include <cloud/storage/core/libs/diagnostics/public.h>

#include <util/datetime/base.h>
#include <util/generic/string.h>

namespace NCloud::NStorage::NRdma {

////////////////////////////////////////////////////////////////////////////////

struct TServerConfig
{
    ui32 Backlog = 10;
    ui32 QueueSize = 10;
    // Keep sync with MaxBufferSize in cloud/storage/core/libs/rdma/iface/client.h
    ui32 MaxBufferSize = 4_MB + 4_KB;
    TDuration KeepAliveTimeout = TDuration::Seconds(10);
    EWaitMode WaitMode = EWaitMode::Poll;
    ui32 PollerThreads = 1;
    bool StrictValidation = false;
    ui64 MaxInflightBytes = Max<ui64>();
    TDuration AdaptiveWaitSleepDelay = TDuration::MilliSeconds(10);
    TDuration AdaptiveWaitSleepDuration = TDuration::MicroSeconds(100);
    ui8 IpTypeOfService = 0;
    TString SourceInterface;
    bool VerbsQP = false;
    TBufferPoolConfig BufferPool;
    ui32 SendQueueSize = 0;
    ui32 RecvQueueSize = 0;
    ui8 QpTimeout = 14;         // ~67ms
    ui8 QpRetryCount = 7;       // QpTimeout * QpRetryCount = ~470ms
    ui8 QpMinRnrTimer = 12;     // ~640us
    ui8 QpRnrRetryCount = 7;    // inf
    ui32 MaxEagerRequestBytes = 0;
    ui32 MaxEagerResponseBytes = 0;
    ui16 MaxInlineResponseBytes = 0;

    TServerConfig();

    void Validate(TLog& log);

    void DumpHtml(IOutputStream& out) const;
};

////////////////////////////////////////////////////////////////////////////////

struct IServerHandler
{
    virtual ~IServerHandler() = default;

    virtual TCallContextBasePtr CreateCallContext() = 0;

    virtual void HandleRequest(
        void* context,
        TCallContextBasePtr callContext,
        TStringBuf in,
        TStringBuf out) = 0;
};

////////////////////////////////////////////////////////////////////////////////

struct IServerConnectionHandler
{
    virtual ~IServerConnectionHandler() = default;

    // Ready for I/O.
    virtual void HandleConnected() = 0;
    // Follows HandleConnected. Not called for the connections closed by
    // IServer::Stop.
    virtual void HandleDisconnected() = 0;
};

////////////////////////////////////////////////////////////////////////////////

struct TServerConnection
{
    IServerHandlerPtr RequestHandler;
    // may be empty
    IServerConnectionHandlerPtr ConnectionHandler;
};

////////////////////////////////////////////////////////////////////////////////

struct IServerEndpointHandler
{
    virtual ~IServerEndpointHandler() = default;

    // Called for every connect request with the data the client passed to
    // IClient::StartEndpoint. The returned handlers serve the connection. An
    // error rejects the connection.
    virtual TResultOrError<TServerConnection> HandleConnect(
        TStringBuf externalData) = 0;
};

////////////////////////////////////////////////////////////////////////////////

struct IServerEndpoint
{
    virtual ~IServerEndpoint() = default;

    virtual void SendResponse(void* context, size_t responseBytes) = 0;
    virtual void SendError(void* context, ui32 error, TStringBuf message) = 0;
};

////////////////////////////////////////////////////////////////////////////////

struct IServer
    : public IStartable
{
    virtual ~IServer() = default;

    virtual IServerEndpointPtr StartEndpoint(
        TString host,
        ui32 port,
        IServerHandlerPtr handler) = 0;

    virtual IServerEndpointPtr StartEndpoint(
        TString host,
        ui32 port,
        IServerEndpointHandlerPtr endpointHandler) = 0;

    virtual void DumpHtml(IOutputStream& out) const = 0;
};

}   // namespace NCloud::NStorage::NRdma
