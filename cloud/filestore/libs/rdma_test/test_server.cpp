#include "test_server.h"

namespace NCloud::NFileStore::NStorage {

using namespace NCloud::NStorage::NRdma;

////////////////////////////////////////////////////////////////////////////////

class TTestRdmaServer::TEndpoint final
    : public IServerEndpoint
{
private:
    const TResponseCallback OnResponse;
    const TErrorCallback OnError;

public:
    TEndpoint(TResponseCallback onResponse, TErrorCallback onError)
        : OnResponse(std::move(onResponse))
        , OnError(std::move(onError))
    {}

    void SendResponse(void* context, size_t responseBytes) override
    {
        OnResponse(context, responseBytes);
    }

    void SendError(void* context, ui32 error, TStringBuf message) override
    {
        OnError(context, error, message);
    }
};

////////////////////////////////////////////////////////////////////////////////

TTestRdmaServer::TTestRdmaServer(
        TResponseCallback onResponse,
        TErrorCallback onError)
    : Endpoint(std::make_shared<TEndpoint>(
          std::move(onResponse),
          std::move(onError)))
{}

IServerEndpointPtr TTestRdmaServer::StartEndpoint(
    TString host,
    ui32 port,
    IServerHandlerPtr handler)
{
    Y_UNUSED(host);
    Y_UNUSED(port);
    Y_UNUSED(handler);
    Y_ABORT("an endpoint without an endpoint handler is not supported");
}

IServerEndpointPtr TTestRdmaServer::StartEndpoint(
    TString host,
    ui32 port,
    IServerEndpointHandlerPtr endpointHandler)
{
    Host = std::move(host);
    Port = port;
    EndpointHandler = std::move(endpointHandler);
    return Endpoint;
}

void TTestRdmaServer::Start()
{}

void TTestRdmaServer::Stop()
{}

void TTestRdmaServer::DumpHtml(IOutputStream& out) const
{
    Y_UNUSED(out);
}

bool TTestRdmaServer::HasEndpoint() const
{
    return EndpointHandler != nullptr;
}

const TString& TTestRdmaServer::GetHost() const
{
    return Host;
}

ui32 TTestRdmaServer::GetPort() const
{
    return Port;
}

TResultOrError<IServerHandlerPtr> TTestRdmaServer::Connect(
    TStringBuf externalData) const
{
    Y_ABORT_UNLESS(EndpointHandler, "the endpoint is not started");

    auto [connection, error] = EndpointHandler->HandleConnect(externalData);
    if (HasError(error)) {
        return error;
    }

    if (!connection.RequestHandler) {
        return MakeError(E_INVALID_STATE, "no handler for the connection");
    }

    return std::move(connection.RequestHandler);
}

}   // namespace NCloud::NFileStore::NStorage
