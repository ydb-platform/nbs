#pragma once

#include <cloud/storage/core/libs/rdma/iface/server.h>

#include <util/generic/string.h>

#include <functional>
#include <memory>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

// In-process stand-in for the shared RDMA server: keeps the handler passed to
// StartEndpoint(), connects clients to it and reports the endpoint replies
// through callbacks.
class TTestRdmaServer final
    : public NCloud::NStorage::NRdma::IServer
{
public:
    using TResponseCallback =
        std::function<void(void* context, size_t responseBytes)>;
    using TErrorCallback =
        std::function<void(void* context, ui32 error, TStringBuf message)>;

private:
    class TEndpoint;

    std::shared_ptr<TEndpoint> Endpoint;
    NCloud::NStorage::NRdma::IServerEndpointHandlerPtr EndpointHandler;
    TString Host;
    ui32 Port = 0;

public:
    TTestRdmaServer(TResponseCallback onResponse, TErrorCallback onError);

    NCloud::NStorage::NRdma::IServerEndpointPtr StartEndpoint(
        TString host,
        ui32 port,
        NCloud::NStorage::NRdma::IServerHandlerPtr handler) override;

    NCloud::NStorage::NRdma::IServerEndpointPtr StartEndpoint(
        TString host,
        ui32 port,
        NCloud::NStorage::NRdma::IServerEndpointHandlerPtr endpointHandler)
        override;

    void Start() override;
    void Stop() override;
    void DumpHtml(IOutputStream& out) const override;

    bool HasEndpoint() const;
    const TString& GetHost() const;
    ui32 GetPort() const;

    // Passes a connect request with externalData to the endpoint handler, as
    // the real server does. Returns the request handler of the connection.
    TResultOrError<NCloud::NStorage::NRdma::IServerHandlerPtr> Connect(
        TStringBuf externalData) const;
};

}   // namespace NCloud::NFileStore::NStorage
