#pragma once

#include "public.h"

#include <cloud/blockstore/config/cells.pb.h>
#include <cloud/blockstore/libs/client/config.h>
#include <cloud/blockstore/libs/diagnostics/dumpable.h>

#include <util/datetime/base.h>
#include <util/generic/hash.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/stream/output.h>

namespace NCloud::NBlockStore::NCells {

////////////////////////////////////////////////////////////////////////////////

class TCellConfig;

// RDMA and IC V2 keep a connection to the host and report its state through
// a handler, which is what the gRPC data fallback and the moves away from a
// host whose link will not come up are built on. gRPC has nothing to report.
inline bool UsesEndpointHandler(NProto::ECellDataTransport transport)
{
    return transport == NProto::CELL_DATA_TRANSPORT_RDMA ||
           transport == NProto::CELL_DATA_TRANSPORT_ICV2;
}

struct TCellHostConfig
{
private:
    ui32 GrpcPort = 0;
    ui32 SecureGrpcPort = 0;
    ui32 RdmaPort = 0;
    ui32 NbdPort = 0;
    TString Fqdn;
    TString CellId;
    ui32 IcV2Port = 0;
    NProto::ECellDataTransport Transport = NProto::CELL_DATA_TRANSPORT_UNSET;
    bool GrpcDataFallbackEnabled = false;
    TDuration EndpointSettleTime;

public:
    TCellHostConfig(
        const NProto::TCellHostConfig& hostConfig,
        const TCellConfig& cellConfig);

    TCellHostConfig() = default;

    const TString& GetCellId() const;

    ui32 GetIcV2Port() const
    {
        return IcV2Port;
    }

    ui32 GetGrpcPort() const
    {
        return GrpcPort;
    }

    ui32 GetSecureGrpcPort() const
    {
        return SecureGrpcPort;
    }

    ui32 GetRdmaPort() const
    {
        return RdmaPort;
    }

    ui32 GetNbdPort() const
    {
        return NbdPort;
    }

    bool GetGrpcDataFallbackEnabled() const
    {
        return GrpcDataFallbackEnabled;
    }

    TDuration GetEndpointSettleTime() const
    {
        return EndpointSettleTime;
    }

    TString GetFqdn() const
    {
        return Fqdn;
    }

    void SetTransport(NProto::ECellDataTransport transport);

    NProto::ECellDataTransport GetTransport() const
    {
        return Transport;
    }
};

////////////////////////////////////////////////////////////////////////////////

using TConfiguredHostsByFqdn = THashMap<TString, TCellHostConfig>;

class TCellConfig: public IDumpable
{
private:
    struct TImpl;
    std::unique_ptr<TImpl> Impl;

public:
    explicit TCellConfig(NProto::TCellConfig config = {});
    ~TCellConfig() override;

    [[nodiscard]] const NProto::TCellConfig& GetCellConfig() const;

    [[nodiscard]] TString GetCellId() const;
    [[nodiscard]] ui32 GetGrpcPort() const;
    [[nodiscard]] ui32 GetIcV2Port() const;
    [[nodiscard]] ui32 GetSecureGrpcPort() const;
    [[nodiscard]] ui32 GetRdmaPort() const;
    [[nodiscard]] ui32 GetNbdPort() const;
    [[nodiscard]] NProto::ECellDataTransport GetTransport() const;
    [[nodiscard]] bool GetGrpcDataFallbackEnabled() const;
    [[nodiscard]] TDuration GetEndpointSettleTime() const;
    [[nodiscard]] TDuration GetHostPingPeriod() const;
    [[nodiscard]] TDuration GetHostPingTimeout() const;
    [[nodiscard]] const TConfiguredHostsByFqdn& GetHosts() const;
    [[nodiscard]] ui32 GetDescribeVolumeHostCount() const;
    [[nodiscard]] ui32 GetMinCellConnections() const;

    void Dump(IOutputStream& out) const override;
    void DumpHtml(IOutputStream& out) const override;
};

////////////////////////////////////////////////////////////////////////////////

using TCellConfigByCellId = THashMap<TString, TCellConfigPtr>;

////////////////////////////////////////////////////////////////////////////////

class TCellsIcV2Config: public IDumpable
{
private:
    struct TImpl;
    std::unique_ptr<TImpl> Impl;

public:
    explicit TCellsIcV2Config(NProto::TCellsIcV2Config config);
    ~TCellsIcV2Config() override;

    [[nodiscard]] const NProto::TCellsIcV2Config& GetIcV2Config() const;

    [[nodiscard]] bool GetEnabled() const;
    [[nodiscard]] TString GetListenAddress() const;
    [[nodiscard]] ui32 GetPort() const;
    [[nodiscard]] bool GetEnableXdc() const;
    [[nodiscard]] TDuration GetHandshakeTimeout() const;
    [[nodiscard]] bool GetChecksumEvents() const;
    [[nodiscard]] ui32 GetMaxIncomingConnections() const;
    [[nodiscard]] ui32 GetMaxOutgoingConnections() const;
    [[nodiscard]] ui32 GetMaxOutgoingInflightRequests() const;
    [[nodiscard]] ui64 GetMaxOutgoingInflightBytes() const;
    [[nodiscard]] ui32 GetMaxIncomingInflightRequests() const;
    [[nodiscard]] ui64 GetMaxIncomingInflightBytes() const;
    [[nodiscard]] ui64 GetMaxTotalOutputQueueBytes() const;
    [[nodiscard]] ui32 GetNetworkIoThreads() const;
    [[nodiscard]] ui32 GetOutgoingCompletionThreads() const;
    [[nodiscard]] ui32 GetIncomingRequestThreads() const;
    [[nodiscard]] TDuration GetWorkerSpinTimeout() const;

    void Dump(IOutputStream& out) const override;
    void DumpHtml(IOutputStream& out) const override;
};

////////////////////////////////////////////////////////////////////////////////

class TCellsConfig: public IDumpable
{
private:
    struct TImpl;
    std::unique_ptr<TImpl> Impl;

public:
    explicit TCellsConfig(NProto::TCellsConfig config = {});
    ~TCellsConfig() override;

    [[nodiscard]] const NProto::TCellsConfig& GetCellsConfig() const;

    [[nodiscard]] TString GetCellId() const;
    [[nodiscard]] const TCellConfigByCellId& GetCells() const;
    [[nodiscard]] TDuration GetDescribeVolumeTimeout() const;
    [[nodiscard]] const NClient::TClientAppConfig& GetGrpcClientConfig() const;
    [[nodiscard]] const TCellsIcV2Config& GetIcV2Config() const;
    [[nodiscard]] ui32 GetRdmaTransportWorkers() const;
    [[nodiscard]] bool GetCellsEnabled() const;

    void Dump(IOutputStream& out) const override;
    void DumpHtml(IOutputStream& out) const override;
};

}   // namespace NCloud::NBlockStore::NCells
