#include "rdma_tablet_target.h"

#include "rdma_server_handler.h"

#include <cloud/filestore/libs/diagnostics/critical_events.h>
#include <cloud/filestore/libs/rdma/endpoint.h>
#include <cloud/filestore/libs/storage/api/components.h>

#include <cloud/storage/core/libs/common/ip_address.h>
#include <cloud/storage/core/libs/common/startable.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>
#include <cloud/storage/core/libs/kikimr/actorsystem.h>
#include <cloud/storage/core/libs/rdma/iface/server.h>

#include <util/datetime/base.h>
#include <util/generic/string.h>
#include <util/generic/yexception.h>
#include <util/string/builder.h>
#include <util/system/hostname.h>

namespace NCloud::NFileStore::NStorage {

namespace {

////////////////////////////////////////////////////////////////////////////////

const TString DefaultListenAddress = "::";
constexpr ui32 DefaultListenPort = 10021;

constexpr TDuration DefaultTabletRequestTimeout = TDuration::Minutes(1);

struct TRdmaTabletTargetConfig
{
    TString ListenAddress = DefaultListenAddress;
    ui32 ListenPort = DefaultListenPort;
};

////////////////////////////////////////////////////////////////////////////////

class TRdmaTabletTarget final
    : public IStartable
{
private:
    const TRdmaTabletTargetConfig Config;
    const ILoggingServicePtr Logging;
    const IActorSystemPtr ActorSystem;
    const NCloud::NStorage::NRdma::IServerPtr Server;
    const TRdmaTabletRegistryPtr Registry;

public:
    TRdmaTabletTarget(
            TRdmaTabletTargetConfig config,
            ILoggingServicePtr logging,
            IActorSystemPtr actorSystem,
            NCloud::NStorage::NRdma::IServerPtr server,
            TRdmaTabletRegistryPtr registry)
        : Config(std::move(config))
        , Logging(std::move(logging))
        , ActorSystem(std::move(actorSystem))
        , Server(std::move(server))
        , Registry(std::move(registry))
    {}

    void Start() override
    {
        NProto::TError error;
        try {
            Server->Start();
            error = StartRdmaTabletEndpoint(
                *Server,
                Config.ListenAddress,
                Config.ListenPort,
                Logging->CreateLog(
                    GetComponentName(TFileStoreComponents::RDMA)),
                CreateActorSystemRdmaEndpointHandler(ActorSystem, Registry));
        } catch (...) {
            error = MakeError(E_FAIL, CurrentExceptionMessage());
        }

        if (HasError(error)) {
            ReportTabletRdmaCritEvent(
                TStringBuilder()
                << "unable to start RDMA target: " << FormatError(error));

            Server->Stop();
        }
    }

    void Stop() override
    {
        Server->Stop();
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

NProto::TRdmaEndpoint GetRdmaTabletEndpoint(const NProto::TRdmaConfig& config)
{
    auto endpoint = config.GetTarget().GetEndpoint();

    auto address =
        FindInterfaceAddress(config.GetServer().GetSourceInterface());
    if (address) {
        endpoint.SetHost(std::move(address));
    }

    const auto& host = endpoint.GetHost();
    if (!host || IsWildcardIP(host)) {
        endpoint.SetHost(FQDNHostName());
    }

    if (!endpoint.GetPort()) {
        endpoint.SetPort(DefaultListenPort);
    }

    return endpoint;
}

TDuration GetRdmaTabletRequestTimeout(const NProto::TRdmaConfig& config)
{
    const auto& target = config.GetTarget();
    if (!target.HasTabletRequestTimeout()) {
        return DefaultTabletRequestTimeout;
    }

    return TDuration::MilliSeconds(target.GetTabletRequestTimeout());
}

IStartablePtr CreateRdmaTabletTarget(
    const NProto::TRdmaConfig& config,
    ILoggingServicePtr logging,
    IActorSystemPtr actorSystem,
    NCloud::NStorage::NRdma::IServerPtr server,
    TRdmaTabletRegistryPtr registry)
{
    const auto& target = config.GetTarget();
    const auto& endpoint = target.GetEndpoint();

    TRdmaTabletTargetConfig targetConfig;
    if (endpoint.GetHost()) {
        targetConfig.ListenAddress = endpoint.GetHost();
    }
    if (endpoint.GetPort()) {
        targetConfig.ListenPort = endpoint.GetPort();
    }

    return std::make_shared<TRdmaTabletTarget>(
        std::move(targetConfig),
        std::move(logging),
        std::move(actorSystem),
        std::move(server),
        std::move(registry));
}

}   // namespace NCloud::NFileStore::NStorage
