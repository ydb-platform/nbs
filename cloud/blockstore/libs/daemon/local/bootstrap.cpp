#include "bootstrap.h"

#include "config_initializer.h"
#include "options.h"

#include <cloud/blockstore/libs/cells/iface/cell_manager.h>

#include <cloud/storage/core/libs/diagnostics/trace_serializer.h>

namespace NCloud::NBlockStore::NServer {

////////////////////////////////////////////////////////////////////////////////

TBootstrapLocal::TBootstrapLocal(IDeviceHandlerFactoryPtr deviceHandlerFactory)
    : TBootstrapBase(std::move(deviceHandlerFactory))
{}

TBootstrapLocal::~TBootstrapLocal()
{}

TConfigInitializerCommonPtr TBootstrapLocal::InitConfigs(int argc, char** argv)
{
    auto options = std::make_shared<TOptionsLocal>();
    options->Parse(argc, argv);
    ConfigInitializer = std::make_shared<TConfigInitializerLocal>(std::move(options));
    return ConfigInitializer;
}

void TBootstrapLocal::InitSpdk()
{
    // do nothing
}

void TBootstrapLocal::InitRdmaClient()
{
    // do nothing
}

void TBootstrapLocal::InitRdmaServer()
{
    // do nothing
}

void TBootstrapLocal::InitKikimrService()
{
    Y_ABORT("Not implemented");
}

void TBootstrapLocal::InitAuthService()
{
    // do nothing
}

void TBootstrapLocal::WarmupBSGroupConnections()
{
    // do nothing
}

void TBootstrapLocal::InitRdmaRequestServer()
{
    // do nothing
}

ITraceSerializerPtr TBootstrapLocal::GetTraceSerializer()
{
    return CreateTraceSerializerStub();
}

void TBootstrapLocal::SetupCellManager(IBlockStorePtr cellDataService)
{
    CellManager = NCells::CreateCellManagerStub(std::move(cellDataService));
}

void TBootstrapLocal::SetupCellProxy()
{
    // no actor system here
}

void TBootstrapLocal::SetupCellMonitoringActor()
{
    // no actor system here
}

IBlockStorePtr TBootstrapLocal::WrapServiceForInterCellForward(
    IBlockStorePtr authorized,
    IBlockStorePtr trusted,
    NCells::ECellIngress ingress)
{
    // cells are disabled in the local daemon
    Y_UNUSED(trusted);
    Y_UNUSED(ingress);
    return authorized;
}

TProgramShouldContinue& TBootstrapLocal::GetShouldContinue()
{
    return ShouldContinue;
}

}   // namespace NCloud::NBlockStore::NServer
