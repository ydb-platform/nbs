#include "factory.h"

#include <util/generic/map.h>
#include <util/string/subst.h>

#include <functional>

namespace NCloud::NFileStore::NClient {

////////////////////////////////////////////////////////////////////////////////

TCommandPtr NewAddClusterNodeCommand();
TCommandPtr NewAlterCommand();
TCommandPtr NewCreateCommand();
TCommandPtr NewDescribeCommand();
TCommandPtr NewDestroyCommand();
TCommandPtr NewKickEndpointCommand();
TCommandPtr NewListClusterNodesCommand();
TCommandPtr NewListEndpointsCommand();
TCommandPtr NewListFileStoresCommand();
TCommandPtr NewLnCommand();
TCommandPtr NewLsCommand();
TCommandPtr NewMkDirCommand();
TCommandPtr NewMountCommand();
TCommandPtr NewMvCommand();
TCommandPtr NewReadCommand();
TCommandPtr NewRemoveClusterNodeCommand();
TCommandPtr NewResizeCommand();
TCommandPtr NewRmCommand();
TCommandPtr NewStartEndpointCommand();
TCommandPtr NewStopEndpointCommand();
TCommandPtr NewTouchCommand();
TCommandPtr NewWriteCommand();
TCommandPtr NewExecuteActionCommand();
TCommandPtr NewCreateSessionCommand();
TCommandPtr NewResetSessionCommand();
TCommandPtr NewDestroySessionCommand();
TCommandPtr NewReadLinkCommand();
TCommandPtr NewStatCommand();
TCommandPtr NewSetNodeAttrCommand();
TCommandPtr NewFindGarbageCommand();
TCommandPtr NewForcedCompactionCommand();
TCommandPtr NewFindCommand();
TCommandPtr NewDiffCommand();
TCommandPtr NewDumpNodesCommand();
TCommandPtr NewPingCommand();
TCommandPtr NewDiagnoseFilesystemCommand();
TCommandPtr NewSetNodeXAttrCommand();
TCommandPtr NewGetNodeXAttrCommand();
TCommandPtr NewListNodeXAttrCommand();
TCommandPtr NewRemoveNodeXAttrCommand();
TCommandPtr NewAcquireLockCommand();
TCommandPtr NewReleaseLockCommand();
TCommandPtr NewTestLockCommand();
TCommandPtr NewCreateQuotaCommand();
TCommandPtr NewUpdateQuotaCommand();
TCommandPtr NewDeleteQuotaCommand();
TCommandPtr NewListQuotasCommand();

////////////////////////////////////////////////////////////////////////////////

using TFactoryFunc = std::function<TCommandPtr()>;
using TFactoryMap = TMap<TString, TFactoryFunc>;

static const TMap<TString, TFactoryFunc> Commands = {
    { "acquirelock", NewAcquireLockCommand },
    { "addclusternode", NewAddClusterNodeCommand },
    { "alter", NewAlterCommand },
    { "create", NewCreateCommand },
    { "createquota", NewCreateQuotaCommand },
    { "createsession", NewCreateSessionCommand },
    { "deletequota", NewDeleteQuotaCommand },
    { "describe", NewDescribeCommand },
    { "destroy", NewDestroyCommand },
    { "destroysession", NewDestroySessionCommand },
    { "diff", NewDiffCommand },
    { "dumpnodes", NewDumpNodesCommand },
    { "executeaction", NewExecuteActionCommand },
    { "find", NewFindCommand },
    { "findgarbage", NewFindGarbageCommand },
    { "forcedcompaction", NewForcedCompactionCommand },
    { "getnodexattr", NewGetNodeXAttrCommand },
    { "kickendpoint", NewKickEndpointCommand },
    { "listclusternodes", NewListClusterNodesCommand },
    { "listendpoints", NewListEndpointsCommand },
    { "listfilestores", NewListFileStoresCommand },
    { "listnodexattr", NewListNodeXAttrCommand },
    { "listquotas", NewListQuotasCommand },
    { "ln", NewLnCommand },
    { "ls", NewLsCommand },
    { "mkdir", NewMkDirCommand },
    { "mount", NewMountCommand },
    { "mv", NewMvCommand },
    { "read", NewReadCommand },
    { "readlink", NewReadLinkCommand },
    { "releaselock", NewReleaseLockCommand },
    { "removeclusternode", NewRemoveClusterNodeCommand },
    { "removenodexattr", NewRemoveNodeXAttrCommand },
    { "resetsession", NewResetSessionCommand },
    { "resize", NewResizeCommand },
    { "rm", NewRmCommand },
    { "setnodeattr", NewSetNodeAttrCommand },
    { "setnodexattr", NewSetNodeXAttrCommand },
    { "startendpoint", NewStartEndpointCommand },
    { "stat", NewStatCommand },
    { "stopendpoint", NewStopEndpointCommand },
    { "testlock", NewTestLockCommand },
    { "touch", NewTouchCommand },
    { "updatequota", NewUpdateQuotaCommand },
    { "write", NewWriteCommand },
    { "ping", NewPingCommand },
    { "diagnosefilesystem", NewDiagnoseFilesystemCommand },
};

////////////////////////////////////////////////////////////////////////////////

TString NormalizeCommand(TString name)
{
    name.to_lower();
    SubstGlobal(name, "-", TStringBuf{});
    SubstGlobal(name, "_", TStringBuf{});
    return name;
}

TCommandPtr GetCommand(const TString& name)
{
    if (const auto* func = Commands.FindPtr(name)) {
        return (*func)();
    }

    return nullptr;
}

TVector<TString> GetCommandNames()
{
    TVector<TString> names;
    names.reserve(Commands.size());

    for (const auto& kv: Commands) {
        names.push_back(kv.first);
    }

    return names;
}

}   // namespace NCloud::NFileStore::NClient
