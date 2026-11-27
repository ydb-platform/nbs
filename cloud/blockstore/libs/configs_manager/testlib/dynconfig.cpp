#include "dynconfig.h"

#include <cloud/blockstore/libs/config/blockstore_config_management.h>
#include <cloud/blockstore/libs/configs_manager/events.h>

#include <contrib/ydb/core/testlib/actors/test_runtime.h>

#include <library/cpp/testing/unittest/registar.h>

#include <utility>

namespace NCloud::NBlockStore::NTestDynconfig {

////////////////////////////////////////////////////////////////////////////////

// Publish the initial draft with supplied or newly created ICB controls.
TTestBlockstoreConfigProvider::TTestBlockstoreConfigProvider(
    NProto::TBlockstoreConfig config,
    NStorage::TStorageConfigControlsPtr controls)
    : Config(std::move(config))
    , StorageConfig(
          controls ? std::make_shared<NStorage::TStorageConfig>(
                         Config.GetStorageService(),
                         nullptr,
                         std::move(controls))
                   : std::make_shared<NStorage::TStorageConfig>(
                         Config.GetStorageService(),
                         nullptr))
    , Holder(BuildPublication())
{}

IBlockstoreConfigPtr TTestBlockstoreConfigProvider::Get() const
{
    return Holder.Get();
}

void TTestBlockstoreConfigProvider::Publish()
{
    Holder.Set(BuildPublication());
}

IBlockstoreConfigMutablePtr TTestBlockstoreConfigProvider::BuildPublication()
{
    auto config = MakeBlockstoreConfig(
        Config,
        StorageConfig,
        /*extraParameters=*/{});

    const auto storageConfig = config->GetStorageConfig();

    StorageConfig->SetRwStorageAndFeaturesConfig(
        *storageConfig->GetStorageConfigProto(),
        storageConfig->GetFeaturesConfig());

    return config;
}

void SendDynconfigTo(
    NActors::TTestActorRuntime& runtime,
    NActors::TActorId actorId,
    IBlockstoreConfigGetterPtr provider)
{
    UNIT_ASSERT_C(provider, "Dynamic configuration provider is null");
    SendDynconfigTo(runtime, actorId, provider->Get());
}

void SendDynconfigTo(
    NActors::TTestActorRuntime& runtime,
    NActors::TActorId actorId,
    IBlockstoreConfigPtr config)
{
    // Validate the notification inputs before allocating its sender.
    UNIT_ASSERT_C(actorId, "Dynamic configuration recipient is empty");
    UNIT_ASSERT_C(config, "Dynamic configuration is null");

    // Send the exact snapshot without waiting for a consumer reply.
    runtime.Send(new NActors::IEventHandle(
        actorId,
        runtime.AllocateEdgeActor(),
        new TEvConfigsManager::TEvConfigChanged(std::move(config))));
}

}   // namespace NCloud::NBlockStore::NTestDynconfig
