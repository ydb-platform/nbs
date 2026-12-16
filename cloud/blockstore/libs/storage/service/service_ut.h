#pragma once

#include <cloud/blockstore/config/storage.pb.h>
#include <cloud/blockstore/libs/diagnostics/public.h>

#include <cloud/blockstore/libs/storage/core/manually_preempted_volumes.h>

#include <cloud/blockstore/libs/storage/testlib/service_client.h>
#include <cloud/blockstore/libs/storage/testlib/test_env.h>

#include <cloud/storage/core/config/features.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/datetime/base.h>
#include <util/generic/hash.h>
#include <util/generic/string.h>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

TDiagnosticsConfigPtr CreateTestDiagnosticsConfig();

ui32 SetupTestEnv(TTestEnv& env);
ui32 SetupTestEnv(
    TTestEnv& env,
    NProto::TStorageServiceConfig storageServiceConfig,
    NProto::TFeaturesConfig featuresConfig = {});

ui32 SetupTestEnvWithCellId(TTestEnv& env, TString cellId);

// Give each cell its own SchemeShard directory so disk names can overlap.
ui32 CreateCellNode(
    TTestEnv& env,
    const TString& cellId,
    NProto::TStorageServiceConfig config = {});

// Only the transport is mocked. Requests run on the destination service.
void InitializeCellProxy(
    TServiceClient& service,
    NActors::TTestActorRuntime& runtime,
    THashMap<TString, ui32> cellNodes);

ui32 SetupTestEnvWithMultipleMount(
    TTestEnv& env,
    TDuration inactivateTimeout);

ui32 SetupTestEnvWithAllowVersionInModifyScheme(TTestEnv& env);

ui32 SetupTestEnvWithManuallyPreemptedVolumes(
    TTestEnv& env,
    NProto::TStorageServiceConfig storageServiceConfig,
    TVector<std::pair<TString, TInstant>> volumes);

ui32 SetupTestEnvWithManuallyPreemptedVolumes(
    TTestEnv& env,
    NProto::TStorageServiceConfig storageServiceConfig,
    TManuallyPreemptedVolumesPtr manuallyPreemptedVolumes);

TString GetBlockContent(char fill, size_t size = DefaultBlockSize);

NKikimrBlockStore::TVolumeConfig GetVolumeConfig(
    TServiceClient& service,
    const TString& diskId);

}   // namespace NCloud::NBlockStore::NStorage
