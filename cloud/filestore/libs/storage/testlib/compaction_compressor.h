#pragma once

#include "test_env.h"

#include <cloud/filestore/libs/storage/tablet/events/tablet_private.h>

#include <cloud/storage/core/libs/tablet/model/partial_blob_id.h>
#include <cloud/storage/core/protos/compression.pb.h>

#include <util/generic/hash.h>
#include <util/generic/size_literals.h>
#include <util/generic/string.h>

#include <functional>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

// Makes Compaction store its blobs compressed: the content is compressed chunk
// by chunk, the blob id is issued again with the new size and AddBlob gets the
// compression info. Temporary helper until compression handle exist
class TCompactionCompressor
{
public:
    static constexpr ui32 ChunkSize = 16_KB;

private:
    struct TBlob
    {
        TPartialBlobId BlobId;
        NCloud::NProto::TBlobCompressionInfo Info;
    };

    THashMap<TPartialBlobId, TBlob, TPartialBlobIdHash> Blobs;

    NActors::TTestActorRuntime::TEventObserverHolder WriteBlobObserver;
    NActors::TTestActorRuntime::TEventObserverHolder AddBlobObserver;

public:
    bool Enabled = true;
    std::function<void(TString&, NCloud::NProto::TBlobCompressionInfo&)> Spoil;

    explicit TCompactionCompressor(TTestEnv& env);

private:
    void OnWriteBlob(TEvIndexTabletPrivate::TEvWriteBlobRequest& msg);
    void OnAddBlob(TEvIndexTabletPrivate::TEvAddBlobRequest& msg);
};

// Every block has its own pattern, [64_KB, 80_KB) does not compress.
TString MakeCompressibleData(size_t size);

}   // namespace NCloud::NFileStore::NStorage
