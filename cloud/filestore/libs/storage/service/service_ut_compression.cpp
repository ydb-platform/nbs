#include "service.h"

#include <cloud/filestore/libs/storage/api/ss_proxy.h>
#include <cloud/filestore/libs/storage/testlib/compaction_compressor.h>
#include <cloud/filestore/libs/storage/testlib/service_client.h>
#include <cloud/filestore/libs/storage/testlib/tablet_client.h>
#include <cloud/filestore/libs/storage/testlib/test_env.h>

#include <contrib/ydb/core/base/blobstorage.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/size_literals.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;
using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 ChunkSize = TCompactionCompressor::ChunkSize;

NProto::TStorageConfig MakeStorageConfig()
{
    NProto::TStorageConfig config;
    config.SetTwoStageReadEnabled(true);
    return config;
}

// A file of a filesystem with two-stage read. Compact() moves its data to one
// compressed blob.
struct TTestFile
{
    const TString FileSystemId = "test";
    const TString Data = MakeCompressibleData(256_KB);

    TTestEnv Env;
    TCompactionCompressor Compressor;
    ui32 NodeIdx;
    TServiceClient Service;
    ui64 TabletId = 0;
    THeaders Headers;
    ui64 NodeId = 0;
    ui64 Handle = 0;

    // One response per request if the read actor reads the blobs by itself.
    // Two more if it falls back to ReadData: the tablet replies to the tablet
    // proxy and the proxy replies to the read actor.
    ui32 ReadDataResponses = 0;

    TTestFile()
        : Env({}, MakeStorageConfig())
        , Compressor(Env)
        , NodeIdx(Env.AddDynamicNode())
        , Service(Env.GetRuntime(), NodeIdx)
    {
        auto& runtime = Env.GetRuntime();

        using TDescribe = TEvSSProxy::TEvDescribeFileStoreResponse;
        auto describeObserver = runtime.AddObserver<TDescribe>(
            [&] (TDescribe::TPtr& ev) {
                const auto& desc =
                    ev->Get()->PathDescription.GetFileStoreDescription();
                TabletId = desc.GetIndexTabletId();
            });

        Service.CreateFileStore(FileSystemId, 1000);
        Headers = Service.InitSession(FileSystemId, "client");
        UNIT_ASSERT(TabletId);

        NodeId = Service
            .CreateNode(Headers, TCreateNodeArgs::File(RootNodeId, "file"))
            ->Record.GetNode()
            .GetId();
        Handle = Service
            .CreateHandle(
                Headers,
                FileSystemId,
                NodeId,
                "",
                TCreateHandleArgs::RDWR)
            ->Record.GetHandle();

        Write(0, Data);

        runtime.SetEventFilter(
            [&] (TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) {
                if (event->GetTypeRewrite() == TEvService::EvReadDataResponse)
                {
                    ++ReadDataResponses;
                }
                return false;
            });
    }

    void Compact()
    {
        TIndexTabletClient tablet(
            Env.GetRuntime(),
            NodeIdx,
            TabletId,
            {} /* config */,
            false /* updateConfig */);

        const ui32 rangeId = GetMixedRangeIndex(NodeId, 0);
        tablet.Compaction(rangeId);

        const auto response = tablet.DumpCompactionRange(rangeId);
        UNIT_ASSERT_VALUES_EQUAL(1, response->Blobs.size());
        UNIT_ASSERT(response->Blobs[0].CompressionInfo);
    }

    void Write(ui64 offset, const TString& data)
    {
        Service.WriteData(Headers, FileSystemId, NodeId, Handle, offset, data);
    }

    auto SendAndRecvRead(ui64 offset, ui64 len)
    {
        return Service.SendAndRecvReadData(
            Headers,
            FileSystemId,
            NodeId,
            Handle,
            offset,
            len);
    }

    TString Read(ui64 offset, ui64 len)
    {
        const auto response = SendAndRecvRead(offset, len);
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            response->GetErrorReason());
        return response->Record.GetBuffer();
    }
};

void CheckData(TTestFile& file, const TString& data, ui64 offset, ui64 len)
{
    UNIT_ASSERT_C(
        data.substr(offset, len) == file.Read(offset, len),
        "offset " << offset << ", len " << len);
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TStorageServiceCompressionTest)
{
    Y_UNIT_TEST(ShouldReadCompressedBlobs)
    {
        TTestFile file;
        file.Compact();

        CheckData(file, file.Data, 0, 256_KB);
        CheckData(file, file.Data, 0, 4_KB);
        CheckData(file, file.Data, 252_KB, 4_KB);
        // the end of a compressed chunk and the beginning of a raw one
        CheckData(file, file.Data, 60_KB, 8_KB);
        CheckData(file, file.Data, 64_KB, 16_KB);
        CheckData(file, file.Data, 100_KB + 123, 30_KB);
        CheckData(file, file.Data, 5, 1);

        UNIT_ASSERT_VALUES_EQUAL(7, file.ReadDataResponses);
    }

    Y_UNIT_TEST(ShouldReadCompressedBlobsAroundFreshData)
    {
        TTestFile file;
        file.Compact();

        auto data = file.Data;
        const auto write = [&] (ui64 offset, const TString& patch) {
            file.Write(offset, patch);
            memcpy(data.begin() + offset, patch.data(), patch.size());
        };

        // a fresh block and fresh bytes split the ranges of the blob
        write(32_KB, TString(4_KB, 'x'));
        write(100_KB + 100, TString(10, 'y'));

        CheckData(file, data, 0, 256_KB);
        CheckData(file, data, 96_KB, 16_KB);

        UNIT_ASSERT_VALUES_EQUAL(2, file.ReadDataResponses);
    }

    Y_UNIT_TEST(ShouldFallbackToReadDataIfBlobIsNotRead)
    {
        TTestFile file;
        file.Compact();

        bool failed = false;
        using TGetResult = TEvBlobStorage::TEvGetResult;
        auto observer = file.Env.GetRuntime().AddObserver<TGetResult>(
            [&] (TGetResult::TPtr& ev) {
                if (!failed) {
                    ev->Get()->Responses[0].Status = NKikimrProto::ERROR;
                    failed = true;
                }
            });

        CheckData(file, file.Data, 0, 256_KB);
        UNIT_ASSERT(failed);
        UNIT_ASSERT_VALUES_EQUAL(3, file.ReadDataResponses);
    }

    Y_UNIT_TEST(ShouldFallbackToReadDataIfChunkIsCorrupted)
    {
        TTestFile file;
        file.Compressor.Spoil = [] (TString& content, auto&) {
            // the header of the first chunk
            memset(content.begin(), 0xFF, 8);
        };
        file.Compact();

        // the tablet does not decompress the chunk either
        UNIT_ASSERT_VALUES_EQUAL(
            E_IO,
            file.SendAndRecvRead(0, 4_KB)->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(3, file.ReadDataResponses);

        // the other chunks do not depend on the corrupted one
        file.ReadDataResponses = 0;
        CheckData(file, file.Data, ChunkSize, 256_KB - ChunkSize);
        UNIT_ASSERT_VALUES_EQUAL(1, file.ReadDataResponses);
    }

    Y_UNIT_TEST(ShouldFallbackToReadDataIfCompressionInfoIsInvalid)
    {
        TTestFile file;
        file.Compressor.Spoil = [] (TString&, auto& info) {
            // the chunks do not add up to the blob size any more
            info.MutableCompressedChunkSizes()->RemoveLast();
        };
        file.Compact();

        UNIT_ASSERT_VALUES_EQUAL(
            E_IO,
            file.SendAndRecvRead(0, 4_KB)->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(3, file.ReadDataResponses);
    }
}

}   // namespace NCloud::NFileStore::NStorage
