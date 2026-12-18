#include <cloud/filestore/libs/service/request.h>
#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NFileStore {

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TProtoMessagePrinterTest)
{
    Y_UNIT_TEST(ShouldTruncateRepeatedFieldsAndPreserveOriginal)
    {
        NProtoPrivate::TGetFileSystemTopologyResponse response;
        response.SetShardNo(7);
        response.SetMainFileSystemId("main");
        for (int i = 0; i < 100; ++i) {
            response.AddShardFileSystemIds("shard-" + ToString(i));
            response.MutableShardTopology()->AddShards()->SetShardId(
                "shard-" + ToString(i));
        }

        TProtoMessagePrinter printer(2);
        printer.RegisterTruncatedRepeatedField(
            NProtoPrivate::TGetFileSystemTopologyResponse::descriptor()
                ->FindFieldByName("ShardFileSystemIds"));
        printer.RegisterTruncatedRepeatedField(
            NProtoPrivate::TShardTopology::descriptor()->FindFieldByName(
                "Shards"));
        const auto shortText = printer.ToString(response);
        UNIT_ASSERT_STRING_CONTAINS(
            shortText,
            "ShardFileSystemIds: \"shard-0\" ShardFileSystemIds: \"shard-1\"");
        UNIT_ASSERT_STRING_CONTAINS(shortText, "<98 more ShardFileSystemIds>");
        UNIT_ASSERT_STRING_CONTAINS(
            shortText,
            "Shards { ShardId: \"shard-0\" } Shards { ShardId: \"shard-1\" } "
            "<98 more Shards>");
        UNIT_ASSERT_STRING_CONTAINS(shortText, "ShardNo: 7");
        UNIT_ASSERT_STRING_CONTAINS(shortText, "MainFileSystemId: \"main\"");
        UNIT_ASSERT(!shortText.Contains("shard-2"));
        UNIT_ASSERT_C(shortText.size() < 1000, shortText.size());
        UNIT_ASSERT_VALUES_EQUAL(100, response.ShardFileSystemIdsSize());
        UNIT_ASSERT_VALUES_EQUAL(100, response.GetShardTopology().ShardsSize());
    }

    Y_UNIT_TEST(ShouldKeepSmallRepeatedFieldsComplete)
    {
        NProtoPrivate::TGetFileSystemTopologyResponse response;
        response.AddShardFileSystemIds("shard-0");
        response.AddShardFileSystemIds("shard-1");

        TProtoMessagePrinter printer(2);
        printer.RegisterTruncatedRepeatedField(
            NProtoPrivate::TGetFileSystemTopologyResponse::descriptor()
                ->FindFieldByName("ShardFileSystemIds"));
        UNIT_ASSERT_VALUES_EQUAL(
            TProtoMessagePrinter().ToString(response),
            printer.ToString(response));
        UNIT_ASSERT_STRING_CONTAINS(printer.ToString(response), "shard-1");
    }

    Y_UNIT_TEST(ShouldTreatZeroLimitAsUnlimited)
    {
        NProtoPrivate::TGetFileSystemTopologyResponse response;
        for (int i = 0; i < 10; ++i) {
            response.AddShardFileSystemIds("shard-" + ToString(i));
        }

        TProtoMessagePrinter printer(0);
        printer.RegisterTruncatedRepeatedField(
            NProtoPrivate::TGetFileSystemTopologyResponse::descriptor()
                ->FindFieldByName("ShardFileSystemIds"));
        UNIT_ASSERT_VALUES_EQUAL(
            TProtoMessagePrinter().ToString(response),
            printer.ToString(response));
    }

    Y_UNIT_TEST(ShouldTruncateListFileStoresResponse)
    {
        NProto::TListFileStoresResponse response;
        for (int i = 0; i < 100; ++i) {
            response.AddFileStores("fs-" + ToString(i));
        }

        TProtoMessagePrinter printer;
        printer.RegisterTruncatedRepeatedField(
            NProto::TListFileStoresResponse::descriptor()->FindFieldByName(
                "FileStores"));

        const auto text = printer.ToString(response);
        UNIT_ASSERT_STRING_CONTAINS(
            text,
            "FileStores: \"fs-0\" FileStores: \"fs-1\" FileStores: \"fs-2\" "
            "FileStores: \"fs-3\" FileStores: \"fs-4\" <95 more FileStores>");
        UNIT_ASSERT(!text.Contains("fs-5"));
    }
}

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TCalculateByteCountTest)
{
    Y_UNIT_TEST(ShouldReturnLengthForReadData)
    {
        NProto::TReadDataRequest request;
        request.SetLength(4096);

        UNIT_ASSERT_VALUES_EQUAL(4096, CalculateByteCount(request));
    }

    Y_UNIT_TEST(ShouldReturnBufferSizeForWriteDataWithBuffer)
    {
        NProto::TWriteDataRequest request;
        request.SetBuffer("hello world");

        UNIT_ASSERT_VALUES_EQUAL(11, CalculateByteCount(request));
    }

    Y_UNIT_TEST(ShouldSumIovecLengthsForWriteDataWithIovecs)
    {
        NProto::TWriteDataRequest request;

        auto* iovec1 = request.MutableIovecs()->Add();
        iovec1->SetLength(100);

        auto* iovec2 = request.MutableIovecs()->Add();
        iovec2->SetLength(200);

        auto* iovec3 = request.MutableIovecs()->Add();
        iovec3->SetLength(300);

        UNIT_ASSERT_VALUES_EQUAL(600, CalculateByteCount(request));
    }

    Y_UNIT_TEST(ShouldReturnZeroForWriteDataWithNoBufferAndNoIovecs)
    {
        NProto::TWriteDataRequest request;

        UNIT_ASSERT_VALUES_EQUAL(0, CalculateByteCount(request));
    }

    Y_UNIT_TEST(ShouldPreferBufferOverIovecsForWriteData)
    {
        NProto::TWriteDataRequest request;
        request.SetBuffer("hello");

        auto* iovec = request.MutableIovecs()->Add();
        iovec->SetLength(999);

        UNIT_ASSERT_VALUES_EQUAL(5, CalculateByteCount(request));
    }

    Y_UNIT_TEST(ShouldReturnZeroForUnrelatedRequest)
    {
        NProto::TCreateNodeRequest request;

        UNIT_ASSERT_VALUES_EQUAL(0, CalculateByteCount(request));
    }

    Y_UNIT_TEST(ShouldReturnBufferSizeMinusOffsetForReadDataResponse)
    {
        NProto::TReadDataResponse response;
        response.SetBuffer("xxhello");
        response.SetBufferOffset(2);

        UNIT_ASSERT_VALUES_EQUAL(5, CalculateByteCount(response));
    }

    Y_UNIT_TEST(ShouldReturnLengthForReadDataResponseWithoutBuffer)
    {
        NProto::TReadDataResponse response;
        response.SetLength(4096);

        UNIT_ASSERT_VALUES_EQUAL(4096, CalculateByteCount(response));
    }

    Y_UNIT_TEST(ShouldReturnZeroForEmptyReadDataResponse)
    {
        NProto::TReadDataResponse response;

        UNIT_ASSERT_VALUES_EQUAL(0, CalculateByteCount(response));
    }
}

}   // namespace NCloud::NFileStore
