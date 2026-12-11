#include "fresh_blob.h"

#include <cloud/blockstore/libs/storage/protos/part.pb.h>

#include <util/stream/str.h>
#include <util/string/builder.h>
#include <util/ysaveload.h>

#include <google/protobuf/wire_format_lite.h>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

using TFreshBlobFormatVersion = ui8;
using TProtobufSize = ui32;

static constexpr TFreshBlobFormatVersion FreshBlobFormatVersion = 1;
static constexpr bool IsStoredInDb = false;

namespace {

////////////////////////////////////////////////////////////////////////////////

TString BuildFreshBlobContent(
    const TVector<TBlockRange32>& blockRanges,
    const TVector<TGuardHolder>& guardHolders,
    bool isZero,
    TInstant timestamp)
{
    TString result;
    TStringOutput so(result);

    Save(&so, FreshBlobFormatVersion);

    size_t contentSize = 0;

    for (const auto& guardHolder: guardHolders) {
        contentSize += SgListGetSize(guardHolder.GetSgList());
    }

    NProto::TFreshBlobMeta meta;
    for (const auto blockRange: blockRanges) {
        meta.AddStartIndices(blockRange.Start);
        meta.AddEndIndices(blockRange.End);
    }
    meta.SetIsZero(isZero);
    meta.SetTimestamp(timestamp.MicroSeconds());

    const TProtobufSize protoSize = meta.ByteSize();
    Save(&so, protoSize);

    size_t offset = result.size();

    result.ReserveAndResize(offset + protoSize + contentSize);
    Y_PROTOBUF_SUPPRESS_NODISCARD meta.SerializeToArray(const_cast<char*>(result.data()) + offset, protoSize);

    offset += protoSize;

    for (const auto& guardHolder: guardHolders) {
        const auto& sgList = guardHolder.GetSgList();
        const size_t sgListSize = SgListGetSize(sgList);
        SgListCopy(sgList, { result.data() + offset, sgListSize });
        offset += sgListSize;
    }

    return result;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void TZeroFreshBlocksBlobSizeEstimator::AddBlockRange(TBlockRange32 blockRange)
{
    using TWireFormat = google::protobuf::internal::WireFormatLite;
    StartIndicesSize += TWireFormat::UInt32Size(blockRange.Start);
    EndIndicesSize += TWireFormat::UInt32Size(blockRange.End);
}

size_t TZeroFreshBlocksBlobSizeEstimator::GetSize(TInstant timestamp) const
{
    using TWireFormat = google::protobuf::internal::WireFormatLite;
    auto packedFieldSize = [](int fieldNumber, size_t dataSize) -> size_t
    {
        if (!dataSize) {
            return 0;
        }
        return TWireFormat::TagSize(fieldNumber, TWireFormat::TYPE_UINT32) +
               TWireFormat::LengthDelimitedSize(dataSize);
    };

    NProto::TFreshBlobMeta meta;
    meta.SetIsZero(true);
    meta.SetTimestamp(timestamp.MicroSeconds());

    return sizeof(TFreshBlobFormatVersion) + sizeof(TProtobufSize) +
           meta.ByteSizeLong() +
           packedFieldSize(
               NProto::TFreshBlobMeta::kStartIndicesFieldNumber,
               StartIndicesSize) +
           packedFieldSize(
               NProto::TFreshBlobMeta::kEndIndicesFieldNumber,
               EndIndicesSize);
}

////////////////////////////////////////////////////////////////////////////////

TString BuildWriteFreshBlocksBlobContent(
    const TVector<TBlockRange32>& blockRanges,
    const TVector<TGuardHolder>& guardHolders,
    TInstant timestamp)
{
    return BuildFreshBlobContent(blockRanges, guardHolders, false, timestamp);
}

TString BuildZeroFreshBlocksBlobContent(
    const TVector<TBlockRange32>& blockRanges,
    TInstant timestamp)
{
    return BuildFreshBlobContent(blockRanges, {}, true, timestamp);
}

NProto::TError ParseFreshBlobContent(
    ui64 commitId,
    TPartialBlobId blobId,
    ui32 blockSize,
    const TString& buffer,
    TVector<TOwningFreshBlock>& result,
    TInstant& timestamp)
{
    constexpr size_t HeaderSize =
        sizeof(TFreshBlobFormatVersion) + sizeof(TProtobufSize);
    if (buffer.size() < HeaderSize) {
        return MakeError(
            E_FAIL, TStringBuilder() <<
                "fresh blob is too small; #buffer.size()=" << buffer.size());
    }

    // Load() can't throw: the header size is checked above.
    TStringInput si(buffer);

    TFreshBlobFormatVersion version = 0;
    Load(&si, version);
    if (version != FreshBlobFormatVersion) {
        return MakeError(E_FAIL, "wrong fresh blob version");
    }

    TProtobufSize protoSize = 0;
    Load(&si, protoSize);

    size_t offset = HeaderSize;
    if (buffer.size() - offset < protoSize) {
        return MakeError(
            E_FAIL, TStringBuilder() <<
                "fresh blob meta exceeds buffer; #offset=" << offset <<
                " #protoSize=" << protoSize <<
                " #buffer.size()=" << buffer.size());
    }

    NProto::TFreshBlobMeta meta;
    if (!meta.ParseFromArray(buffer.data() + offset, protoSize)) {
        return MakeError(E_FAIL, "failed to parse fresh blob meta protobuf");
    }
    if (meta.StartIndicesSize() != meta.EndIndicesSize()) {
        return MakeError(E_FAIL, "StartIndicesSize != EndIndicesSize");
    }

    offset += protoSize;

    timestamp = TInstant::MicroSeconds(meta.GetTimestamp());

    for (ui32 i = 0; i < meta.StartIndicesSize(); ++i) {
        ui32 start = meta.GetStartIndices(i);
        ui32 end = meta.GetEndIndices(i);

        for (ui32 blockIndex:
             xrange(TBlockRange32::MakeClosedInterval(start, end)))
        {
            auto block = TBlock(blockIndex, commitId, IsStoredInDb);

            if (meta.GetIsZero()) {
                result.emplace_back(block, TString(), blobId);
                continue;
            }

            if (offset + blockSize > buffer.size()) {
                return MakeError(
                    E_FAIL, TStringBuilder() <<
                        "not enough blocks in fresh blob; #offset=" << offset <<
                        " #blockSize=" << blockSize <<
                        " #buffer.size()=" << buffer.size());
            }

            TString content(buffer.data() + offset, blockSize);
            result.emplace_back(block, std::move(content), blobId);

            offset += blockSize;
        }
    }

    Y_DEBUG_ABORT_UNLESS(offset == buffer.size());

    return {};
}

}   // namespace NCloud::NBlockStore::NStorage
