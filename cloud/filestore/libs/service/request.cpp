#include "request.h"

#include "endpoint.h"
#include "filestore.h"

#include <cloud/filestore/libs/storage/tablet/protos/tablet.pb.h>
#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <util/generic/singleton.h>
#include <util/random/random.h>
#include <util/string/builder.h>

#include <google/protobuf/message.h>
#include <google/protobuf/text_format.h>

#include <memory>

namespace NCloud::NFileStore {

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TSizePrinter
    : google::protobuf::TextFormat::FastFieldValuePrinter
{
    void PrintString(
        const google::protobuf::string& val,
        google::protobuf::TextFormat::BaseTextGenerator* generator) const override
    {
        generator->PrintString(TStringBuilder() << val.size() << " bytes");
    }

    void PrintBytes(
        const google::protobuf::string& val,
        google::protobuf::TextFormat::BaseTextGenerator* generator) const override
    {
        generator->PrintString(TStringBuilder() << val.size() << " bytes");
    }
};

class TTruncatingPrinter final
    : public google::protobuf::TextFormat::MessagePrinter
{
private:
    const google::protobuf::TextFormat::Printer& Printer;
    const size_t Limit;
    const google::protobuf::FieldDescriptor* Field;

public:
    TTruncatingPrinter(
            const google::protobuf::TextFormat::Printer& printer,
            size_t limit,
            const google::protobuf::FieldDescriptor* field)
        : Printer(printer)
        , Limit(limit)
        , Field(field)
    {}

    void Print(
        const google::protobuf::Message& message,
        bool /*singleLine*/,
        google::protobuf::TextFormat::BaseTextGenerator* generator) const override
    {
        const auto* reflection = message.GetReflection();
        const size_t size = reflection->FieldSize(message, Field);
        if (size <= Limit) {
            Printer.PrintMessage(message, generator);
            return;
        }

        std::unique_ptr<google::protobuf::Message> copy(message.New());
        copy->CopyFrom(message);
        for (size_t i = size; i > Limit; --i) {
            reflection->RemoveLast(copy.get(), Field);
        }
        Printer.PrintMessage(*copy, generator);
        generator->PrintString(
            TStringBuilder() << "<" << size - Limit << " more "
                             << Field->name() << "> ");
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IOutputStream& operator <<(IOutputStream& out, const TRequestInfo& info)
{
    if (info.FileSystemId) {
        out << "[f:" << info.FileSystemId << "] ";
    }

    if (info.SessionId) {
        out << "[s:" << info.SessionId << "] ";
    }

    if (info.ClientId) {
        out << "[c:" << info.ClientId << "] ";
    }

    out << info.RequestName;

    if (info.RequestId) {
        out << " #" << info.RequestId;
    }

    return out;
}

////////////////////////////////////////////////////////////////////////////////

ui64 CreateRequestId()
{
    ui64 requestId = 0;
    while (!requestId) {
        requestId = RandomNumber<ui64>();
    }

    return requestId;
}

////////////////////////////////////////////////////////////////////////////////

TProtoMessagePrinter::TProtoMessagePrinter(size_t maxRepeatedFieldCount)
    : MaxRepeatedFieldCount(maxRepeatedFieldCount)
{
    Printer.SetSingleLineMode(true);
    Printer.SetExpandAny(true);
    Printer.SetTruncateStringFieldLongerThan(256);

    Printer.RegisterFieldValuePrinter(
        NProto::TWriteDataRequest::descriptor()->FindFieldByLowercaseName("buffer"),
        new TSizePrinter());

    Printer.RegisterFieldValuePrinter(
        NProto::TReadDataResponse::descriptor()->FindFieldByLowercaseName("buffer"),
        new TSizePrinter());

    RegisterTruncatedRepeatedField(
        NProto::TFileSystem::descriptor()->FindFieldByNumber(
            NProto::TFileSystem::kShardFileSystemIdsFieldNumber));
    RegisterTruncatedRepeatedField(
        NProtoPrivate::TGetFileSystemTopologyResponse::descriptor()
            ->FindFieldByNumber(
                NProtoPrivate::TGetFileSystemTopologyResponse::
                    kShardFileSystemIdsFieldNumber));
    RegisterTruncatedRepeatedField(
        NProtoPrivate::TShardTopology::descriptor()->FindFieldByNumber(
            NProtoPrivate::TShardTopology::kShardsFieldNumber));
    RegisterTruncatedRepeatedField(
        NProto::TListFileStoresResponse::descriptor()->FindFieldByNumber(
            NProto::TListFileStoresResponse::kFileStoresFieldNumber));
}

void TProtoMessagePrinter::RegisterTruncatedRepeatedField(
    const google::protobuf::FieldDescriptor* field)
{
    if (!MaxRepeatedFieldCount) {
        return;
    }

    // Printer takes ownership of the registered message printer. Only one
    // message printer per message type is supported.
    Printer.RegisterMessagePrinter(
        field->containing_type(),
        new TTruncatingPrinter(Printer, MaxRepeatedFieldCount, field));
}

TString TProtoMessagePrinter::ToString(
    const google::protobuf::Message& message)
{
    TString result;
    Printer.PrintToString(message, &result);

    // single line mode currently might have an extra space at the end
    if (result.size() > 0 && result.back() == ' ') {
        result.pop_back();
    }

    return result;
}

////////////////////////////////////////////////////////////////////////////////

template <>
ui64 CalculateByteCount<NProto::TReadDataRequest>(
    const NProto::TReadDataRequest& request)
{
    return request.GetLength();
}

template <>
ui64 CalculateByteCount<NProto::TWriteDataRequest>(
    const NProto::TWriteDataRequest& request)
{
    if (!request.GetBuffer().empty()) {
        return request.GetBuffer().size();
    }

    ui64 byteCount = 0;
    for (const auto& iovec: request.GetIovecs()) {
        byteCount += iovec.GetLength();
    }
    return byteCount;
}

template <>
ui64 CalculateByteCount<NProto::TReadDataResponse>(
    const NProto::TReadDataResponse& response)
{
    if (!response.GetBuffer().empty()) {
        return response.GetBuffer().size() - response.GetBufferOffset();
    }

    return response.GetLength();
}

////////////////////////////////////////////////////////////////////////////////

// Indexed by EFileStoreRequest. The ReservedN request types keep their
// original names so that the old profile logs can still be decoded.
static const TString RequestNames[] = {
    "Ping",
    "PingSession",
    "CreateFileStore",
    "DestroyFileStore",
    "AlterFileStore",
    "ResizeFileStore",
    "DescribeFileStoreModel",
    "GetFileStoreInfo",
    "ListFileStores",
    "CreateSession",
    "DestroySession",
    "AddClusterNode",
    "RemoveClusterNode",
    "ListClusterNodes",
    "AddClusterClients",
    "RemoveClusterClients",
    "ListClusterClients",
    "UpdateCluster",
    "CreateCheckpoint",
    "DestroyCheckpoint",
    "ExecuteAction",
    "StatFileStore",
    "SubscribeSession",
    "GetSessionEvents",
    "ResetSession",
    "ResolvePath",
    "CreateNode",
    "UnlinkNode",
    "RenameNode",
    "AccessNode",
    "ListNodes",
    "ReadLink",
    "SetNodeAttr",
    "GetNodeAttr",
    "SetNodeXAttr",
    "GetNodeXAttr",
    "ListNodeXAttr",
    "RemoveNodeXAttr",
    "CreateHandle",
    "DestroyHandle",
    "AcquireLock",
    "ReleaseLock",
    "TestLock",
    "ReadData",
    "WriteData",
    "AllocateData",
    "Fsync",
    "FsyncDir",
    "GetSessionEventsStream",
    "StartEndpoint",
    "StopEndpoint",
    "ListEndpoints",
    "KickEndpoint",
    "DescribeData",
    "GenerateBlobIds",
    "AddData",
    "ReadBlob",
    "WriteBlob",
    "ConfirmAddData",
    "CancelAddData",
    "ConfirmCreateHandle",
    "Forget",
    "ForgetMulti",
    "OpenDir",
    "ReleaseDir",
    "FuseFlush",
    "FuseFsync",
    "FuseFsyncDir",
    "AsyncDestroyHandle",
    "CreateQuota",
    "DeleteQuota",
    "ListQuotas",
    "UpdateQuota",
};

static_assert(
    sizeof(RequestNames) / sizeof(RequestNames[0]) == FileStoreRequestCount,
    "RequestNames size mismatch");

const TString& GetFileStoreRequestName(EFileStoreRequest requestType)
{
    size_t index = static_cast<size_t>(requestType);
    if (index < FileStoreRequestCount) {
        return RequestNames[index];
    }

    static const TString unknown = "Unknown";
    return unknown;
}

}   // namespace NCloud::NFileStore
