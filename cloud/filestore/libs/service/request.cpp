#include "request.h"

#include "endpoint.h"
#include "filestore.h"

#include <util/generic/singleton.h>
#include <util/generic/vector.h>
#include <util/random/random.h>
#include <util/string/builder.h>

#include <google/protobuf/message.h>
#include <google/protobuf/text_format.h>

#include <algorithm>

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

void AppendMessage(
    const google::protobuf::Message& message,
    const google::protobuf::TextFormat::Printer& printer,
    size_t maxRepeatedFieldCount,
    const TVector<const google::protobuf::FieldDescriptor*>& truncatedFields,
    TStringBuilder& output);

void AppendFieldValue(
    const google::protobuf::Message& message,
    const google::protobuf::FieldDescriptor* field,
    int index,
    const google::protobuf::TextFormat::Printer& printer,
    size_t maxRepeatedFieldCount,
    const TVector<const google::protobuf::FieldDescriptor*>& truncatedFields,
    TStringBuilder& output)
{
    if (field->cpp_type() == google::protobuf::FieldDescriptor::CPPTYPE_MESSAGE)
    {
        const auto* reflection = message.GetReflection();
        const auto& nested =
            index >= 0 ? reflection->GetRepeatedMessage(message, field, index)
                       : reflection->GetMessage(message, field);
        output << "{ ";
        AppendMessage(
            nested,
            printer,
            maxRepeatedFieldCount,
            truncatedFields,
            output);
        output << " }";
    } else {
        TString value;
        printer.PrintFieldValueToString(message, field, index, &value);
        output << value;
    }
}

void AppendMessage(
    const google::protobuf::Message& message,
    const google::protobuf::TextFormat::Printer& printer,
    size_t maxRepeatedFieldCount,
    const TVector<const google::protobuf::FieldDescriptor*>& truncatedFields,
    TStringBuilder& output)
{
    const auto* reflection = message.GetReflection();
    TVector<const google::protobuf::FieldDescriptor*> fields;
    reflection->ListFields(message, &fields);

    bool first = true;
    for (const auto* field: fields) {
        const int count =
            field->is_repeated() ? reflection->FieldSize(message, field) : 1;
        if (field->is_repeated() &&
            std::find(truncatedFields.begin(), truncatedFields.end(), field) !=
                truncatedFields.end() &&
            static_cast<size_t>(count) > maxRepeatedFieldCount)
        {
            if (!first) {
                output << " ";
            }
            first = false;
            output << field->name() << ": [";
            for (size_t i = 0; i < maxRepeatedFieldCount; ++i) {
                if (i) {
                    output << ", ";
                }
                AppendFieldValue(
                    message,
                    field,
                    static_cast<int>(i),
                    printer,
                    maxRepeatedFieldCount,
                    truncatedFields,
                    output);
            }
            if (maxRepeatedFieldCount) {
                output << ", ";
            }
            output << "<" << count - maxRepeatedFieldCount
                   << " more fields truncated>]";
            continue;
        }

        for (int i = 0; i < count; ++i) {
            if (!first) {
                output << " ";
            }
            first = false;
            output << field->name();
            if (field->cpp_type() ==
                google::protobuf::FieldDescriptor::CPPTYPE_MESSAGE)
            {
                output << " ";
            } else {
                output << ": ";
            }
            AppendFieldValue(
                message,
                field,
                field->is_repeated() ? i : -1,
                printer,
                maxRepeatedFieldCount,
                truncatedFields,
                output);
        }
    }

    TString unknownFields;
    printer.PrintUnknownFieldsToString(
        reflection->GetUnknownFields(message),
        &unknownFields);
    if (!unknownFields.empty()) {
        if (!first) {
            output << " ";
        }
        output << unknownFields;
    }
}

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
}

void TProtoMessagePrinter::RegisterTruncatedRepeatedField(
    const google::protobuf::FieldDescriptor* field)
{
    Y_ABORT_UNLESS(field && field->is_repeated());
    TruncatedFields.push_back(field);
}

TString TProtoMessagePrinter::ToString(
    const google::protobuf::Message& message)
{
    TStringBuilder result;
    const bool hasTruncatedFields = std::any_of(
        TruncatedFields.begin(),
        TruncatedFields.end(),
        [&](const auto* field)
        { return field->containing_type() == message.GetDescriptor(); });
    if (MaxRepeatedFieldCount && hasTruncatedFields) {
        AppendMessage(
            message,
            Printer,
            MaxRepeatedFieldCount,
            TruncatedFields,
            result);
    } else {
        Printer.PrintToString(message, &result);
    }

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
    "SetQuota",
    "DeleteQuota",
    "ListQuotas",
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
