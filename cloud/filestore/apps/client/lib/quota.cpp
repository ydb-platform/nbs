#include "command.h"

namespace NCloud::NFileStore::NClient {

namespace {

////////////////////////////////////////////////////////////////////////////////

class TCreateQuotaCommand final
    : public TFileStoreCommand
{
private:
    TString Name;
    ui64 MaxBytes = 0;
    ui64 MaxNodes = 0;

public:
    TCreateQuotaCommand()
    {
        Opts.AddLongOption("name")
            .Required()
            .RequiredArgument("STR")
            .Help("quota name, fails if it exists with other limits")
            .StoreResult(&Name);

        Opts.AddLongOption("max-bytes")
            .Required()
            .RequiredArgument("NUM")
            .Help("byte limit, 0 means unlimited")
            .StoreResult(&MaxBytes);

        Opts.AddLongOption("max-nodes")
            .Required()
            .RequiredArgument("NUM")
            .Help("node limit, 0 means unlimited")
            .StoreResult(&MaxNodes);
    }

    bool Execute() override
    {
        auto callContext = PrepareCallContext();

        auto request = std::make_shared<NProto::TCreateQuotaRequest>();
        request->SetFileSystemId(FileSystemId);
        request->SetName(Name);
        request->SetMaxBytes(MaxBytes);
        request->SetMaxNodes(MaxNodes);

        auto response = WaitFor(
            Client->CreateQuota(std::move(callContext), std::move(request)));

        if (HasError(response)) {
            STORAGE_THROW_SERVICE_ERROR(response.GetError());
        }

        if (JsonOutput) {
            response.PrintJSON(Cout);
        } else {
            Cout << ProtoMessagePrinter.ToString(response.GetQuota()) << Endl;
        }

        return true;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TUpdateQuotaCommand final
    : public TFileStoreCommand
{
private:
    TString Name;
    ui64 MaxBytes = 0;
    ui64 MaxNodes = 0;

public:
    TUpdateQuotaCommand()
    {
        Opts.AddLongOption("name")
            .Required()
            .RequiredArgument("STR")
            .Help("quota name, the quota must exist")
            .StoreResult(&Name);

        Opts.AddLongOption("max-bytes")
            .Required()
            .RequiredArgument("NUM")
            .Help("byte limit, 0 means unlimited")
            .StoreResult(&MaxBytes);

        Opts.AddLongOption("max-nodes")
            .Required()
            .RequiredArgument("NUM")
            .Help("node limit, 0 means unlimited")
            .StoreResult(&MaxNodes);
    }

    bool Execute() override
    {
        auto callContext = PrepareCallContext();

        auto request = std::make_shared<NProto::TUpdateQuotaRequest>();
        request->SetFileSystemId(FileSystemId);
        request->SetName(Name);
        request->SetMaxBytes(MaxBytes);
        request->SetMaxNodes(MaxNodes);

        auto response = WaitFor(
            Client->UpdateQuota(std::move(callContext), std::move(request)));

        if (HasError(response)) {
            STORAGE_THROW_SERVICE_ERROR(response.GetError());
        }

        if (JsonOutput) {
            response.PrintJSON(Cout);
        } else {
            Cout << ProtoMessagePrinter.ToString(response.GetQuota()) << Endl;
        }

        return true;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TDeleteQuotaCommand final
    : public TFileStoreCommand
{
private:
    TString Name;

public:
    TDeleteQuotaCommand()
    {
        Opts.AddLongOption("name")
            .Required()
            .RequiredArgument("STR")
            .StoreResult(&Name);
    }

    bool Execute() override
    {
        auto callContext = PrepareCallContext();

        auto request = std::make_shared<NProto::TDeleteQuotaRequest>();
        request->SetFileSystemId(FileSystemId);
        request->SetName(Name);

        auto response = WaitFor(
            Client->DeleteQuota(std::move(callContext), std::move(request)));

        if (HasError(response)) {
            STORAGE_THROW_SERVICE_ERROR(response.GetError());
        }

        return true;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TListQuotasCommand final
    : public TFileStoreCommand
{
public:
    TListQuotasCommand() = default;

    bool Execute() override
    {
        auto callContext = PrepareCallContext();

        auto request = std::make_shared<NProto::TListQuotasRequest>();
        request->SetFileSystemId(FileSystemId);

        auto response = WaitFor(
            Client->ListQuotas(std::move(callContext), std::move(request)));

        if (HasError(response)) {
            STORAGE_THROW_SERVICE_ERROR(response.GetError());
        }

        if (JsonOutput) {
            response.PrintJSON(Cout);
            return true;
        }

        for (const auto& quota: response.GetQuotas()) {
            Cout << "Quota: " << ProtoMessagePrinter.ToString(quota) << Endl;
        }
        for (const auto& usage: response.GetUsages()) {
            Cout << "Usage: " << ProtoMessagePrinter.ToString(usage) << Endl;
        }

        return true;
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TCommandPtr NewCreateQuotaCommand()
{
    return std::make_shared<TCreateQuotaCommand>();
}

TCommandPtr NewUpdateQuotaCommand()
{
    return std::make_shared<TUpdateQuotaCommand>();
}

TCommandPtr NewDeleteQuotaCommand()
{
    return std::make_shared<TDeleteQuotaCommand>();
}

TCommandPtr NewListQuotasCommand()
{
    return std::make_shared<TListQuotasCommand>();
}

}   // namespace NCloud::NFileStore::NClient
