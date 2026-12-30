#include "acquire_device.h"

#include <util/generic/string.h>

#include <optional>

namespace NCloud::NFastShard::NClient {

using namespace NLastGetopt;

namespace {

////////////////////////////////////////////////////////////////////////////////

std::optional<NProto::EAccessMode> ParseAccessMode(const TString& mode)
{
    if (mode == "rw") {
        return NProto::ACCESS_READ_WRITE;
    }
    if (mode == "ro") {
        return NProto::ACCESS_READ_ONLY;
    }
    return std::nullopt;
}

////////////////////////////////////////////////////////////////////////////////

class TAcquireDeviceCommand final: public TCommand
{
private:
    TString DeviceUUID;
    ui32 Generation = 0;
    TString AccessMode;
    TString FastshardId;

public:
    explicit TAcquireDeviceCommand(IStorageNodePtr client)
        : TCommand(std::move(client))
    {
        Opts.AddLongOption("device-uuid", "device to acquire")
            .RequiredArgument("STR")
            .StoreResult(&DeviceUUID);

        Opts.AddLongOption(
                "generation",
                "client generation; a request with a lower generation than "
                "the last one seen from the client is rejected")
            .RequiredArgument("NUM")
            .StoreResult(&Generation);

        Opts.AddLongOption("access-mode", "access mode: rw or ro")
            .RequiredArgument("STR")
            .DefaultValue("rw")
            .StoreResult(&AccessMode);

        Opts.AddLongOption(
                "fastshard-id",
                "fastshard the device belongs to")
            .RequiredArgument("STR")
            .StoreResult(&FastshardId);
    }

protected:
    void CheckOpts() const override
    {
        if (!Proto && DeviceUUID.empty()) {
            ythrow TUsageException() << "--device-uuid is required";
        }
        if (!ParseAccessMode(AccessMode)) {
            ythrow TUsageException()
                << "unknown access mode: " << AccessMode.Quote();
        }
    }

    bool DoExecute() override
    {
        NProto::TAcquireDeviceRequest request;
        if (Proto) {
            ParseFromTextFormat(GetInputStream(), request);
        } else {
            request.SetDeviceUUID(DeviceUUID);
            request.SetGeneration(Generation);
            request.SetAccessMode(*ParseAccessMode(AccessMode));
            request.SetFastshardId(FastshardId);
        }
        PrepareHeaders(*request.MutableHeaders());

        auto response = Call(&IStorageNode::AcquireDevice, std::move(request));
        if (!HandleResponse(response)) {
            return false;
        }

        if (!Proto) {
            auto& out = GetOutputStream();
            out << "OK" << Endl;
            if (response.HasJournalState()) {
                const auto& journal = response.GetJournalState();
                out << "MaxSeenLsn: " << journal.GetMaxSeenLsn()
                    << " LsnLowWatermark: " << journal.GetLsnLowWatermark()
                    << " LastAckedLsn: " << journal.GetLastAckedLsn() << Endl;
            }
        }
        return true;
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TCommandPtr NewAcquireDeviceCommand(IStorageNodePtr client)
{
    return std::make_shared<TAcquireDeviceCommand>(std::move(client));
}

}   // namespace NCloud::NFastShard::NClient
