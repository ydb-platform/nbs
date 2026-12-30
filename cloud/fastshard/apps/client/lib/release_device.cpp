#include "release_device.h"

#include <util/generic/string.h>

namespace NCloud::NFastShard::NClient {

using namespace NLastGetopt;

namespace {

////////////////////////////////////////////////////////////////////////////////

class TReleaseDeviceCommand final: public TCommand
{
private:
    TString DeviceUUID;
    ui32 Generation = 0;
    TString FastshardId;

public:
    explicit TReleaseDeviceCommand(IStorageNodePtr client)
        : TCommand(std::move(client))
    {
        Opts.AddLongOption("device-uuid", "device to release")
            .RequiredArgument("STR")
            .StoreResult(&DeviceUUID);

        Opts.AddLongOption(
                "generation",
                "client generation; a request with a lower generation than "
                "the last one seen from the client is rejected")
            .RequiredArgument("NUM")
            .StoreResult(&Generation);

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
    }

    bool DoExecute() override
    {
        NProto::TReleaseDeviceRequest request;
        if (Proto) {
            ParseFromTextFormat(GetInputStream(), request);
        } else {
            request.SetDeviceUUID(DeviceUUID);
            request.SetGeneration(Generation);
            request.SetFastshardId(FastshardId);
        }
        PrepareHeaders(*request.MutableHeaders());

        auto response = Call(&IStorageNode::ReleaseDevice, std::move(request));
        if (!HandleResponse(response)) {
            return false;
        }

        if (!Proto) {
            GetOutputStream() << "OK" << Endl;
        }
        return true;
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TCommandPtr NewReleaseDeviceCommand(IStorageNodePtr client)
{
    return std::make_shared<TReleaseDeviceCommand>(std::move(client));
}

}   // namespace NCloud::NFastShard::NClient
