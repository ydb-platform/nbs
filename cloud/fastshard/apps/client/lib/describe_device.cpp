#include "describe_device.h"

namespace NCloud::NFastShard::NClient {

using namespace NLastGetopt;

namespace {

////////////////////////////////////////////////////////////////////////////////

class TDescribeDeviceCommand final: public TCommand
{
private:
    TString DeviceUUID;

public:
    explicit TDescribeDeviceCommand(IStorageNodePtr client)
        : TCommand(std::move(client))
    {
        AddAcquireOption(NProto::ACCESS_READ_ONLY);

        Opts.AddLongOption("device-uuid", "device to describe")
            .RequiredArgument("STR")
            .StoreResult(&DeviceUUID);
    }

protected:
    void CheckOpts() const override
    {
        if (!Proto && !DeviceUUID) {
            ythrow TUsageException() << "--device-uuid is required";
        }
    }

    bool DoExecute() override
    {
        NProto::TDescribeDeviceRequest request;
        if (Proto) {
            ParseFromTextFormat(GetInputStream(), request);
        } else {
            request.SetDeviceUUID(DeviceUUID);
        }
        PrepareHeaders(*request.MutableHeaders());

        auto response =
            Call(&IStorageNode::DescribeDevice, std::move(request));
        if (!HandleResponse(response)) {
            return false;
        }

        if (!Proto) {
            auto& out = GetOutputStream();
            out << "DataPageCount: " << response.GetDataPageCount() << Endl;
            out << "JournalPageCount: "
                << response.GetJournalPageCount() << Endl;
            out << "MaxSeenLsn: " << response.GetMaxSeenLsn() << Endl;
            out << "LsnLowWatermark: "
                << response.GetLsnLowWatermark() << Endl;
            out << "LastAckedLsn: " << response.GetLastAckedLsn() << Endl;
        }
        return true;
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TCommandPtr NewDescribeDeviceCommand(IStorageNodePtr client)
{
    return std::make_shared<TDescribeDeviceCommand>(std::move(client));
}

}   // namespace NCloud::NFastShard::NClient
