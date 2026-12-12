#include "stats_fetcher.h"

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/netlink/socket.h>

#include <util/generic/yexception.h>
#include <util/network/socket.h>
#include <util/string/builder.h>

#include <linux/genetlink.h>
#include <linux/taskstats.h>

namespace NCloud::NStorage {

namespace {

////////////////////////////////////////////////////////////////////////////////

void ValidateAttribute(const ::nlattr& attribute, ui16 expectedAttribute)
{
    if (attribute.nla_type != expectedAttribute) {
        throw yexception() << "Invalid attribute type: " << attribute.nla_type
                           << " Expected attribute type: " << expectedAttribute;
    }
}

////////////////////////////////////////////////////////////////////////////////

// Documentation:
// https://github.com/torvalds/linux/blob/master/Documentation/accounting/taskstats.rst

#pragma pack(push, NLMSG_ALIGNTO)
struct TTaskStatsRequest
{
    NNetlink::TNetlinkHeader Headers;
    ::nlattr TgidAttr;
    ui32 Tgid;

    TTaskStatsRequest(ui16 familyId, ui32 tgid)
        : Headers(sizeof(TTaskStatsRequest), familyId, TASKSTATS_CMD_GET)
        , TgidAttr{sizeof(Tgid) + NLA_HDRLEN, TASKSTATS_CMD_ATTR_TGID}
        , Tgid(tgid)
    {}
};

struct TTaskStatsResponse
{
    NNetlink::TNetlinkHeader Headers;
    ::nlattr AggrTgidAttr;
    ::nlattr TgidAttr;
    ui32 Tgid;
    ::nlattr TaskStatsAttr;
    ::taskstats TaskStats;

    void Validate()
    {
        ValidateAttribute(AggrTgidAttr, TASKSTATS_TYPE_AGGR_TGID);
        ValidateAttribute(TgidAttr, TASKSTATS_TYPE_TGID);
        ValidateAttribute(TaskStatsAttr, TASKSTATS_TYPE_STATS);
    }
};

#pragma pack(pop)

////////////////////////////////////////////////////////////////////////////////

struct TTaskStatsFetcher final: public IStatsFetcher
{
private:
    const TString ComponentName;
    int Pid;
    const TDuration NetlinkSocketTimeout = TDuration::Seconds(1);
    TDuration Last;
    const ITaskQueuePtr NetlinkExecutor;

    ui16 GetFamilyId()
    {
        static ui16 familyId =
            NNetlink::GetFamilyId(NetlinkExecutor, TASKSTATS_GENL_NAME)
                .GetValueSync();
        return familyId;
    }

public:
    TTaskStatsFetcher(
        TString componentName,
        int pid,
        ITaskQueuePtr netlinkExecutor)
        : ComponentName(std::move(componentName))
        , Pid(pid)
        , NetlinkExecutor(std::move(netlinkExecutor))
    {
    }

    ~TTaskStatsFetcher() override
    {
    }

    TResultOrError<TDuration> ReadCpuWaitTotal() override
    {
        try {
            auto response = NNetlink::Send<TTaskStatsResponse>(
                NetlinkExecutor,
                TTaskStatsRequest(GetFamilyId(), Pid)).GetValueSync();
            return TDuration::MicroSeconds(
                response.Msg.TaskStats.cpu_delay_total / 1000);
        } catch (...) {
            auto errorMessage = TStringBuilder()
                                << "Netlink socket error "
                                << CurrentExceptionMessage().Quote();
            return MakeError(E_FAIL, errorMessage);
        }
    }

    TResultOrError<TDuration> GetCpuWait() override
    {
        auto [total, error] = ReadCpuWaitTotal();
        if (HasError(error)) {
            return error;
        }

        const auto delta = total - Last;
        Last = total;
        return delta;
    }
};

}   // namespace

IStatsFetcherPtr CreateTaskStatsFetcher(
    TString componentName,
    int pid,
    ITaskQueuePtr netlinkExecutor)
{
    return std::make_shared<TTaskStatsFetcher>(
        std::move(componentName),
        pid,
        std::move(netlinkExecutor));
}

}   // namespace NCloud::NStorage
