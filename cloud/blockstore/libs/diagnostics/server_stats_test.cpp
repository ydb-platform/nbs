#include "server_stats_test.h"

namespace NCloud::NBlockStore {

TLatencySliTablePtr TTestServerStats::GetLatencySliTable(
    NCloud::NProto::EStorageMediaKind mediaKind) const
{
    static const TLatencySliConfig disabled;
    return disabled.GetTable(mediaKind);
}

}   // namespace NCloud::NBlockStore
