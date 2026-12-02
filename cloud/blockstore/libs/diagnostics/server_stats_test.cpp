#include "server_stats_test.h"

namespace NCloud::NBlockStore {

TLatencySliTable TTestServerStats::GetLatencySliTable(
    NProto::EStorageMediaKind /*mediaKind*/) const
{
    return {};
}

}   // namespace NCloud::NBlockStore
