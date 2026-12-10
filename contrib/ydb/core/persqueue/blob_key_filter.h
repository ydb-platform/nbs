#pragma once

#include <contrib/ydb/core/persqueue/partition_id.h>
#include <contrib/ydb/core/protos/msgbus_kv.pb.h>

#include <util/generic/hash_set.h>
#include <util/generic/string.h>

namespace NKikimr::NPQ {

THashSet<TString> FilterBlobsMetaData(const NKikimrClient::TKeyValueResponse::TReadRangeResult& range,
                                      const TPartitionId& partitionId);

}
