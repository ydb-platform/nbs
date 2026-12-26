#pragma once

#include <cloud/storage/core/libs/common/error.h>

#include <contrib/ydb/core/protos/flat_tx_scheme.pb.h>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

inline bool IsNotFoundSchemeShardError(const NProto::TError& error)
{
    return FACILITY_FROM_CODE(error.GetCode()) == FACILITY_SCHEMESHARD &&
           static_cast<NKikimrScheme::EStatus>(STATUS_FROM_CODE(
               error.GetCode())) == NKikimrScheme::StatusPathDoesNotExist;
}

// DescribeVolume and MountVolume can report either code for a missing volume.
inline bool IsVolumeNotFoundError(const NProto::TError& error)
{
    return error.GetCode() == E_NOT_FOUND || IsNotFoundSchemeShardError(error);
}

}   // namespace NCloud::NBlockStore::NStorage
