#pragma once

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/rdma/iface/public.h>

#include <contrib/ydb/library/actors/core/actorid.h>

#include <util/generic/buffer.h>
#include <util/generic/strbuf.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

struct TTabletRdmaProtocol
{
    enum EMessageType
    {
        TabletRequest = 1,
        TabletResponse = 2,
    };

    static NCloud::NStorage::NRdma::TProtoMessageSerializer* Serializer();

    static TBuffer SerializePipeServerId(const NActors::TActorId& pipeServerId);

    static TResultOrError<NActors::TActorId> ParsePipeServerId(
        TStringBuf externalData);
};

}   // namespace NCloud::NFileStore::NStorage
