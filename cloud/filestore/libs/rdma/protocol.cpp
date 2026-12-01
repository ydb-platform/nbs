#include "protocol.h"

#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <cloud/storage/core/libs/rdma/iface/protobuf.h>
#include <cloud/storage/core/libs/rdma/iface/protocol.h>

#include <util/generic/singleton.h>
#include <util/string/builder.h>

#include <cstring>

namespace NCloud::NFileStore::NStorage {

namespace {

////////////////////////////////////////////////////////////////////////////////

struct Y_PACKED TPipeServerIdData
{
    ui64 RawX1;
    ui64 RawX2;
};

static_assert(
    sizeof(TPipeServerIdData) <=
    NCloud::NStorage::NRdma::RDMA_MAX_EXTERNAL_DATA_SIZE);

}   // namespace

////////////////////////////////////////////////////////////////////////////////

using NCloud::NStorage::NRdma::TProtoMessageSerializer;

TProtoMessageSerializer* TTabletRdmaProtocol::Serializer()
{
    struct TSerializer: TProtoMessageSerializer
    {
        TSerializer()
        {
            RegisterProto<NProtoPrivate::TTabletRdmaRequest>(TabletRequest);
            RegisterProto<NProtoPrivate::TTabletRdmaResponse>(TabletResponse);
        }
    };

    return Singleton<TSerializer>();
}

TBuffer TTabletRdmaProtocol::SerializePipeServerId(
    const NActors::TActorId& pipeServerId)
{
    const TPipeServerIdData data = {
        .RawX1 = pipeServerId.RawX1(),
        .RawX2 = pipeServerId.RawX2(),
    };

    return TBuffer(reinterpret_cast<const char*>(&data), sizeof(data));
}

TResultOrError<NActors::TActorId> TTabletRdmaProtocol::ParsePipeServerId(
    TStringBuf externalData)
{
    TPipeServerIdData data;
    if (externalData.size() != sizeof(data)) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder()
                << "invalid size of pipe server id: " << externalData.size());
    }

    std::memcpy(&data, externalData.data(), sizeof(data));

    const NActors::TActorId pipeServerId(data.RawX1, data.RawX2);
    if (!pipeServerId) {
        return MakeError(E_ARGUMENT, "empty pipe server id");
    }

    return pipeServerId;
}

}   // namespace NCloud::NFileStore::NStorage
