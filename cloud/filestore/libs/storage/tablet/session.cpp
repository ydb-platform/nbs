#include "session.h"

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

bool TSession::CanBeSyncedLazily(
    const NProto::TCreateSessionInternalRequest& request) const
{
    const ui64 seqNo = request.GetMountSeqNumber();
    const bool readOnly = request.GetReadOnly();

    // a new MaxSeqNo
    if (seqNo > GetMaxSeqNo()) {
        return false;
    }

    // a new MaxRwSeqNo
    if (!readOnly && seqNo > GetMaxRwSeqNo()) {
        return false;
    }

    // Another mode of the subsession. If there is no subsession with this
    // seqno, the client connects again, e.g. after a tablet restart: the
    // parameters don't change.
    const auto subSession = SubSessions.GetSubSessionBySeqNo(seqNo);
    return !subSession || subSession->ReadOnly == readOnly;
}

bool TSession::IsShardSessionUpToDate(
    const NProtoPrivate::TTabletSessionInfo& shardSession) const
{
    // Not an orphan, and the shard knows the latest subsession which writes.
    // TODO(#8091): compare MaxSeqNo too. The latest subsession may only read:
    // a shard which doesn't know it isn't told about it.
    return !shardSession.GetIsOrphan()
        && shardSession.GetMaxRwSeqNo() >= GetMaxRwSeqNo();
}

}   // namespace NCloud::NFileStore::NStorage
