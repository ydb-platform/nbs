#include "session.h"

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

bool TSession::CanBeSyncedLazily(
    const NProto::TCreateSessionInternalRequest& request) const
{
    const ui64 seqNo = request.GetMountSeqNumber();
    const bool readOnly = request.GetReadOnly();

    // a new latest seqno, e.g. a VM is being migrated
    if (seqNo > GetMaxSeqNo()) {
        return false;
    }

    // the subsession starts to write
    if (!readOnly && seqNo > GetMaxRwSeqNo()) {
        return false;
    }

    // Any other change of the mode of the subsession. If there is no such
    // subsession, the client connects again, e.g. after a tablet restart:
    // nothing changes.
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
