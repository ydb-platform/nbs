#include "session.h"

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

// CreateSession can be synced lazily if it doesn't change the parameters of
// the session:
// * the latest seqno (MaxSeqNo);
// * the latest seqno which writes (MaxRwSeqNo);
// * the mode of a subsession.
// A tablet decides by them how to modify the session later: e.g.
// DestroySession of a subsession destroys the whole session if the subsession
// has both the latest seqno and the latest one which writes
// (TSubSessions::ReadyToDestroy).
//
// E.g. a VM is being migrated: the target connects to the session of the
// source with a new seqno, and then it switches from read-only to read-write.
// Both requests change the parameters, so they go to all the shards before
// the client gets the response: otherwise a shard would destroy the session
// with its handles when the source disconnects.
//
// A request which doesn't change the parameters, e.g. a client connects again
// after a restart of vhost, changes none of such decisions. A shard which has
// the session can ignore it, and a shard which doesn't have the session yet
// gets it from the sync.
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
