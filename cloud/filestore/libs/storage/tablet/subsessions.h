#pragma once

#include "public.h"

#include <contrib/ydb/library/actors/core/actorid.h>

#include <util/datetime/base.h>

#include <optional>


namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

// NB: if you add a field, take it into account in AreSessionParamsChanged
// (tablet_actor_createsession.cpp).
struct TSubSession
{
    ui64 SeqNo;
    bool ReadOnly;
    NActors::TActorId Owner;
    ui64 OwnerGeneration = 0;
};

////////////////////////////////////////////////////////////////////////////////

ui64 MakeSubSessionOwnerGeneration(
    ui32 tabletGeneration,
    ui32 ownerGeneration);

ui32 ExtractTabletGeneration(ui64 ownerGeneration);
ui32 ExtractSubSessionOwnerGeneration(ui64 ownerGeneration);

////////////////////////////////////////////////////////////////////////////////

class TSubSessions
{
    TVector<TSubSession> SubSessions;
    ui64 MaxSeenSeqNo = 0;
    ui64 MaxSeenRwSeqNo = 0;

public:
    explicit TSubSessions(ui64 maxSeenSeqNo, ui64 maxSeenRwSeqNo)
        : MaxSeenSeqNo(maxSeenSeqNo)
        , MaxSeenRwSeqNo(maxSeenRwSeqNo)
    {}

    NActors::TActorId AddSubSession(
        ui64 seqNo,
        bool readOnly,
        const NActors::TActorId& owner,
        ui32 tabletGeneration);

    NActors::TActorId UpdateSubSession(
        ui64 seqNo,
        bool readOnly,
        const NActors::TActorId& owner,
        ui32 tabletGeneration);

    ui32 DeleteSubSession(const NActors::TActorId& owner);
    ui32 DeleteSubSession(ui64 sessionSeqNo);

    // Deletes the subsession of a session which stays (the caller knows that
    // the session has other subsessions) and forgets its seqno. As distinct
    // from that, DeleteSubSession decides itself whether the session stays
    // and keeps the seqno of its last subsession.
    void ForgetSubSession(ui64 sessionSeqNo);

    TVector<NActors::TActorId> GetSubSessions() const;
    TVector<TSubSession> GetAllSubSessions() const;

    bool HasSeqNo(ui64 seqNo) const;

    bool IsValid() const;

    ui32 GetSize() const
    {
        return SubSessions.size();
    }

    ui64 GetMaxSeenSeqNo() const
    {
        return MaxSeenSeqNo;
    }

    ui64 GetMaxSeenRwSeqNo() const
    {
        return MaxSeenRwSeqNo;
    }

    std::optional<TSubSession> GetSubSessionBySeqNo(ui64 seqNo) const;

    bool ReadyToDestroy(ui64 seqNo) const;
};

}   // namespace NCloud::NFileStore::NStorage
