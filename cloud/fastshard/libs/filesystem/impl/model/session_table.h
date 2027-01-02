#pragma once

#include "component.h"
#include "page_store.h"
#include "persistent_hash_table.h"

#include <cloud/fastshard/libs/filesystem/iface/fs.h>

#include <cloud/storage/core/libs/common/error.h>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////
// session table layout

constexpr ui32 SessionTableLayoutMinVersion = 1;
constexpr ui32 SessionTableLayoutVersion = 1;

constexpr ui64 SessionSlotSize = 1_KB;
constexpr ui32 ClientIdCapacity = 256;
constexpr ui32 SessionIdCapacity = 256;
constexpr ui64 SessionTableSize = 32_MB;

struct TSessionTableSlot
{
    char ClientId[ClientIdCapacity];
    char SessionId[SessionIdCapacity];
    ui64 SessionKey;
    TInstant RestoreTs;
    ui64 Generation;
};

static_assert(sizeof(TSessionTableSlot) <= SessionSlotSize);

////////////////////////////////////////////////////////////////////////////////

// The component-specific layout stored in the format page.
struct TSessionTableLayout
{
    TComponentPageRange Slots;
};

////////////////////////////////////////////////////////////////////////////////

using TSessionTableBase = TComponentBase<
    EComponentId::SessionTable,
    SessionTableLayoutMinVersion,
    SessionTableLayoutVersion>;
class TSessionTable: public TSessionTableBase
{
private:
    using THt = TPersistentHashTable<TStringBuf, TSessionTableSlot>;
    TSessionTableSlot Tombstone{};
    std::unique_ptr<THt> Slots;

public:
    [[nodiscard]] static ui64 CalcRequiredPageCount(
        ui64 sessionCount,
        ui32 pageSize);

    /**
     * Checks that a client id can be stored in the table and looked up by: it
     * is not empty, fits into its slot field, contains no NUL bytes and is
     * not the one reserved for deleted slots.
     *
     * @param clientId - Client id.
     * @return - S_OK if the id is valid, E_ARGUMENT otherwise.
     */
    [[nodiscard]] static NProto::TError ValidateClientId(TStringBuf clientId);

    /**
     * Checks that a session id can be stored in the table and compared with:
     * it is not empty, fits into its slot field and contains no NUL bytes.
     *
     * @param sessionId - Session id.
     * @return - S_OK if the id is valid, E_ARGUMENT otherwise.
     */
    [[nodiscard]] static NProto::TError ValidateSessionId(
        TStringBuf sessionId);

    /**
     * Checks both ids with ValidateClientId and ValidateSessionId.
     *
     * @param clientId - Client id.
     * @param sessionId - Session id.
     * @return - S_OK if both ids are valid, E_ARGUMENT otherwise.
     */
    [[nodiscard]] static NProto::TError ValidateIds(
        const TString& clientId,
        const TString& sessionId);

    ui64 Init(ui64 sessionCount, ui64 firstPageNo, IPageStorePtr pageStore);

    [[nodiscard]] ui64 GetSlotCount() const
    {
        return Slots->GetSlotCount();
    }

    /**
     * Adds the session of a client which has no session yet.
     *
     * @param slot - The session. Its ids must pass ValidateIds.
     * @param writeContext - Write context of the update.
     * @return - S_OK, E_ARGUMENT if the ids of the session are invalid,
     *  E_FS_EXIST if the client already has a session, E_FS_OUT_OF_SPACE if
     *  the table is full, or another error if the update failed.
     */
    NProto::TError Put(
        const TSessionTableSlot& slot,
        TWriteContext& writeContext);

    NProto::TError Update(
        const TSessionTableSlot& slot,
        ui64 slotNo,
        TWriteContext& writeContext);

    /**
     * Deletes the session of a client.
     *
     * @param clientId - Client id.
     * @param writeContext - Write context of the update.
     * @return - S_OK, E_ARGUMENT if the client id is invalid, E_FS_NOENT if
     *  the client has no session, or another error if the update failed.
     */
    NProto::TError Delete(const TString& clientId, TWriteContext& writeContext);

    /**
     * Finds the session of the client. A client has at most one session.
     *
     * @param clientId - Client id.
     * @param sessionId - Session id which the caller expects the client to
     *  have.
     * @param slot - (out) The session if the client has one with the given
     *  id.
     * @return - S_OK if the client has a session with the given id,
     *  E_FS_INVALID_SESSION if the client has a session with another id,
     *  E_FS_NOENT if the client has no session, E_ARGUMENT if the ids are
     *  invalid, another error if the lookup failed. The slot is filled in
     *  only upon S_OK.
     */
    NProto::TError GetForLookup(
        const TString& clientId,
        const TString& sessionId,
        TSessionTableSlot* slot) const;

    /**
     * Same as GetForLookup but reads the session for an update within the
     * given write context.
     *
     * @param clientId - Client id.
     * @param sessionId - Session id which the caller expects the client to
     *  have.
     * @param writeContext - Write context of the update.
     * @param slot - (out) The session if the client has one with the given
     *  id.
     * @param slotNo - (out) The number of the slot which holds the session,
     *  to be passed to Update.
     * @return - S_OK if the client has a session with the given id,
     *  E_FS_INVALID_SESSION if the client has a session with another id,
     *  E_FS_NOENT if the client has no session, E_ARGUMENT if the ids are
     *  invalid, another error if the lookup failed. The slot is filled in
     *  only upon S_OK.
     */
    NProto::TError GetForUpdate(
        const TString& clientId,
        const TString& sessionId,
        TWriteContext& writeContext,
        TSessionTableSlot* slot,
        ui64* slotNo) const;

    /**
     * Finds the session of the client for an update, whatever the id of the
     * session is.
     *
     * @param clientId - Client id.
     * @param writeContext - Write context of the update.
     * @param slot - (out) The session of the client if it has one.
     * @param slotNo - (out) The number of the slot which holds the session,
     *  to be passed to Update.
     * @return - S_OK if the client has a session, E_FS_NOENT if it has none,
     *  E_ARGUMENT if the client id is invalid, another error if the lookup
     *  failed.
     */
    NProto::TError GetByClientIdForUpdate(
        const TString& clientId,
        TWriteContext& writeContext,
        TSessionTableSlot* slot,
        ui64* slotNo) const;

    [[nodiscard]] NProto::TError CollectStats(
        TFileSystemShardStats* stats) const;
};

}   // namespace NCloud::NFastShard
