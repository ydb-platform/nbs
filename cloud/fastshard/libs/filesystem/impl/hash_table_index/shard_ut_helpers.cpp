#include "shard_ut_helpers.h"

#include <cloud/fastshard/libs/filesystem/impl/model/ut_helpers.h>
#include <cloud/fastshard/libs/fiber/event.h>

#include <gtest/gtest.h>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

void TInjectedError::Set(NCloud::NProto::TError e, ui64 ttl)
{
    E = std::move(e);
    Ttl = ttl;
}

NCloud::NProto::TError TInjectedError::Get()
{
    if (!Ttl) {
        return MakeError(S_OK);
    }

    --Ttl;
    return E;
}

////////////////////////////////////////////////////////////////////////////////

//
// Deliberately not brace-initialized: TBuffer(size_t) is implicit, so
// {pageCount} would create a single buffer instead of pageCount empty pages.
//

TInMemoryStorageGroup::TInMemoryStorageGroup(ui64 pageSize, ui64 pageCount)
    : PageSize(pageSize)
    , Pages(pageCount)
{}

TResultOrError<ui64> TInMemoryStorageGroup::Init(ui64 generation)
{
    Y_UNUSED(generation);

    return LastLsn;
}

void TInMemoryStorageGroup::TearDown()
{
    TornDown.set();
}

NCloud::NProto::TError TInMemoryStorageGroup::WriteLogRecord(
    NCloud::NProto::TDeviceRequestHeaders headers,
    TVector<TPageGroup> pageGroups,
    TLsnLink link)
{
    Y_UNUSED(headers);

    if (OnWriteLogRecord) {
        OnWriteLogRecord(link);
    }

    auto e = WriteError.Get();
    if (HasError(e)) {
        return e;
    }

    //
    // The journal rejects the page groups which are not sorted.
    //

    e = CheckPageGroupOrder(pageGroups);
    if (HasError(e)) {
        return e;
    }

    if (WritesBeforeRejection == 0) {
        return MakeError(E_REJECTED, "write rejected");
    }

    if (WritesBeforeRejection != Max<ui64>()) {
        --WritesBeforeRejection;
    }

    if (WritesBeforeHang == 0) {
        HasHungWrite = true;

        //
        // Limit the wait, so a broken shard fails the test and does not hang it
        //

        WaitFor(TornDown, TDuration::Seconds(30));
        return MakeError(E_REJECTED, "write cancelled");
    }

    if (WritesBeforeHang != Max<ui64>()) {
        --WritesBeforeHang;
    }

    WriteLinks.push_back(link);
    for (auto& pg: pageGroups) {
        for (ui64 i = 0; i < pg.Content.size(); ++i) {
            Pages[pg.FirstPageNo + i] = std::move(pg.Content[i]);
        }
    }

    return {};
}

NCloud::NProto::TError TInMemoryStorageGroup::ReadPages(
    NCloud::NProto::TDeviceRequestHeaders headers,
    const TVector<TPageGroupRef>& pageGroupRefs,
    TVector<TPageGroup>* pageGroups)
{
    Y_UNUSED(headers);

    if (OnReadPages) {
        OnReadPages(pageGroupRefs);
    }

    auto e = ReadError.Get();
    if (HasError(e)) {
        return e;
    }

    //
    // The journal rejects the page groups which are not sorted.
    //

    e = CheckPageGroupOrder(pageGroupRefs);
    if (HasError(e)) {
        return e;
    }

    for (const auto& pgr: pageGroupRefs) {
        auto& pg = pageGroups->emplace_back();
        pg.FirstPageNo = pgr.FirstPageNo;
        for (ui64 i = 0; i < pgr.PageCount; ++i) {
            pg.Content.push_back(Pages[pgr.FirstPageNo + i]);
            if (pg.Content.back().Empty()) {
                pg.Content.back().Fill(0, PageSize);
            }
        }
    }

    return {};
}

TResultOrError<EDeviceReplicationState> TInMemoryStorageGroup::MigrateDevice(
    const TString& sourceUUID,
    TStorageDevice target)
{
    Y_UNUSED(sourceUUID, target);
    return EDeviceReplicationState::Completed;
}

NCloud::NProto::TError TInMemoryStorageGroup::CompleteMigration(
    const TString& targetUUID)
{
    Y_UNUSED(targetUUID);
    return {};
}

NCloud::NProto::TError TInMemoryStorageGroup::AbortMigration(
    const TString& targetUUID)
{
    Y_UNUSED(targetUUID);
    return {};
}

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr TStringBuf ClientId = "the-client";
constexpr TStringBuf SessionId = "the-session";

}   // namespace

NProto::TError TryInitSession(IFileSystemShard& shard)
{
    NFileStore::NProto::TCreateSessionInternalRequest request;
    request.MutableHeaders()->SetClientId(TString(ClientId));
    request.MutableHeaders()->SetSessionId(TString(SessionId));
    request.SetRestoreClientSession(true);
    auto response = shard.CreateSessionInternal(request).GetValueSync();
    return response.GetError();
}

void InitSession(IFileSystemShard& shard)
{
    auto error = TryInitSession(shard);
    EXPECT_EQ(S_OK, error.GetCode()) << FormatError(error);
}

void SetSession(NFileStore::NProto::THeaders& headers)
{
    headers.SetClientId(TString(ClientId));
    headers.SetSessionId(TString(SessionId));
}

}   // namespace NCloud::NFastShard
