#pragma once

#include "query.h"

#include <cloud/storage/core/libs/common/error.h>

#include <contrib/ydb/core/scheme/scheme_tablecell.h>
#include <contrib/ydb/core/tablet_flat/flat_database.h>
#include <contrib/ydb/core/tablet_flat/flat_dbase_scheme.h>

#include <util/generic/hash.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

namespace NCloud::NFileStore::NStorage::NQuery {

////////////////////////////////////////////////////////////////////////////////

struct TBoundColumn
{
    ui32 Id;
    NKikimr::NScheme::TTypeInfo Type;
    // Position in the row fetched using ReadColumnIds.
    size_t IndexInReadColumnIds;
};

struct TBoundKeyPrefix
{
    NKikimr::TOwnedCellVec Cells;
    TVector<NKikimr::NScheme::TTypeId> Types;
    size_t KeyColumnCount = 0;
};

struct TBoundSelect
{
    TSelect Query;
    ui32 TableId;
    TVector<ui32> ReadColumnIds;
    // Preserves projection order and duplicates; SELECT * uses column ID order.
    TVector<size_t> OutputPositions;
    THashMap<TString, TBoundColumn> Columns;
    TBoundKeyPrefix KeyPrefix;
};

TResultOrError<TBoundSelect> Bind(
    TSelect query,
    const NKikimr::NTable::TScheme& schema);

using TQueryValue = std::variant<std::monostate, ui64, TString>;

struct TQueryResult
{
    TVector<TString> Columns;
    TVector<TVector<TQueryValue>> Rows;
};

TResultOrError<TQueryResult> Execute(
    NKikimr::NTable::TDatabase& db,
    const TBoundSelect& query);

}   // namespace NCloud::NFileStore::NStorage::NQuery
