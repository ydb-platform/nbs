#include "executor.h"

#include <contrib/ydb/core/tablet_flat/flat_cxx_database.h>
#include <contrib/ydb/core/tablet_flat/flat_sausage_grind.h>
#include <contrib/ydb/core/tablet_flat/test/libs/table/test_dummy.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/ylimits.h>
#include <util/string/builder.h>

namespace NCloud::NFileStore::NStorage::NQuery {
namespace {

////////////////////////////////////////////////////////////////////////////////

struct TSchema: NKikimr::NIceDb::Schema
{
    struct NodeRefs: Table<9>
    {
        struct NodeId: Column<1, NKikimr::NScheme::NTypeIds::Uint64>
        {
        };

        struct Name: Column<3, NKikimr::NScheme::NTypeIds::String>
        {
        };

        struct ChildId: Column<4, NKikimr::NScheme::NTypeIds::Uint64>
        {
        };

        struct Count: Column<7, NKikimr::NScheme::NTypeIds::Uint32>
        {
        };

        using TKey = TableKey<NodeId, Name>;
        using TColumns = TableColumns<NodeId, Name, ChildId, Count>;
    };

    struct Blobs: Table<10>
    {
        struct Id: Column<1, NKikimr::NScheme::NTypeIds::Uint64>
        {
        };

        struct Value: Column<2, NKikimr::NScheme::NTypeIds::String>
        {
        };

        using TKey = TableKey<Id>;
        using TColumns = TableColumns<Id, Value>;
    };

    struct ExtraTypes: Table<11>
    {
        struct Id: Column<1, NKikimr::NScheme::NTypeIds::Uint64>
        {
        };

        struct Value: Column<2, NKikimr::NScheme::NTypeIds::Double>
        {
        };

        using TKey = TableKey<Id>;
        using TColumns = TableColumns<Id, Value>;
    };

    using TTables = SchemaTables<NodeRefs, Blobs, ExtraTypes>;
};

NKikimr::NTable::TScheme MakeSchema()
{
    NKikimr::NTable::TDummyEnv env;
    NKikimr::NTable::TDatabase database;
    NKikimr::NIceDb::TNiceDb db(database);
    database.Begin(1, env);
    db.Materialize<TSchema>();
    database.Commit(1, true);
    return database.GetScheme();
}

TResultOrError<TBoundSelect> BindQuery(TStringBuf text)
{
    auto parsed = Parse(text);
    UNIT_ASSERT_C(!HasError(parsed.GetError()), parsed.GetError());
    return Bind(parsed.ExtractResult(), MakeSchema());
}

// Block external values to exercise the same Page/retry path as missing pages
class TTestEnv: public NKikimr::NTable::TDummyEnv
{
public:
    bool BlockBlobs = false;
    size_t Faults = 0;

    TResult Locate(const TMemTable* table, ui64 ref, ui32 tag) noexcept override
    {
        if (BlockBlobs) {
            ++Faults;
            return {true, nullptr};
        }
        return TDummyEnv::Locate(table, ref, tag);
    }
};

struct TExecutorFixture
{
    using TTable = TSchema::NodeRefs;

    TTestEnv Env;
    NKikimr::NTable::TDatabase DB;
    ui64 Stamp = 0;

    TExecutorFixture()
    {
        NKikimr::NIceDb::TNiceDb db(DB);
        DB.Begin(++Stamp, Env);
        db.Materialize<TSchema>();
        DB.Alter().SetFamilyBlobs(TSchema::Blobs::TableId, 0, 32, 64);
        DB.Commit(Stamp, true);

        DB.Begin(++Stamp, Env);
        auto table = db.Table<TTable>();
        table.Key(1, "alpha").Update<TTable::ChildId, TTable::Count>(10, 1);
        table.Key(2, "beta").Update<TTable::ChildId, TTable::Count>(2, 2);
        table.Key(3, "gamma")
            .Update<TTable::ChildId, TTable::Count>(3, Max<ui32>());
        table.Key(4, TString("delta\0tail", 10))
            .Update(
                NKikimr::NIceDb::TNull<TTable::ChildId>(),
                NKikimr::NIceDb::TNull<TTable::Count>());
        table.Key(5, "deleted").Update<TTable::ChildId>(5);
        table.Key(5, "deleted").Delete();
        DB.Commit(Stamp, true);
    }

    TResultOrError<TQueryResult> TryRun(TStringBuf text)
    {
        DB.Begin(++Stamp, Env);
        auto parsed = Parse(text);
        UNIT_ASSERT_C(!HasError(parsed.GetError()), parsed.GetError());
        auto bound = Bind(parsed.ExtractResult(), DB.GetScheme());
        UNIT_ASSERT_C(!HasError(bound.GetError()), bound.GetError());
        auto result = Execute(DB, bound.GetResult());
        DB.Commit(Stamp, false);
        return result;
    }

    TQueryResult Run(TStringBuf text)
    {
        auto result = TryRun(text);
        UNIT_ASSERT_C(!HasError(result.GetError()), result.GetError());
        return result.ExtractResult();
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TQueryBinderTest)
{
    Y_UNIT_TEST(ShouldBindOnlyConsecutiveKeyEqualitiesRequiredByWhere)
    {
        struct TCase
        {
            TString Predicate;
            size_t PrefixSize;
        };

        const TVector<TCase> cases = {
            {"NodeId = 2", 1},
            {"Name = 'beta' AND NodeId = 2", 2},
            {"NodeId = 2 AND (Name = 'beta' OR Name = 'other')", 1},
            {"NodeId = ChildId AND NodeId = 2", 1},
            {"Name = 'beta'", 0},
            {"NodeId > 2", 0},
            {"NodeId IN {2, 3}", 0},
            {"NodeId = ChildId", 0},
            {"(NodeId = 2 AND Name = 'beta') OR ChildId = 3", 0},
        };
        for (const auto& test: cases) {
            auto result =
                BindQuery("SELECT Name FROM NodeRefs WHERE " + test.Predicate);
            UNIT_ASSERT_C(!HasError(result.GetError()), result.GetError());
            const auto bound = result.ExtractResult();
            UNIT_ASSERT_VALUES_EQUAL_C(
                test.PrefixSize,
                bound.KeyPrefix.Cells.size(),
                test.Predicate);
        }

        auto schema = MakeSchema();
        auto* table = schema.Tables.FindPtr(9);
        UNIT_ASSERT(table);
        table->KeyColumns = {7, 3, 1};
        auto parsed = Parse(
            "SELECT Name FROM NodeRefs WHERE NodeId = 2 AND Count = "
            "4294967295");
        UNIT_ASSERT_C(!HasError(parsed.GetError()), parsed.GetError());
        auto result = Bind(parsed.ExtractResult(), schema);
        UNIT_ASSERT_C(!HasError(result.GetError()), result.GetError());
        const auto bound = result.ExtractResult();
        UNIT_ASSERT_VALUES_EQUAL(3, bound.KeyPrefix.KeyColumnCount);
        UNIT_ASSERT_VALUES_EQUAL(1, bound.KeyPrefix.Cells.size());
        UNIT_ASSERT_VALUES_EQUAL(
            NKikimr::NScheme::NTypeIds::Uint32,
            bound.KeyPrefix.Types[0]);
        UNIT_ASSERT_VALUES_EQUAL(
            Max<ui32>(),
            bound.KeyPrefix.Cells[0].AsValue<ui32>());
    }

    Y_UNIT_TEST(ShouldOwnKeyPrefixStrings)
    {
        TBoundKeyPrefix prefix;
        {
            auto result = BindQuery(
                "SELECT Name FROM NodeRefs WHERE "
                "Name = 'a string longer than fourteen bytes' AND NodeId = 2");
            UNIT_ASSERT_C(!HasError(result.GetError()), result.GetError());
            prefix = result.GetResult().KeyPrefix;
        }
        UNIT_ASSERT_VALUES_EQUAL(2, prefix.Cells.size());
        UNIT_ASSERT_VALUES_EQUAL(2, prefix.Cells[0].AsValue<ui64>());
        UNIT_ASSERT_VALUES_EQUAL(
            "a string longer than fourteen bytes",
            prefix.Cells[1].AsBuf());
    }

    Y_UNIT_TEST(ShouldResolveProjectionAndPredicateColumns)
    {
        auto result = BindQuery(
            "SELECT Name, Name FROM NodeRefs "
            "WHERE ChildId = NodeId AND (Name SUBSTR 'foo' OR Count IN {1, 2}) "
            "LIMIT 0");
        UNIT_ASSERT_C(!HasError(result.GetError()), result.GetError());
        auto bound = result.ExtractResult();
        UNIT_ASSERT_VALUES_EQUAL(9, bound.TableId);
        UNIT_ASSERT_VALUES_EQUAL(4, bound.ReadColumnIds.size());
        UNIT_ASSERT_VALUES_EQUAL(3, bound.ReadColumnIds[0]);
        UNIT_ASSERT_VALUES_EQUAL(4, bound.ReadColumnIds[1]);
        UNIT_ASSERT_VALUES_EQUAL(1, bound.ReadColumnIds[2]);
        UNIT_ASSERT_VALUES_EQUAL(7, bound.ReadColumnIds[3]);
        UNIT_ASSERT_VALUES_EQUAL(2, bound.OutputPositions.size());
        UNIT_ASSERT_VALUES_EQUAL(0, bound.OutputPositions[0]);
        UNIT_ASSERT_VALUES_EQUAL(0, bound.OutputPositions[1]);
        const auto* childId = bound.Columns.FindPtr("ChildId");
        UNIT_ASSERT(childId);
        UNIT_ASSERT_VALUES_EQUAL(1, childId->IndexInReadColumnIds);
        UNIT_ASSERT_VALUES_EQUAL(
            NKikimr::NScheme::NTypeIds::Uint64,
            childId->Type.GetTypeId());
        UNIT_ASSERT(bound.Query.Where);
        UNIT_ASSERT(bound.Query.Limit);
        UNIT_ASSERT_VALUES_EQUAL(0, *bound.Query.Limit);
    }

    Y_UNIT_TEST(ShouldRecordColumnPositionsInPredicates)
    {
        auto result =
            BindQuery("SELECT Name FROM NodeRefs WHERE ChildId = NodeId");
        UNIT_ASSERT_C(!HasError(result.GetError()), result.GetError());
        const auto bound = result.ExtractResult();
        UNIT_ASSERT(bound.Query.Where);

        const auto& node =
            std::get<TBinaryOperatorNode>(bound.Query.Where->Node);
        const auto& equal = std::get<TEqualPredicate>(node.Operator);
        UNIT_ASSERT_VALUES_EQUAL(1, equal.IndexInReadColumnIds);

        const auto& other = std::get<TColumnRef>(equal.Value);
        UNIT_ASSERT_VALUES_EQUAL(2, other.IndexInReadColumnIds);
    }

    Y_UNIT_TEST(ShouldExpandStarInColumnIdOrder)
    {
        auto result = BindQuery("SELECT * FROM NodeRefs");
        UNIT_ASSERT_C(!HasError(result.GetError()), result.GetError());
        const auto bound = result.ExtractResult();
        UNIT_ASSERT_VALUES_EQUAL(4, bound.ReadColumnIds.size());
        UNIT_ASSERT_VALUES_EQUAL(4, bound.OutputPositions.size());
        const TVector<ui32> expected = {1, 3, 4, 7};
        for (size_t i = 0; i < expected.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(expected[i], bound.ReadColumnIds[i]);
            UNIT_ASSERT_VALUES_EQUAL(i, bound.OutputPositions[i]);
        }
    }

    Y_UNIT_TEST(ShouldRejectUnknownNamesAndInvalidTypes)
    {
        const TVector<TString> queries = {
            "SELECT * FROM Missing",
            "SELECT Missing FROM NodeRefs",
            "SELECT Name FROM NodeRefs WHERE Missing = 1",
            "SELECT Name FROM NodeRefs WHERE ChildId = Missing",
            "SELECT Name FROM NodeRefs WHERE ChildId = 'hello'",
            "SELECT Name FROM NodeRefs WHERE Name = 1",
            "SELECT Name FROM NodeRefs WHERE ChildId = Name",
            "SELECT Name FROM NodeRefs WHERE ChildId SUBSTR 'x'",
            "SELECT Name FROM NodeRefs WHERE Name SUBSTR ChildId",
            "SELECT Name FROM NodeRefs WHERE Count = 4294967296",
            "SELECT Name FROM NodeRefs WHERE ChildId IN {1, 'x'}",
            "SELECT Name FROM NodeRefs WHERE Name = 'x' OR Missing = 1",
        };
        for (const auto& query: queries) {
            auto result = BindQuery(query);
            UNIT_ASSERT_C(HasError(result.GetError()), query);
            UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, result.GetError().GetCode());
            UNIT_ASSERT(!result.GetError().GetMessage().empty());
        }
    }

    Y_UNIT_TEST(ShouldAcceptNumericBoundariesAndColumnComparisons)
    {
        auto result = BindQuery(
            "SELECT Count FROM NodeRefs WHERE Count = 4294967295 "
            "AND ChildId = 18446744073709551615 AND Count < NodeId");
        UNIT_ASSERT_C(!HasError(result.GetError()), result.GetError());
    }

    Y_UNIT_TEST(ShouldResolveColumnOperandsInInPredicate)
    {
        auto result = BindQuery(
            "SELECT Name FROM NodeRefs WHERE ChildId IN {NodeId, Count, 42}");
        UNIT_ASSERT_C(!HasError(result.GetError()), result.GetError());
        const auto bound = result.ExtractResult();
        UNIT_ASSERT_VALUES_EQUAL(4, bound.ReadColumnIds.size());
        const auto* nodeId = bound.Columns.FindPtr("NodeId");
        const auto* count = bound.Columns.FindPtr("Count");
        UNIT_ASSERT(nodeId);
        UNIT_ASSERT(count);
        UNIT_ASSERT_VALUES_EQUAL(2, nodeId->IndexInReadColumnIds);
        UNIT_ASSERT_VALUES_EQUAL(3, count->IndexInReadColumnIds);
    }

    Y_UNIT_TEST(ShouldAllowProjectionOfTypesUnsupportedInPredicates)
    {
        const TVector<TString> queries = {
            "SELECT Value FROM ExtraTypes",
            "SELECT * FROM ExtraTypes WHERE Id = 1",
        };
        for (const auto& query: queries) {
            auto result = BindQuery(query);
            UNIT_ASSERT_C(!HasError(result.GetError()), result.GetError());
            const auto* value = result.GetResult().Columns.FindPtr("Value");
            UNIT_ASSERT(value);
            UNIT_ASSERT_VALUES_EQUAL(
                NKikimr::NScheme::NTypeIds::Double,
                value->Type.GetTypeId());
        }
    }

    Y_UNIT_TEST(ShouldRejectUnsupportedTypesInPredicates)
    {
        const TVector<TString> rejected = {
            "SELECT Value FROM ExtraTypes WHERE Value = Value",
            "SELECT Value FROM ExtraTypes WHERE Value IN {Value}",
            "SELECT Value FROM ExtraTypes WHERE Id = Value",
            "SELECT Value FROM ExtraTypes WHERE Id IN {Value}",
        };
        for (const auto& query: rejected) {
            auto result = BindQuery(query);
            UNIT_ASSERT_C(HasError(result.GetError()), query);
            UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, result.GetError().GetCode());
            UNIT_ASSERT(!result.GetError().GetMessage().empty());
        }

        const TVector<TString> accepted = {
            "SELECT Value FROM ExtraTypes WHERE Id = Id",
            "SELECT Value FROM ExtraTypes WHERE Id IN {Id}",
        };
        for (const auto& query: accepted) {
            auto result = BindQuery(query);
            UNIT_ASSERT_C(!HasError(result.GetError()), result.GetError());
        }
    }
}

Y_UNIT_TEST_SUITE(TQueryExecutorTest)
{
    Y_UNIT_TEST(ShouldDisplayOtherTypesAsStrings)
    {
        TQueryResult result;
        {
            TExecutorFixture fixture;
            using TTable = TSchema::ExtraTypes;
            fixture.DB.Begin(++fixture.Stamp, fixture.Env);
            NKikimr::NIceDb::TNiceDb db(fixture.DB);
            db.Table<TTable>().Key(1).Update(
                NKikimr::NIceDb::TNull<TTable::Value>());
            db.Table<TTable>().Key(2).Update<TTable::Value>(1.5);
            fixture.DB.Commit(fixture.Stamp, true);

            result = fixture.Run("SELECT Value FROM ExtraTypes WHERE Id >= 1");
        }

        const TVector<TVector<TQueryValue>> expected = {
            {std::monostate{}},
            {TString("1.5")},
        };
        UNIT_ASSERT(result.Rows == expected);
    }

    Y_UNIT_TEST(ShouldFilterByKeyPrefix)
    {
        TExecutorFixture fixture;
        fixture.DB.Begin(++fixture.Stamp, fixture.Env);
        NKikimr::NIceDb::TNiceDb db(fixture.DB);
        using TTable = TSchema::NodeRefs;
        auto table = db.Table<TTable>();
        table.Key(2, "").Update<TTable::Count>(0);
        table.Key(2, "beta2").Update<TTable::Count>(3);
        fixture.DB.Commit(fixture.Stamp, true);

        struct TCase
        {
            TString Predicate;
            TVector<TString> Names;
        };

        const TVector<TCase> cases = {
            {"NodeId = 2", {"", "beta", "beta2"}},
            {"NodeId = 2 LIMIT 1", {""}},
            {"NodeId = 2 LIMIT 0", {}},
            {"NodeId = 2 AND Count = 3 LIMIT 1", {"beta2"}},
            {"Name = 'beta' AND NodeId = 2", {"beta"}},
            {"NodeId = 2 AND Name = ''", {""}},
            {"NodeId = 4 AND Name = 'delta\\0tail'",
             {TString("delta\0tail", 10)}},
            {"NodeId = 2 AND (Name = 'beta' OR Name = 'beta2')",
             {"beta", "beta2"}},
            {"(NodeId = 2 AND Name = 'beta') OR ChildId = 3",
             {"beta", "gamma"}},
            {"Name = 'beta'", {"beta"}},
            {"NodeId = 2 AND NodeId = 3", {}},
            {"NodeId = 2 AND Name = 'missing'", {}},
            {"NodeId = 5", {}},
        };
        for (const auto& test: cases) {
            const auto result = fixture.Run(
                "SELECT Name FROM NodeRefs WHERE " + test.Predicate);
            TVector<TString> names;
            for (const auto& row: result.Rows) {
                names.push_back(std::get<TString>(row[0]));
            }
            UNIT_ASSERT_C(names == test.Names, test.Predicate);
        }
    }

    Y_UNIT_TEST(ShouldProjectDuplicateColumnsAndLimitMatchingRows)
    {
        TExecutorFixture fixture;
        const auto result = fixture.Run(
            "SELECT Name, Name FROM NodeRefs "
            "WHERE ChildId = NodeId AND (Name SUBSTR 'mm' OR Count IN {2}) "
            "LIMIT 1");
        UNIT_ASSERT_VALUES_EQUAL(result.Columns.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(result.Columns[0], "Name");
        UNIT_ASSERT_VALUES_EQUAL(result.Columns[1], "Name");
        UNIT_ASSERT_VALUES_EQUAL(result.Rows.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result.Rows[0].size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(std::get<TString>(result.Rows[0][0]), "beta");
        UNIT_ASSERT_VALUES_EQUAL(std::get<TString>(result.Rows[0][1]), "beta");
    }

    Y_UNIT_TEST(ShouldReturnStarInColumnOrderWithOwnedValuesAndNulls)
    {
        TQueryResult result;
        {
            TExecutorFixture fixture;
            result = fixture.Run("SELECT * FROM NodeRefs");
        }
        const TVector<TString> columns = {"NodeId", "Name", "ChildId", "Count"};
        UNIT_ASSERT(result.Columns == columns);
        UNIT_ASSERT_VALUES_EQUAL(result.Rows.size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(std::get<ui64>(result.Rows[0][0]), 1);
        UNIT_ASSERT_VALUES_EQUAL(std::get<TString>(result.Rows[0][1]), "alpha");
        UNIT_ASSERT_VALUES_EQUAL(std::get<ui64>(result.Rows[0][2]), 10);
        UNIT_ASSERT_VALUES_EQUAL(
            std::get<ui64>(result.Rows[2][3]),
            Max<ui32>());
        UNIT_ASSERT_VALUES_EQUAL(
            std::get<TString>(result.Rows[3][1]),
            TString("delta\0tail", 10));
        UNIT_ASSERT(std::holds_alternative<std::monostate>(result.Rows[3][2]));
        UNIT_ASSERT(std::holds_alternative<std::monostate>(result.Rows[3][3]));
    }

    Y_UNIT_TEST(ShouldEvaluateAllPredicates)
    {
        TExecutorFixture fixture;

        struct TCase
        {
            TString Predicate;
            TVector<ui64> Ids;
        };

        const TVector<TCase> cases = {
            {"Count = NodeId", {1, 2}},
            {"Count != NodeId", {3}},
            {"Count > NodeId", {3}},
            {"Count >= NodeId", {1, 2, 3}},
            {"NodeId < Count", {3}},
            {"NodeId <= Count", {1, 2, 3}},
            {"Name < 'beta'", {1}},
            {"Name >= 'gamma'", {3}},
            {"Name SUBSTR 'mm'", {3}},
            {"Name SUBSTR Name", {1, 2, 3, 4}},
            {"ChildId IN {Count, NodeId}", {2, 3}},
            {"Name IN {'alpha', 'gamma'}", {1, 3}},
            {"ChildId != 0", {1, 2, 3}},
            {"NodeId != ChildId", {1}},
            {"NodeId IN {ChildId, 4}", {2, 3, 4}},
            {"ChildId = 0 OR NodeId = 4", {4}},
            {"ChildId = 0 AND NodeId = 4", {}},
            {"NodeId = 99", {}},
        };
        for (const auto& test: cases) {
            const auto result = fixture.Run(
                "SELECT NodeId FROM NodeRefs WHERE " + test.Predicate);
            TVector<ui64> ids;
            for (const auto& row: result.Rows) {
                ids.push_back(std::get<ui64>(row[0]));
            }
            UNIT_ASSERT_C(ids == test.Ids, test.Predicate);
        }
    }

    Y_UNIT_TEST(ShouldReturnCompleteResultsIncludingZeroLimit)
    {
        TExecutorFixture fixture;
        auto result = fixture.Run("SELECT Name FROM NodeRefs LIMIT 0");
        UNIT_ASSERT(result.Rows.empty());
        UNIT_ASSERT_VALUES_EQUAL(result.Columns.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result.Columns[0], "Name");

        result = fixture.Run("SELECT NodeId FROM NodeRefs LIMIT 2");
        UNIT_ASSERT_VALUES_EQUAL(result.Rows.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(result.Columns[0], "NodeId");

        result = fixture.Run("SELECT * FROM Blobs");
        UNIT_ASSERT(result.Rows.empty());
        UNIT_ASSERT_VALUES_EQUAL(result.Columns.size(), 2);
    }

    Y_UNIT_TEST(ShouldRespectKeyRangeAndRetryAfterPageFault)
    {
        TExecutorFixture fixture;
        using TTable = TSchema::Blobs;
        const TString largeValue(8192, 'x');
        fixture.DB.Begin(++fixture.Stamp, fixture.Env);
        NKikimr::NIceDb::TNiceDb db(fixture.DB);
        db.Table<TTable>().Key(1).Update<TTable::Value>("short");
        db.Table<TTable>().Key(2).Update<TTable::Value>(largeValue);
        db.Table<TTable>().Key(3).Update<TTable::Value>("last");
        NKikimr::NPageCollection::TCookieAllocator cookies(
            1,
            fixture.Stamp,
            {0, 999},
            {{1, 7}});
        fixture.DB.Commit(fixture.Stamp, true, &cookies);

        fixture.Env.BlockBlobs = true;
        auto result = fixture.Run("SELECT * FROM Blobs LIMIT 1");
        UNIT_ASSERT_VALUES_EQUAL(result.Rows.size(), 1);

        for (const auto id: {1, 3}) {
            result = fixture.Run(
                TStringBuilder() << "SELECT * FROM Blobs WHERE Id = " << id);
            UNIT_ASSERT_VALUES_EQUAL(1, result.Rows.size());
            UNIT_ASSERT_VALUES_EQUAL(id, std::get<ui64>(result.Rows[0][0]));
        }
        UNIT_ASSERT_VALUES_EQUAL(fixture.Env.Faults, 0);
        const auto retry = fixture.TryRun("SELECT * FROM Blobs");
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, retry.GetError().GetCode());
        UNIT_ASSERT(retry.GetResult().Rows.empty());
        UNIT_ASSERT(fixture.Env.Faults > 0);

        const auto keyRetry =
            fixture.TryRun("SELECT * FROM Blobs WHERE Id = 2");
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, keyRetry.GetError().GetCode());
        UNIT_ASSERT(keyRetry.GetResult().Rows.empty());

        fixture.Env.BlockBlobs = false;
        result = fixture.Run("SELECT * FROM Blobs");
        UNIT_ASSERT_VALUES_EQUAL(result.Rows.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(std::get<TString>(result.Rows[0][1]), "short");
        UNIT_ASSERT_VALUES_EQUAL(
            std::get<TString>(result.Rows[1][1]),
            largeValue);
    }
}

}   // namespace NCloud::NFileStore::NStorage::NQuery
