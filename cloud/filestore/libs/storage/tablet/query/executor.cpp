#include "executor.h"

#include <util/generic/algorithm.h>
#include <util/generic/ylimits.h>
#include <util/string/builder.h>

#include <type_traits>

namespace NCloud::NFileStore::NStorage::NQuery {
namespace {

using namespace NKikimr;

////////////////////////////////////////////////////////////////////////////////

bool IsSupportedNumericType(NScheme::TTypeId type)
{
    return type == NScheme::NTypeIds::Uint32 ||
           type == NScheme::NTypeIds::Uint64;
}

class TBinder
{
private:
    const NTable::TScheme::TTableInfo& Table;
    TBoundSelect& Bound;
    NProto::TError Error;

public:
    TBinder(const NTable::TScheme::TTableInfo& table, TBoundSelect& bound)
        : Table(table)
        , Bound(bound)
    {}

    bool Fail(TString message)
    {
        Error = MakeError(E_ARGUMENT, std::move(message));
        return false;
    }

    TResultOrError<TBoundSelect> Run()
    {
        if (Bound.Query.Columns.empty()) {
            ExpandStar();
        }

        for (const auto& name: Bound.Query.Columns) {
            const auto column = Resolve(name);
            if (HasError(column.GetError())) {
                return column.GetError();
            }
            Bound.OutputPositions.push_back(
                column.GetResult().IndexInReadColumnIds);
        }

        if (Bound.Query.Where && !BindExpression(*Bound.Query.Where)) {
            return Error;
        }

        if (!BuildKeyPrefix()) {
            return Error;
        }
        return std::move(Bound);
    }

    void ExpandStar()
    {
        // Hash-map iteration order is unspecified, so sort by column ID.
        TVector<std::pair<ui32, TString>> columns;
        for (const auto& [id, column]: Table.Columns) {
            columns.emplace_back(id, column.Name);
        }
        Sort(columns);
        for (const auto& column: columns) {
            Bound.Query.Columns.push_back(column.second);
        }
    }

    TResultOrError<TBoundColumn> Resolve(const TString& name)
    {
        if (const auto* boundColumn = Bound.Columns.FindPtr(name)) {
            return *boundColumn;
        }

        const auto* id = Table.ColumnNames.FindPtr(name);
        if (!id) {
            return MakeError(
                E_ARGUMENT,
                TStringBuilder() << "Unknown column '" << name << "' in table '"
                                 << Table.Name << "'");
        }

        const auto* column = Table.Columns.FindPtr(*id);
        if (!column) {
            return MakeError(
                E_INVALID_STATE,
                TStringBuilder()
                    << "Missing schema metadata for column '" << name
                    << "' (id " << *id << ") in table '" << Table.Name << "'");
        }

        const size_t position = Bound.ReadColumnIds.size();
        Bound.ReadColumnIds.push_back(*id);
        const TBoundColumn boundColumn{*id, column->PType, position};
        Bound.Columns.emplace(name, boundColumn);
        return boundColumn;
    }

    bool BindValue(NScheme::TTypeId type, TValue& value)
    {
        if (!IsSupportedNumericType(type) && type != NScheme::NTypeIds::String)
        {
            return Fail(
                "WHERE predicates support only Uint32, Uint64 and String "
                "columns");
        }

        if (const auto* number = std::get_if<ui64>(&value)) {
            if (!IsSupportedNumericType(type)) {
                return Fail("Numeric operand requires a numeric column");
            }
            if (type == NScheme::NTypeIds::Uint32 && *number > Max<ui32>()) {
                return Fail("Numeric literal is out of range for Uint32");
            }
            return true;
        }

        if (std::holds_alternative<TString>(value)) {
            if (type != NScheme::NTypeIds::String) {
                return Fail("String operand requires a String column");
            }
            return true;
        }

        auto& columnRef = std::get<TColumnRef>(value);
        const auto other = Resolve(columnRef.Name);
        if (HasError(other.GetError())) {
            Error = other.GetError();
            return false;
        }
        columnRef.IndexInReadColumnIds = other.GetResult().IndexInReadColumnIds;
        const auto otherType = other.GetResult().Type.GetTypeId();
        if (type != otherType && !(IsSupportedNumericType(type) &&
                                   IsSupportedNumericType(otherType)))
        {
            return Fail("Incompatible column types in predicate");
        }
        return true;
    }

    template <typename TPredicate>
    bool BindPredicate(TPredicate& predicate)
    {
        const auto column = Resolve(predicate.Column);
        if (HasError(column.GetError())) {
            Error = column.GetError();
            return false;
        }
        predicate.IndexInReadColumnIds =
            column.GetResult().IndexInReadColumnIds;
        const auto type = column.GetResult().Type.GetTypeId();
        if constexpr (std::is_same_v<TPredicate, TSubstrPredicate>) {
            if (type != NScheme::NTypeIds::String) {
                return Fail("SUBSTR requires a String column");
            }
        }
        return BindValue(type, predicate.Value);
    }

    bool BindPredicate(TInPredicate& predicate)
    {
        const auto column = Resolve(predicate.Column);
        if (HasError(column.GetError())) {
            Error = column.GetError();
            return false;
        }
        predicate.IndexInReadColumnIds =
            column.GetResult().IndexInReadColumnIds;
        const auto type = column.GetResult().Type.GetTypeId();
        if (predicate.Values.empty()) {
            return Fail("IN requires at least one value");
        }
        for (auto& value: predicate.Values) {
            if (!BindValue(type, value)) {
                return false;
            }
        }
        return true;
    }

    bool BindPredicate(TLogicalExpression& logical)
    {
        if (!logical.Left || !logical.Right) {
            return Fail("Logical expression requires two operands");
        }
        return BindExpression(*logical.Left) && BindExpression(*logical.Right);
    }

    bool BindNode(TBinaryOperatorNode& binary)
    {
        return std::visit(
            [this](auto& predicate) { return BindPredicate(predicate); },
            binary.Operator);
    }

    bool BindNode(TMultiOperatorNode& multi)
    {
        return std::visit(
            [this](auto& predicate) { return BindPredicate(predicate); },
            multi.Operator);
    }

    // Checks expression against the schema and records the row position of
    // columns, so the evaluator does not look up columns by name
    bool BindExpression(TExpression& expression)
    {
        return std::visit(
            [this](auto& node) { return BindNode(node); },
            expression.Node);
    }

    bool BuildKeyPrefix()
    {
        if (!Bound.Query.Where) {
            return true;
        }

        THashMap<ui32, const TValue*> equalities;
        CollectLiteralEqualities(*Bound.Query.Where, equalities);

        TVector<TCell> cells;
        auto& prefix = Bound.KeyPrefix;
        prefix.KeyColumnCount = Table.KeyColumns.size();
        for (const auto id: Table.KeyColumns) {
            const auto* found = equalities.FindPtr(id);
            const auto* column = Table.Columns.FindPtr(id);
            if (!found || !column) {
                break;
            }

            const TValue& literal = **found;
            const auto type = column->PType.GetTypeId();
            prefix.Types.push_back(type);
            if (const auto* number = std::get_if<ui64>(&literal)) {
                cells.push_back(
                    type == NScheme::NTypeIds::Uint32
                        ? TCell::Make(static_cast<ui32>(*number))
                        : TCell::Make(*number));
            } else {
                const auto& text = std::get<TString>(literal);
                cells.push_back(TCell(text.data(), text.size()));
            }
        }
        prefix.Cells = TOwnedCellVec::Make(cells);
        return true;
    }

    template <typename TPredicate>
    void CollectLiteralEqualitiesFromPredicate(
        const TPredicate& predicate,
        THashMap<ui32, const TValue*>& equalities)
    {
        if constexpr (std::is_same_v<TPredicate, TEqualPredicate>) {
            if (!std::holds_alternative<TColumnRef>(predicate.Value)) {
                equalities.emplace(
                    Bound.ReadColumnIds[predicate.IndexInReadColumnIds],
                    &predicate.Value);
            }
        } else if constexpr (std::is_same_v<TPredicate, TLogicalExpression>) {
            if (predicate.Operator == ELogicalOperator::And) {
                CollectLiteralEqualities(*predicate.Left, equalities);
                CollectLiteralEqualities(*predicate.Right, equalities);
            }
        }
    }

    void CollectLiteralEqualities(
        const TExpression& expression,
        THashMap<ui32, const TValue*>& equalities)
    {
        std::visit(
            [&](const auto& node)
            {
                std::visit(
                    [&](const auto& predicate)
                    {
                        CollectLiteralEqualitiesFromPredicate(
                            predicate,
                            equalities);
                    },
                    node.Operator);
            },
            expression.Node);
    }
};

////////////////////////////////////////////////////////////////////////////////

TQueryValue ReadValue(const TCell& cell, NScheme::TTypeInfo type)
{
    if (cell.IsNull()) {
        return std::monostate{};
    }

    switch (type.GetTypeId()) {
        case NScheme::NTypeIds::Uint32:
            return static_cast<ui64>(cell.AsValue<ui32>());
        case NScheme::NTypeIds::Uint64:
            return cell.AsValue<ui64>();
        case NScheme::NTypeIds::String:
            return TString(cell.Data(), cell.Size());
        default: {
            // Other types are display-only, the binder rejects them in WHERE
            TString value;
            DbgPrintValue(value, cell, type);
            return value;
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

class TEvaluator
{
private:
    const TVector<TQueryValue>& Row;

public:
    explicit TEvaluator(const TVector<TQueryValue>& row)
        : Row(row)
    {}

    TQueryValue ResolveValue(ui64 value) const
    {
        return value;
    }

    TQueryValue ResolveValue(const TString& value) const
    {
        return value;
    }

    TQueryValue ResolveValue(const TColumnRef& column) const
    {
        return Row[column.IndexInReadColumnIds];
    }

    TQueryValue EvaluateValue(const TValue& value) const
    {
        return std::visit(
            [this](const auto& operand) { return ResolveValue(operand); },
            value);
    }

    template <typename TPredicate>
    bool EvaluatePredicate(const TPredicate& predicate) const
    {
        const auto& left = Row[predicate.IndexInReadColumnIds];
        const auto right = EvaluateValue(predicate.Value);

        // Currently we don't support IS NULL comparisons
        if (std::holds_alternative<std::monostate>(left) ||
            std::holds_alternative<std::monostate>(right))
        {
            return false;
        }

        // Binder makes sure that left and right are of the same type
        if constexpr (std::is_same_v<TPredicate, TEqualPredicate>) {
            return left == right;
        } else if constexpr (std::is_same_v<TPredicate, TNotEqualPredicate>) {
            return left != right;
        } else if constexpr (std::is_same_v<TPredicate, TGreaterPredicate>) {
            return left > right;
        } else if constexpr (
            std::is_same_v<TPredicate, TGreaterOrEqualPredicate>)
        {
            return left >= right;
        } else if constexpr (std::is_same_v<TPredicate, TLessPredicate>) {
            return left < right;
        } else if constexpr (std::is_same_v<TPredicate, TLessOrEqualPredicate>)
        {
            return left <= right;
        } else {
            static_assert(std::is_same_v<TPredicate, TSubstrPredicate>);
            return std::get<TString>(left).Contains(std::get<TString>(right));
        }
    }

    bool EvaluatePredicate(const TInPredicate& predicate) const
    {
        const auto& left = Row[predicate.IndexInReadColumnIds];
        if (std::holds_alternative<std::monostate>(left)) {
            return false;
        }
        for (const auto& value: predicate.Values) {
            if (left == EvaluateValue(value)) {
                return true;
            }
        }
        return false;
    }

    bool EvaluatePredicate(const TLogicalExpression& logical) const
    {
        if (logical.Operator == ELogicalOperator::And) {
            return Evaluate(*logical.Left) && Evaluate(*logical.Right);
        }
        return Evaluate(*logical.Left) || Evaluate(*logical.Right);
    }

    template <typename TNode>
    bool EvaluateNode(const TNode& node) const
    {
        return std::visit(
            [this](const auto& predicate)
            { return this->EvaluatePredicate(predicate); },
            node.Operator);
    }

    bool Evaluate(const TExpression& expression) const
    {
        return std::visit(
            [this](const auto& node) { return EvaluateNode(node); },
            expression.Node);
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TResultOrError<TBoundSelect> Bind(
    TSelect query,
    const NKikimr::NTable::TScheme& schema)
{
    const auto* tableId = schema.TableNames.FindPtr(query.Table);
    if (!tableId) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder() << "Unknown table '" << query.Table << "'");
    }

    const auto* table = schema.Tables.FindPtr(*tableId);
    if (!table) {
        return MakeError(
            E_INVALID_STATE,
            TStringBuilder() << "Missing schema metadata for table '"
                             << query.Table << "' (id " << *tableId << ")");
    }

    TBoundSelect bound;
    bound.Query = std::move(query);
    bound.TableId = *tableId;
    TBinder binder(*table, bound);

    return binder.Run();
}

TResultOrError<TQueryResult> Execute(
    NKikimr::NTable::TDatabase& db,
    const TBoundSelect& query)
{
    using namespace NKikimr::NTable;

    TQueryResult output;
    output.Columns = query.Query.Columns;

    const ui64 limit = query.Query.Limit.GetOrElse(Max<ui64>());
    if (limit == 0) {
        return output;
    }

    const auto& prefix = query.KeyPrefix;
    TVector<TRawTypeValue> key;
    TKeyRange range;
    if (!prefix.Cells.empty()) {
        // Missing columns in a key are treated as +inf,
        // therefore a MaxKey can stay short so it covers every row with the
        // prefix. MinKey is padded with nulls so it starts at the first row.
        key.resize(prefix.KeyColumnCount);
        for (size_t i = 0; i < prefix.Cells.size(); ++i) {
            // TRawTypeValue stores the pointer, so this must stay a reference
            const auto& cell = prefix.Cells[i];
            key[i] = TRawTypeValue(cell.Data(), cell.Size(), prefix.Types[i]);
        }
        range.MinKey = key;
        range.MaxKey = {key.data(), prefix.Cells.size()};
    }

    auto iterator = db.IterateRange(query.TableId, range, query.ReadColumnIds);
    TVector<TQueryValue> row;
    row.reserve(query.ReadColumnIds.size());
    TEvaluator evaluator(row);

    while (output.Rows.size() < limit) {
        const auto ready = iterator->Next(ENext::Data);
        if (ready == EReady::Page) {
            return MakeError(E_REJECTED, "Query requires a page to be loaded");
        }
        if (ready == EReady::Gone) {
            break;
        }

        const auto values = iterator->GetValues();
        row.clear();
        for (ui32 i = 0; i < values.ColumnCount; ++i) {
            row.push_back(ReadValue(values.Columns[i], values.Types[i]));
        }
        if (query.Query.Where && !evaluator.Evaluate(*query.Query.Where)) {
            continue;
        }

        auto& projected = output.Rows.emplace_back();
        projected.reserve(query.OutputPositions.size());
        for (const auto position: query.OutputPositions) {
            projected.push_back(row[position]);
        }
    }

    return output;
}

}   // namespace NCloud::NFileStore::NStorage::NQuery
