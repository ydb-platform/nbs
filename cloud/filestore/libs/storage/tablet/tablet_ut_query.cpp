#include "tablet.h"

#include <cloud/filestore/libs/storage/testlib/tablet_client.h>
#include <cloud/filestore/libs/storage/testlib/test_env.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NFileStore::NStorage {
namespace {

////////////////////////////////////////////////////////////////////////////////

struct TEnvironment: public NUnitTest::TBaseFixture
{
    TTestEnv Env;
    const ui32 NodeIdx = Env.AddDynamicNode();
    TIndexTabletClient Tablet;

    TEnvironment()
        : Tablet(Env.GetRuntime(), NodeIdx, Env.BootIndexTablet(NodeIdx))
    {
        Tablet.InitSession("client", "session");
    }

    auto ExecuteQuery(TString query)
    {
        auto request =
            std::make_unique<TEvIndexTablet::TEvExecuteQueryRequest>();
        request->Record.SetQuery(std::move(query));
        Tablet.SendRequest(std::move(request));
        return Tablet.RecvResponse<TEvIndexTablet::TEvExecuteQueryResponse>();
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TIndexTabletTest_Query)
{
    Y_UNIT_TEST_F(ShouldQueryTabletTables, TEnvironment)
    {
        const auto nodeId =
            CreateNode(Tablet, TCreateNodeArgs::File(RootNodeId, "alpha"));

        const auto response = ExecuteQuery("SELECT ChildId FROM NodeRefs");
        UNIT_ASSERT_C(!HasError(response->GetError()), response->GetError());

        const auto& result = response->Record;
        UNIT_ASSERT_VALUES_EQUAL(1, result.ColumnsSize());
        UNIT_ASSERT_VALUES_EQUAL("ChildId", result.GetColumns(0));
        UNIT_ASSERT_VALUES_EQUAL(1, result.RowsSize());
        UNIT_ASSERT_VALUES_EQUAL(1, result.GetRows(0).ValuesSize());
        UNIT_ASSERT_VALUES_EQUAL(
            nodeId, result.GetRows(0).GetValues(0).GetUint64Value());
    }

    Y_UNIT_TEST_F(ShouldQueryFrozenTablet, TEnvironment)
    {
        const auto nodeId =
            CreateNode(Tablet, TCreateNodeArgs::File(RootNodeId, "alpha"));

        NProtoPrivate::TUnsafeChangeTabletStateRequest request;
        request.SetFrozen(true);
        Tablet.UnsafeChangeTabletState(std::move(request));

        const auto rejected = Tablet.AssertCreateNodeFailed(
            TCreateNodeArgs::File(RootNodeId, "blocked"));
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, rejected->GetStatus());

        const auto response = ExecuteQuery("SELECT ChildId FROM NodeRefs");
        UNIT_ASSERT_C(!HasError(response->GetError()), response->GetError());
        const auto& result = response->Record;
        UNIT_ASSERT_VALUES_EQUAL(1, result.RowsSize());
        UNIT_ASSERT_VALUES_EQUAL(1, result.GetRows(0).ValuesSize());
        UNIT_ASSERT_VALUES_EQUAL(
            nodeId, result.GetRows(0).GetValues(0).GetUint64Value());
    }

    Y_UNIT_TEST_F(ShouldReturnQueryErrors, TEnvironment)
    {
        for (const TString query: {"SELECT FROM", "SELECT * FROM MissingTable"})
        {
            const auto response = ExecuteQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_ARGUMENT, response->GetError().GetCode(), query);
            UNIT_ASSERT_VALUES_EQUAL(0, response->Record.RowsSize());
        }
    }
}

}   // namespace NCloud::NFileStore::NStorage
