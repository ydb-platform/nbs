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
        Tablet.SendRequest(
            std::make_unique<TEvIndexTabletPrivate::TEvExecuteQueryRequest>(
                std::move(query)));
        return Tablet
            .RecvResponse<TEvIndexTabletPrivate::TEvExecuteQueryResponse>();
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

        const TVector<TString> columns = {"ChildId"};
        UNIT_ASSERT_VALUES_EQUAL(columns, response->Result.Columns);
        UNIT_ASSERT_VALUES_EQUAL(1, response->Result.Rows.size());
        UNIT_ASSERT_VALUES_EQUAL(1, response->Result.Rows[0].size());
        UNIT_ASSERT_VALUES_EQUAL(
            nodeId, std::get<ui64>(response->Result.Rows[0][0]));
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
        UNIT_ASSERT_VALUES_EQUAL(1, response->Result.Rows.size());
        UNIT_ASSERT_VALUES_EQUAL(1, response->Result.Rows[0].size());
        UNIT_ASSERT_VALUES_EQUAL(
            nodeId, std::get<ui64>(response->Result.Rows[0][0]));
    }

    Y_UNIT_TEST_F(ShouldReturnQueryErrors, TEnvironment)
    {
        for (const TString query: {"SELECT FROM", "SELECT * FROM MissingTable"})
        {
            const auto response = ExecuteQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_ARGUMENT, response->GetError().GetCode(), query);
            UNIT_ASSERT(response->Result.Rows.empty());
        }
    }
}

}   // namespace NCloud::NFileStore::NStorage
