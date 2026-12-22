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
        const TVector<TVector<NQuery::TQueryValue>> rows = {{nodeId}};
        UNIT_ASSERT(response->Result.Columns == columns);
        UNIT_ASSERT(response->Result.Rows == rows);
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

    Y_UNIT_TEST_F(ShouldQueryAfterReboot, TEnvironment)
    {
        const auto nodeId =
            CreateNode(Tablet, TCreateNodeArgs::File(RootNodeId, "persisted"));
        Tablet.RebootTablet();

        const auto response = ExecuteQuery(
            "SELECT ChildId FROM NodeRefs WHERE NodeId = 1 "
            "AND Name = 'persisted'");
        UNIT_ASSERT_C(!HasError(response->GetError()), response->GetError());
        const TVector<TVector<NQuery::TQueryValue>> rows = {{nodeId}};
        UNIT_ASSERT(response->Result.Rows == rows);
    }
}

}   // namespace NCloud::NFileStore::NStorage
