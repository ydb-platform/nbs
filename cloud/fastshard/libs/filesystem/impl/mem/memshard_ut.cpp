#include "memshard.h"

#include <cloud/filestore/public/api/protos/node.pb.h>
#include <cloud/filestore/public/api/protos/session.pb.h>

#include <cloud/fastshard/libs/filesystem/iface/fs.h>
#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/helpers.h>
#include <cloud/storage/core/libs/filesystem/ids.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/size_literals.h>
#include <util/stream/str.h>

#include <sys/stat.h>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TMemShardTest)
{
    //
    // Tablet ut test suite contains tests with memshard w/o
    // CreateNodeUponAccess flag.
    //

    Y_UNIT_TEST(ShouldDumpEmptyLayout)
    {
        constexpr ui32 ShardNo = 77;

        NCloud::NProto::NFastShard::TMemFastShardConfig config;
        auto s = CreateMemFileSystemShard(ShardNo, config);

        TStringStream html;
        s->DumpLayoutHtml(html);
        UNIT_ASSERT_VALUES_EQUAL("", html.Str());

        TStringStream json;
        s->DumpLayoutJson(json);
        UNIT_ASSERT_VALUES_EQUAL("{}", json.Str());
    }

    Y_UNIT_TEST(ShouldFormat)
    {
        constexpr ui32 ShardNo = 77;

        NCloud::NProto::NFastShard::TMemFastShardConfig config;
        config.SetCreateNodeUponAccess(true);
        auto s = CreateMemFileSystemShard(ShardNo, config);

        {
            NFileStore::NProto::TGetNodeAttrRequest request;
            request.SetNodeId(NFileSystem::RootNodeId);
            request.SetName("f0");
            auto response = s->GetNodeAttr(request).GetValue();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response.GetError().GetCode(),
                FormatError(response.GetError()));
        }

        {
            TFileSystemShardStats stats;
            auto e = s->CollectStats(&stats).GetValue();
            UNIT_ASSERT_VALUES_EQUAL_C(S_OK, e.GetCode(), FormatError(e));
            UNIT_ASSERT_VALUES_EQUAL(1, stats.UsedNodeCount);
        }

        {
            auto e = s->Format().GetValue();
            UNIT_ASSERT_VALUES_EQUAL_C(S_OK, e.GetCode(), FormatError(e));
        }

        //
        // All the structures are empty after the format.
        //

        {
            TFileSystemShardStats stats;
            auto e = s->CollectStats(&stats).GetValue();
            UNIT_ASSERT_VALUES_EQUAL_C(S_OK, e.GetCode(), FormatError(e));
            UNIT_ASSERT_VALUES_EQUAL(0, stats.UsedNodeCount);
            UNIT_ASSERT_VALUES_EQUAL(0, stats.UsedNameCount);
            UNIT_ASSERT_VALUES_EQUAL(0, stats.UsedHandleCount);
            UNIT_ASSERT_VALUES_EQUAL(0, stats.UsedPageCount);
        }

        //
        // The shard is usable after the format.
        //

        {
            NFileStore::NProto::TGetNodeAttrRequest request;
            request.SetNodeId(NFileSystem::RootNodeId);
            request.SetName("f1");
            auto response = s->GetNodeAttr(request).GetValue();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response.GetError().GetCode(),
                FormatError(response.GetError()));
        }
    }

    Y_UNIT_TEST(ShouldUpdateTimes)
    {
        constexpr ui32 ShardNo = 77;

        NCloud::NProto::NFastShard::TMemFastShardConfig config;
        auto s = CreateMemFileSystemShard(ShardNo, config);

        using TCreateHandleRequest = NFileStore::NProto::TCreateHandleRequest;
        using TSetNodeAttrRequest = NFileStore::NProto::TSetNodeAttrRequest;

        ui64 nodeId = 0;
        ui64 handle = 0;
        {
            TCreateHandleRequest request;
            request.SetNodeId(NFileSystem::RootNodeId);
            request.SetName("f0");
            request.SetFlags(ProtoFlag(TCreateHandleRequest::E_CREATE));
            request.SetMode(0644);
            auto response = s->CreateHandle(request).GetValue();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response.GetError().GetCode(),
                FormatError(response.GetError()));
            nodeId = response.GetNodeAttr().GetId();
            handle = response.GetHandle();
        }

        //
        // The tests below set the times to this old value and then check
        // which of them an operation changes. This doesn't depend on the
        // clock.
        //

        constexpr ui64 OldTime = 1;

        auto resetTimes = [&]()
        {
            TSetNodeAttrRequest request;
            request.SetNodeId(nodeId);
            request.SetFlags(
                ProtoFlag(TSetNodeAttrRequest::F_SET_ATTR_ATIME) |
                ProtoFlag(TSetNodeAttrRequest::F_SET_ATTR_MTIME) |
                ProtoFlag(TSetNodeAttrRequest::F_SET_ATTR_CTIME));
            auto* update = request.MutableUpdate();
            update->SetATime(OldTime);
            update->SetMTime(OldTime);
            update->SetCTime(OldTime);
            auto response = s->SetNodeAttr(request).GetValue();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response.GetError().GetCode(),
                FormatError(response.GetError()));

            //
            // The times from the request have priority over the current
            // time.
            //

            const auto& attr = response.GetNode();
            UNIT_ASSERT_VALUES_EQUAL(OldTime, attr.GetATime());
            UNIT_ASSERT_VALUES_EQUAL(OldTime, attr.GetMTime());
            UNIT_ASSERT_VALUES_EQUAL(OldTime, attr.GetCTime());
        };

        auto getAttr = [&]()
        {
            NFileStore::NProto::TGetNodeAttrRequest request;
            request.SetNodeId(nodeId);
            auto response = s->GetNodeAttr(request).GetValue();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response.GetError().GetCode(),
                FormatError(response.GetError()));
            return response.GetNode();
        };

        auto write = [&]()
        {
            NFileStore::NProto::TWriteDataRequest request;
            request.SetHandle(handle);
            request.SetBuffer(TString(4_KB, 'x'));
            auto response = s->WriteData(request).GetValue();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response.GetError().GetCode(),
                FormatError(response.GetError()));
        };

        //
        // A write which grows the file changes mtime and ctime.
        //

        resetTimes();
        write();
        {
            const auto attr = getAttr();
            UNIT_ASSERT_VALUES_EQUAL(4_KB, attr.GetSize());
            UNIT_ASSERT_VALUES_EQUAL(OldTime, attr.GetATime());
            UNIT_ASSERT_VALUES_UNEQUAL(OldTime, attr.GetMTime());
            UNIT_ASSERT_VALUES_UNEQUAL(OldTime, attr.GetCTime());
        }

        //
        // A write which keeps the size changes mtime and ctime too.
        //

        resetTimes();
        write();
        {
            const auto attr = getAttr();
            UNIT_ASSERT_VALUES_EQUAL(4_KB, attr.GetSize());
            UNIT_ASSERT_VALUES_EQUAL(OldTime, attr.GetATime());
            UNIT_ASSERT_VALUES_UNEQUAL(OldTime, attr.GetMTime());
            UNIT_ASSERT_VALUES_UNEQUAL(OldTime, attr.GetCTime());
        }

        //
        // A change of the mode changes only ctime.
        //

        resetTimes();
        {
            TSetNodeAttrRequest request;
            request.SetNodeId(nodeId);
            request.SetFlags(ProtoFlag(TSetNodeAttrRequest::F_SET_ATTR_MODE));
            request.MutableUpdate()->SetMode(S_IFREG | 0600);
            auto response = s->SetNodeAttr(request).GetValue();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response.GetError().GetCode(),
                FormatError(response.GetError()));
        }
        {
            const auto attr = getAttr();
            UNIT_ASSERT_VALUES_EQUAL(OldTime, attr.GetATime());
            UNIT_ASSERT_VALUES_EQUAL(OldTime, attr.GetMTime());
            UNIT_ASSERT_VALUES_UNEQUAL(OldTime, attr.GetCTime());
        }

        //
        // A truncate changes mtime and ctime.
        //

        resetTimes();
        {
            TSetNodeAttrRequest request;
            request.SetNodeId(nodeId);
            request.SetFlags(ProtoFlag(TSetNodeAttrRequest::F_SET_ATTR_SIZE));
            request.MutableUpdate()->SetSize(0);
            auto response = s->SetNodeAttr(request).GetValue();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response.GetError().GetCode(),
                FormatError(response.GetError()));
        }
        {
            const auto attr = getAttr();
            UNIT_ASSERT_VALUES_EQUAL(0, attr.GetSize());
            UNIT_ASSERT_VALUES_EQUAL(OldTime, attr.GetATime());
            UNIT_ASSERT_VALUES_UNEQUAL(OldTime, attr.GetMTime());
            UNIT_ASSERT_VALUES_UNEQUAL(OldTime, attr.GetCTime());
        }

        //
        // AllocateData changes mtime and ctime.
        //

        resetTimes();
        {
            NFileStore::NProto::TAllocateDataRequest request;
            request.SetHandle(handle);
            request.SetOffset(0);
            request.SetLength(8_KB);
            auto response = s->AllocateData(request).GetValue();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response.GetError().GetCode(),
                FormatError(response.GetError()));
        }
        {
            const auto attr = getAttr();
            UNIT_ASSERT_VALUES_EQUAL(8_KB, attr.GetSize());
            UNIT_ASSERT_VALUES_EQUAL(OldTime, attr.GetATime());
            UNIT_ASSERT_VALUES_UNEQUAL(OldTime, attr.GetMTime());
            UNIT_ASSERT_VALUES_UNEQUAL(OldTime, attr.GetCTime());
        }

        //
        // An unlink of a node with an open handle keeps the node and changes
        // only ctime.
        //

        resetTimes();
        {
            NFileStore::NProto::TUnlinkNodeRequest request;
            request.SetNodeId(NFileSystem::RootNodeId);
            request.SetName("f0");
            auto response = s->UnlinkNode(request).GetValue();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response.GetError().GetCode(),
                FormatError(response.GetError()));
        }
        {
            const auto attr = getAttr();
            UNIT_ASSERT_VALUES_EQUAL(OldTime, attr.GetATime());
            UNIT_ASSERT_VALUES_EQUAL(OldTime, attr.GetMTime());
            UNIT_ASSERT_VALUES_UNEQUAL(OldTime, attr.GetCTime());
        }
    }

    Y_UNIT_TEST(ShouldCreateNodeUponAccess)
    {
        constexpr ui32 ShardNo = 77;

        NCloud::NProto::NFastShard::TMemFastShardConfig config;
        config.SetCreateNodeUponAccess(true);
        auto s = CreateMemFileSystemShard(ShardNo, config);

        ui64 lastNodeId = 0;
        {
            //
            // Create upon access
            //

            NFileStore::NProto::TGetNodeAttrRequest request;
            request.SetNodeId(NFileSystem::RootNodeId);
            request.SetName("f0");
            auto response = s->GetNodeAttr(request).GetValue();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response.GetError().GetCode(),
                response.GetError().GetMessage());
            const ui64 nodeId = response.GetNode().GetId();
            lastNodeId = nodeId;
            UNIT_ASSERT(nodeId);
            UNIT_ASSERT_C(
                S_IFREG & response.GetNode().GetMode(),
                response.GetNode().GetMode());
            UNIT_ASSERT(response.GetNode().GetUid());
            UNIT_ASSERT(response.GetNode().GetGid());

            //
            // Next accesses should return the same node.
            //

            response = s->GetNodeAttr(request).GetValue();
            UNIT_ASSERT_VALUES_EQUAL(nodeId, response.GetNode().GetId());

            request.SetNodeId(nodeId);
            request.ClearName();
            response = s->GetNodeAttr(request).GetValue();
            UNIT_ASSERT_VALUES_EQUAL(nodeId, response.GetNode().GetId());
        }

        {
            //
            // Create upon access
            //

            NFileStore::NProto::TGetNodeAttrBatchRequest request;
            request.SetNodeId(NFileSystem::RootNodeId);
            request.AddNames("f1");
            auto response = s->GetNodeAttrBatch(request).GetValue();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response.GetError().GetCode(),
                response.GetError().GetMessage());
            UNIT_ASSERT_VALUES_EQUAL(1, response.ResponsesSize());
            const ui64 nodeId = response.GetResponses(0).GetNode().GetId();
            lastNodeId = nodeId;
            UNIT_ASSERT(nodeId);
            UNIT_ASSERT_C(
                S_IFREG & response.GetResponses(0).GetNode().GetMode(),
                response.GetResponses(0).GetNode().GetMode());
            UNIT_ASSERT(response.GetResponses(0).GetNode().GetUid());
            UNIT_ASSERT(response.GetResponses(0).GetNode().GetGid());

            //
            // Next accesses should return the same node.
            //

            response = s->GetNodeAttrBatch(request).GetValue();
            UNIT_ASSERT_VALUES_EQUAL(1, response.ResponsesSize());
            UNIT_ASSERT_VALUES_EQUAL(
                nodeId,
                response.GetResponses(0).GetNode().GetId());
        }

        ui64 handle = 0;
        {
            //
            // Create upon access
            //

            NFileStore::NProto::TCreateHandleRequest request;
            request.SetNodeId(NFileSystem::RootNodeId);
            request.SetName("f2");
            auto response = s->CreateHandle(request).GetValue();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response.GetError().GetCode(),
                response.GetError().GetMessage());
            const ui64 nodeId = response.GetNodeAttr().GetId();
            UNIT_ASSERT(nodeId);
            UNIT_ASSERT_C(
                nodeId > lastNodeId,
                TStringBuilder() << nodeId << ", " << lastNodeId);
            lastNodeId = nodeId;
            UNIT_ASSERT_C(
                S_IFREG & response.GetNodeAttr().GetMode(),
                response.GetNodeAttr().GetMode());
            UNIT_ASSERT(response.GetNodeAttr().GetUid());
            UNIT_ASSERT(response.GetNodeAttr().GetGid());

            //
            // Next accesses should return the same node.
            //

            response = s->CreateHandle(request).GetValue();
            UNIT_ASSERT_VALUES_EQUAL(nodeId, response.GetNodeAttr().GetId());

            request.SetNodeId(nodeId);
            request.ClearName();
            response = s->CreateHandle(request).GetValue();
            UNIT_ASSERT_VALUES_EQUAL(nodeId, response.GetNodeAttr().GetId());

            handle = response.GetHandle();
        }

        {
            //
            // Just testing that basic create still works.
            //

            constexpr ui32 Mode = 0444;
            constexpr ui64 Uid = 1111;
            constexpr ui64 Gid = 2222;
            NFileStore::NProto::TCreateNodeRequest request;
            request.SetNodeId(NFileSystem::RootNodeId);
            request.SetName("f3");
            request.MutableFile()->SetMode(Mode);
            request.SetUid(Uid);
            request.SetGid(Gid);
            auto response = s->CreateNode(request).GetValue();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response.GetError().GetCode(),
                response.GetError().GetMessage());
            const ui64 nodeId = response.GetNode().GetId();
            UNIT_ASSERT(nodeId);
            UNIT_ASSERT_C(
                nodeId > lastNodeId,
                TStringBuilder() << nodeId << ", " << lastNodeId);
            lastNodeId = nodeId;
            UNIT_ASSERT_VALUES_EQUAL(
                S_IFREG | Mode,
                response.GetNode().GetMode());
            UNIT_ASSERT_VALUES_EQUAL(Uid, response.GetNode().GetUid());
            UNIT_ASSERT_VALUES_EQUAL(Gid, response.GetNode().GetGid());

            //
            // Next accesses should return E_FS_EXIST.
            //

            response = s->CreateNode(request).GetValue();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_EXIST,
                response.GetError().GetCode(),
                response.GetError().GetMessage());
        }

        {
            //
            // Nonexistent file - no op.
            //

            NFileStore::NProto::TUnlinkNodeRequest request;
            request.SetNodeId(NFileSystem::RootNodeId);
            request.SetName("f4");
            auto response = s->UnlinkNode(request).GetValue();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response.GetError().GetCode(),
                response.GetError().GetMessage());

            response = s->UnlinkNode(request).GetValue();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response.GetError().GetCode(),
                response.GetError().GetMessage());
        }

        {
            NFileStore::NProto::TWriteDataRequest request;
            request.SetHandle(handle);
            request.SetBuffer(TString(5_KB, 'x'));
            auto response = s->WriteData(request).GetValue();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response.GetError().GetCode(),
                response.GetError().GetMessage());
        }

        TFileSystemShardStats stats;
        auto e = s->CollectStats(&stats).GetValue();
        UNIT_ASSERT_VALUES_EQUAL_C(S_OK, e.GetCode(), e.GetMessage());
        UNIT_ASSERT_VALUES_EQUAL(4, stats.UsedNodeCount);
        UNIT_ASSERT_VALUES_EQUAL(4, stats.UsedNameCount);
        UNIT_ASSERT_VALUES_EQUAL(3, stats.UsedHandleCount);
        UNIT_ASSERT_VALUES_EQUAL(2, stats.UsedPageCount);
    }
}

}   // namespace NCloud::NFastShard
