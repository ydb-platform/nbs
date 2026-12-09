#include "fs_ut_bootstrap.h"
#include "node_attrs_cache.h"
#include "node_ref_cache.h"
#include "ttl_cache.h"
#include "xattr_cache.h"

#include <cloud/filestore/libs/service/error.h>
#include <cloud/filestore/libs/service/filesystem_event.h>
#include <cloud/filestore/libs/vhost/request.h>

#include <cloud/storage/core/libs/common/timer_test.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/system/spin_wait.h>

#include <atomic>

namespace NCloud::NFileStore::NFuse {

using namespace NThreading;
using namespace NCloud::NFileStore::NVhost;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 FileNodeId = 100;
constexpr ui32 CacheTTLMs = 60'000;
constexpr TDuration CacheTTL = TDuration::MilliSeconds(CacheTTLMs);
constexpr ui64 SourceId = 1;

////////////////////////////////////////////////////////////////////////////////

template <class F>
bool WaitForCondition(TDuration timeout, F&& predicate)
{
    TSpinWait sw;
    const auto deadline = TInstant::Now() + timeout;
    while (!predicate()) {
        if (TInstant::Now() > deadline) {
            return false;
        }
        sw.Sleep();
    }
    return true;
}

////////////////////////////////////////////////////////////////////////////////

NProto::TFileStoreFeatures WithFileSystemEvents(
    NProto::TFileStoreFeatures features,
    bool enabled)
{
    features.SetFileSystemEventsEnabled(enabled);
    return features;
}

////////////////////////////////////////////////////////////////////////////////

struct TMetadataCachingEnv
{
    std::shared_ptr<TTestTimer> Timer = std::make_shared<TTestTimer>();
    IMultiFileSystemEventHandlerPtr EventHandler =
        CreateMultiFileSystemEventHandler();
    TBootstrap Bootstrap;

    std::atomic<ui32> NodeCacheTTL = CacheTTLMs;
    std::atomic<ui32> NodeRefCacheTTL = CacheTTLMs;
    std::atomic<ui64> NodeCacheSourceId = UnknownSourceId;
    std::atomic<ui64> NodeRefCacheSourceId = UnknownSourceId;
    std::atomic<ui64> XAttrCacheSourceId = UnknownSourceId;
    // Each GetNodeXAttr response carries a new value.
    std::atomic<ui32> LastXAttrValue = 0;
    std::atomic<ui32> SetXAttrCount = 0;
    std::atomic<ui32> XAttrCacheTTL = CacheTTLMs;
    std::atomic<bool> XAttrExists = true;

    explicit TMetadataCachingEnv(
            NProto::TFileStoreFeatures features = {},
            bool fileSystemEventsEnabled = true)
        : Bootstrap(
              Timer,
              CreateScheduler(),
              WithFileSystemEvents(
                  std::move(features),
                  fileSystemEventsEnabled),
              1000 /* handleOpsQueueStateFileSize */,
              1000 /* writeBackCacheAutomaticFlushPeriodMs */,
              0 /* directoryHandlesInitialDataSize */,
              0 /* directoryHandlesMaxDataAreaStepSize */,
              CreateFileMapMemoryLimiterStub(),
              nullptr /* persistentStateManager */,
              EventHandler)
    {
        Bootstrap.Service->SetHandlerGetNodeAttr(
            [this] (auto callContext, auto request)
            {
                Y_UNUSED(callContext);
                return MakeFuture(HandleGetNodeAttr(*request));
            });
        Bootstrap.Service->SetHandlerGetNodeXAttr(
            [this] (auto callContext, auto request)
            {
                Y_UNUSED(callContext);
                Y_UNUSED(request);
                return MakeFuture(HandleGetNodeXAttr());
            });
        Bootstrap.Service->SetHandlerSetNodeXAttr(
            [this] (auto callContext, auto request)
            {
                Y_UNUSED(callContext);
                Y_UNUSED(request);
                NProto::TSetNodeXAttrResponse response;
                response.SetVersion(++SetXAttrCount);
                response.SetXAttrCacheTTL(XAttrCacheTTL);
                response.SetXAttrCacheSourceId(XAttrCacheSourceId);
                return MakeFuture(response);
            });

        Bootstrap.Start();
    }

    ~TMetadataCachingEnv()
    {
        Bootstrap.Stop();
    }

    NProto::TGetNodeAttrResponse HandleGetNodeAttr(
        const NProto::TGetNodeAttrRequest& request)
    {
        NProto::TGetNodeAttrResponse response;
        auto* node = response.MutableNode();
        if (request.GetName()) {
            node->SetId(FileNodeId);
            node->SetType(NProto::E_REGULAR_NODE);
            response.SetNodeRefCacheTTL(NodeRefCacheTTL);
            response.SetNodeRefCacheSourceId(NodeRefCacheSourceId);
        } else {
            node->SetId(request.GetNodeId());
            node->SetType(
                request.GetNodeId() == RootNodeId
                    ? NProto::E_DIRECTORY_NODE
                    : NProto::E_REGULAR_NODE);
        }
        node->SetMode(0644);
        response.SetNodeCacheTTL(NodeCacheTTL);
        response.SetNodeCacheSourceId(NodeCacheSourceId);
        return response;
    }

    NProto::TGetNodeXAttrResponse HandleGetNodeXAttr()
    {
        const ui32 value = ++LastXAttrValue;
        NProto::TGetNodeXAttrResponse response;
        response.SetXAttrCacheTTL(XAttrCacheTTL);
        response.SetXAttrCacheSourceId(XAttrCacheSourceId);
        if (!XAttrExists) {
            *response.MutableError() = ErrorAttributeDoesNotExist("user.a");
            return response;
        }

        response.SetValue(ToString(value));
        response.SetVersion(value);
        return response;
    }

    TString GetXAttr()
    {
        auto getXAttr = Bootstrap.Fuse->SendRequest<TGetXAttrValueRequest>(
            "user.a",
            FileNodeId);
        return getXAttr.GetValue(WaitTimeout);
    }

    void SetXAttr(const TString& value)
    {
        auto setXAttr = Bootstrap.Fuse->SendRequest<TSetXAttrValueRequest>(
            "user.a",
            value,
            FileNodeId);
        UNIT_ASSERT_NO_EXCEPTION(setXAttr.GetValue(WaitTimeout));
    }

    void AssertXAttrAbsent(const TString& name = "user.a")
    {
        auto getXAttr = Bootstrap.Fuse->SendRequest<TGetXAttrValueRequest>(
            name,
            FileNodeId);
        UNIT_ASSERT_EXCEPTION_SATISFIES(
            getXAttr.GetValue(WaitTimeout),
            TSystemError,
            [] (const TSystemError& e) { return e.Status() == ENODATA; });
    }

    void SendXAttrEvent()
    {
        NProto::TFileSystemEvent event;
        auto* invalidate = event.MutableInvalidateNodeXAttr();
        invalidate->SetNodeId(FileNodeId);
        invalidate->SetName("user.a");
        SendEvent(event);
    }

    void Lookup(const TString& name)
    {
        auto lookup =
            Bootstrap.Fuse->SendRequest<TLookupRequest>(name, RootNodeId);
        UNIT_ASSERT_VALUES_EQUAL(FileNodeId, lookup.GetValue(WaitTimeout));
    }

    void GetAttr(ui64 nodeId)
    {
        auto getAttr = Bootstrap.Fuse->SendRequest<TGetAttrRequest>(nodeId);
        UNIT_ASSERT_NO_EXCEPTION(getAttr.GetValue(WaitTimeout));
    }

    i64 GetCounter(const TString& name)
    {
        Bootstrap.ModuleStatsRegistry->UpdateStats(true);
        auto counters = Bootstrap.GetMetadataCacheCounters();
        UNIT_ASSERT(counters);
        auto counter = counters->FindCounter(name);
        UNIT_ASSERT_C(counter, name);
        return counter->Val();
    }

    void SendEvent(NProto::TFileSystemEvent event)
    {
        event.SetFileSystemId(FileSystemId);
        EventHandler->OnEvent(event);
    }
};

void CheckReadAfterSetXAttrRacingWithDelayedGetXAttr(bool xattrExists)
{
    TMetadataCachingEnv env;
    env.XAttrCacheTTL = 0;
    env.XAttrExists = xattrExists;

    auto setPromise = NewPromise();
    std::atomic<bool> setRequested = false;
    env.Bootstrap.Service->SetHandlerSetNodeXAttr(
        [&] (auto callContext, auto request)
        {
            Y_UNUSED(callContext);
            Y_UNUSED(request);
            setRequested = true;
            NProto::TSetNodeXAttrResponse response;
            response.SetVersion(100);
            return setPromise.GetFuture().Apply(
                [response] (const auto&) { return response; });
        });

    auto getPromise = NewPromise();
    std::atomic<bool> getRequested = false;
    env.Bootstrap.Service->SetHandlerGetNodeXAttr(
        [&] (auto callContext, auto request)
        {
            Y_UNUSED(callContext);
            Y_UNUSED(request);
            auto response = env.HandleGetNodeXAttr();
            if (!getRequested.exchange(true)) {
                return getPromise.GetFuture().Apply(
                    [response] (const auto&) { return response; });
            }
            return MakeFuture(response);
        });

    auto setXAttr = env.Bootstrap.Fuse->SendRequest<TSetXAttrValueRequest>(
        "user.a",
        "new",
        FileNodeId);
    UNIT_ASSERT(WaitForCondition(
        WaitTimeout,
        [&] { return setRequested.load(); }));

    //
    // GetXAttr starts after the invalidation and is processed by the backend
    // before SetXAttr, but its response arrives after the SetXAttr response.
    //

    env.EventHandler->OnDisconnect(1 /* sourceId */);
    auto getXAttr = env.Bootstrap.Fuse->SendRequest<TGetXAttrValueRequest>(
        "user.a",
        FileNodeId);
    UNIT_ASSERT(WaitForCondition(
        WaitTimeout,
        [&] { return getRequested.load(); }));

    setPromise.SetValue();
    UNIT_ASSERT_NO_EXCEPTION(setXAttr.GetValue(WaitTimeout));

    getPromise.SetValue();
    if (xattrExists) {
        UNIT_ASSERT_VALUES_EQUAL("1", getXAttr.GetValue(WaitTimeout));
    } else {
        UNIT_ASSERT_EXCEPTION_SATISFIES(
            getXAttr.GetValue(WaitTimeout),
            TSystemError,
            [] (const TSystemError& e) { return e.Status() == ENODATA; });
    }

    //
    // Neither the older value nor the absence is cached.
    //

    env.XAttrExists = true;
    UNIT_ASSERT_VALUES_EQUAL("2", env.GetXAttr());
    UNIT_ASSERT_VALUES_EQUAL(2, env.GetCounter("GetXAttrCacheMissCount"));
}

//
// Sends a Lookup (if name is set) or a GetAttr of nodeId, delays its backend
// request until race is done and returns the attr and entry timeouts of the
// reply to the guest.
//

std::pair<ui64, ui64> GetTimeoutsUponRace(
    TMetadataCachingEnv& env,
    const TString& name,
    ui64 nodeId,
    const std::function<void()>& race)
{
    auto promise = NewPromise();
    std::atomic<bool> requested = false;
    env.Bootstrap.Service->SetHandlerGetNodeAttr(
        [&] (auto callContext, auto request)
        {
            Y_UNUSED(callContext);
            requested = true;
            auto response = env.HandleGetNodeAttr(*request);
            return promise.GetFuture().Apply(
                [response] (const auto&) { return response; });
        });

    auto release = [&] {
        UNIT_ASSERT(WaitForCondition(
            WaitTimeout,
            [&] { return requested.load(); }));
        race();
        promise.SetValue();
    };

    if (!name.empty()) {
        auto lookup =
            std::make_shared<TLookupRequest>(name, RootNodeId);
        auto future = env.Bootstrap.Fuse->SendRequest(lookup);
        release();
        UNIT_ASSERT_NO_EXCEPTION(future.GetValue(WaitTimeout));
        return {lookup->Out->Body.attr_valid, lookup->Out->Body.entry_valid};
    }

    auto getAttr = std::make_shared<TGetAttrRequest>(nodeId);
    auto future = env.Bootstrap.Fuse->SendRequest(getAttr);
    release();
    UNIT_ASSERT_NO_EXCEPTION(future.GetValue(WaitTimeout));
    return {getAttr->Out->Body.attr_valid, 0};
}

NProto::TNodeAttr MakeFileAttr(ui64 nodeId)
{
    NProto::TNodeAttr attrs;
    attrs.SetId(nodeId);
    attrs.SetType(NProto::E_REGULAR_NODE);
    return attrs;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TFileSystemMetadataCachingTest)
{
    Y_UNIT_TEST(ShouldReplyFromCacheWithinTTL)
    {
        TMetadataCachingEnv env;

        env.Lookup("f");
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("LookupCacheMissCount"));

        //
        // Both the NodeRef and the Node are cached - Lookup and GetAttr are
        // served from the caches.
        //

        env.Lookup("f");
        env.GetAttr(FileNodeId);
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("LookupCacheMissCount"));
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("LookupCacheHitCount"));
        UNIT_ASSERT_VALUES_EQUAL(0, env.GetCounter("GetAttrCacheMissCount"));
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("GetAttrCacheHitCount"));

        //
        // The expired entries are not used.
        //

        env.Timer->AdvanceTime(CacheTTL);
        env.Lookup("f");
        UNIT_ASSERT_VALUES_EQUAL(2, env.GetCounter("LookupCacheMissCount"));

        env.Timer->AdvanceTime(CacheTTL);
        env.GetAttr(FileNodeId);
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("GetAttrCacheMissCount"));

        //
        // GetAttr responses are cached as well.
        //

        env.GetAttr(FileNodeId);
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("GetAttrCacheMissCount"));
    }

    Y_UNIT_TEST(ShouldNotCacheWithoutTTL)
    {
        TMetadataCachingEnv env;

        //
        // No NodeCacheTTL - the node attrs are not cached, so a cached NodeRef
        // alone is not enough to reply to Lookup.
        //

        env.NodeCacheTTL = 0;

        env.Lookup("f");
        env.Lookup("f");
        UNIT_ASSERT_VALUES_EQUAL(2, env.GetCounter("LookupCacheMissCount"));

        env.GetAttr(FileNodeId);
        env.GetAttr(FileNodeId);
        UNIT_ASSERT_VALUES_EQUAL(2, env.GetCounter("GetAttrCacheMissCount"));

        //
        // No NodeRefCacheTTL - the NodeRef is not cached, so the cached node
        // attrs alone are not enough to reply to Lookup. They are still used
        // for GetAttr.
        //

        env.Timer->AdvanceTime(CacheTTL);
        env.NodeCacheTTL = CacheTTLMs;
        env.NodeRefCacheTTL = 0;
        env.Lookup("f");
        env.Lookup("f");
        UNIT_ASSERT_VALUES_EQUAL(4, env.GetCounter("LookupCacheMissCount"));

        env.GetAttr(FileNodeId);
        UNIT_ASSERT_VALUES_EQUAL(2, env.GetCounter("GetAttrCacheMissCount"));
    }

    Y_UNIT_TEST(ShouldInvalidateCachesUponEvents)
    {
        TMetadataCachingEnv env;

        env.Lookup("f");
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("LookupCacheMissCount"));

        NProto::TFileSystemEvent event;
        auto* invalidate = event.MutableInvalidateNodeRef();
        invalidate->SetNodeId(RootNodeId);
        invalidate->SetName("f");
        env.SendEvent(event);

        env.Lookup("f");
        UNIT_ASSERT_VALUES_EQUAL(2, env.GetCounter("LookupCacheMissCount"));

        env.GetAttr(FileNodeId);
        UNIT_ASSERT_VALUES_EQUAL(0, env.GetCounter("GetAttrCacheMissCount"));

        event.Clear();
        event.MutableInvalidateNode()->SetNodeId(FileNodeId);
        env.SendEvent(event);

        env.GetAttr(FileNodeId);
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("GetAttrCacheMissCount"));

        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.GetCounter("InvalidateNodeRefEventCount"));
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("InvalidateNodeEventCount"));
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            env.GetCounter("InvalidateNodeXAttrEventCount"));
        UNIT_ASSERT_VALUES_EQUAL(0, env.GetCounter("InvalidateSourceCount"));
    }

    Y_UNIT_TEST(ShouldInvalidateCachesUponDisconnect)
    {
        TMetadataCachingEnv env;

        env.Lookup("f");
        env.EventHandler->OnDisconnect(1 /* sourceId */);

        env.Lookup("f");
        UNIT_ASSERT_VALUES_EQUAL(2, env.GetCounter("LookupCacheMissCount"));

        env.EventHandler->OnDisconnect(1 /* sourceId */);
        env.GetAttr(FileNodeId);
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("GetAttrCacheMissCount"));
        UNIT_ASSERT_VALUES_EQUAL(2, env.GetCounter("InvalidateSourceCount"));
    }

    Y_UNIT_TEST(ShouldInvalidateCachesOfDisconnectedSourceOnly)
    {
        TMetadataCachingEnv env;
        env.NodeRefCacheSourceId = 1;
        env.NodeCacheSourceId = 2;
        env.XAttrCacheSourceId = 2;

        env.Lookup("f");
        UNIT_ASSERT_VALUES_EQUAL("1", env.GetXAttr());

        //
        // The data of the other sources is kept.
        //

        env.EventHandler->OnDisconnect(3 /* sourceId */);
        env.Lookup("f");
        env.GetAttr(FileNodeId);
        UNIT_ASSERT_VALUES_EQUAL("1", env.GetXAttr());
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("LookupCacheMissCount"));
        UNIT_ASSERT_VALUES_EQUAL(0, env.GetCounter("GetAttrCacheMissCount"));
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("GetXAttrCacheMissCount"));

        //
        // The node attrs and the xattr are dropped, the NodeRef is kept.
        //

        env.EventHandler->OnDisconnect(2 /* sourceId */);
        env.GetAttr(FileNodeId);
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("GetAttrCacheMissCount"));
        UNIT_ASSERT_VALUES_EQUAL("2", env.GetXAttr());
        env.Lookup("f");
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("LookupCacheMissCount"));

        //
        // The NodeRef is dropped, the node attrs are kept.
        //

        env.EventHandler->OnDisconnect(1 /* sourceId */);
        env.Lookup("f");
        UNIT_ASSERT_VALUES_EQUAL(2, env.GetCounter("LookupCacheMissCount"));
        env.GetAttr(FileNodeId);
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("GetAttrCacheMissCount"));
        UNIT_ASSERT_VALUES_EQUAL(3, env.GetCounter("InvalidateSourceCount"));
    }

    Y_UNIT_TEST(ShouldNotCacheResponsesRacingWithDisconnectOfTheirSource)
    {
        TMetadataCachingEnv env;
        env.NodeCacheSourceId = 2;

        auto promise = NewPromise();
        std::atomic<bool> requested = false;
        env.Bootstrap.Service->SetHandlerGetNodeAttr(
            [&] (auto callContext, auto request)
            {
                Y_UNUSED(callContext);
                auto response = env.HandleGetNodeAttr(*request);
                if (!requested.exchange(true)) {
                    return promise.GetFuture().Apply(
                        [response] (const auto&) { return response; });
                }
                return MakeFuture(response);
            });

        //
        // The source of the response is disconnected while the request is
        // in flight - its subscription may have been lost.
        //

        auto getAttr = env.Bootstrap.Fuse->SendRequest<TGetAttrRequest>(
            FileNodeId);
        UNIT_ASSERT(WaitForCondition(
            WaitTimeout,
            [&] { return requested.load(); }));
        env.EventHandler->OnDisconnect(2 /* sourceId */);
        promise.SetValue();
        UNIT_ASSERT_NO_EXCEPTION(getAttr.GetValue(WaitTimeout));

        env.GetAttr(FileNodeId);
        env.GetAttr(FileNodeId);
        UNIT_ASSERT_VALUES_EQUAL(2, env.GetCounter("GetAttrCacheMissCount"));
    }

    Y_UNIT_TEST(ShouldCacheResponsesRacingWithDisconnectOfOtherSources)
    {
        TMetadataCachingEnv env;
        env.NodeCacheSourceId = 2;

        auto promise = NewPromise();
        std::atomic<bool> requested = false;
        env.Bootstrap.Service->SetHandlerGetNodeAttr(
            [&] (auto callContext, auto request)
            {
                Y_UNUSED(callContext);
                auto response = env.HandleGetNodeAttr(*request);
                if (!requested.exchange(true)) {
                    return promise.GetFuture().Apply(
                        [response] (const auto&) { return response; });
                }
                return MakeFuture(response);
            });

        auto getAttr = env.Bootstrap.Fuse->SendRequest<TGetAttrRequest>(
            FileNodeId);
        UNIT_ASSERT(WaitForCondition(
            WaitTimeout,
            [&] { return requested.load(); }));
        env.EventHandler->OnDisconnect(3 /* sourceId */);
        promise.SetValue();
        UNIT_ASSERT_NO_EXCEPTION(getAttr.GetValue(WaitTimeout));

        env.GetAttr(FileNodeId);
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("GetAttrCacheMissCount"));
    }

    Y_UNIT_TEST(ShouldInvalidateXAttrCacheUponEvents)
    {
        TMetadataCachingEnv env;

        UNIT_ASSERT_VALUES_EQUAL("1", env.GetXAttr());
        UNIT_ASSERT_VALUES_EQUAL("1", env.GetXAttr());
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("GetXAttrCacheMissCount"));

        env.SendXAttrEvent();
        UNIT_ASSERT_VALUES_EQUAL("2", env.GetXAttr());
        UNIT_ASSERT_VALUES_EQUAL(2, env.GetCounter("GetXAttrCacheMissCount"));

        //
        // The cached absence is invalidated as well.
        //

        env.XAttrExists = false;
        env.SendXAttrEvent();
        env.AssertXAttrAbsent();
        env.AssertXAttrAbsent();
        UNIT_ASSERT_VALUES_EQUAL(3, env.GetCounter("GetXAttrCacheMissCount"));

        env.XAttrExists = true;
        env.SendXAttrEvent();
        UNIT_ASSERT_VALUES_EQUAL("4", env.GetXAttr());

        //
        // A disconnect invalidates everything.
        //

        env.EventHandler->OnDisconnect(1 /* sourceId */);
        UNIT_ASSERT_VALUES_EQUAL("5", env.GetXAttr());
        UNIT_ASSERT_VALUES_EQUAL(5, env.GetCounter("GetXAttrCacheMissCount"));
        UNIT_ASSERT_VALUES_EQUAL(2, env.GetCounter("GetXAttrCacheHitCount"));
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            env.GetCounter("InvalidateNodeXAttrEventCount"));
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("InvalidateSourceCount"));
    }

    Y_UNIT_TEST(ShouldInvalidateXAttrsCachedUponSetXAttr)
    {
        TMetadataCachingEnv env;

        env.SetXAttr("x");
        UNIT_ASSERT_VALUES_EQUAL("x", env.GetXAttr());
        UNIT_ASSERT_VALUES_EQUAL(0, env.GetCounter("GetXAttrCacheMissCount"));
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("GetXAttrCacheHitCount"));

        env.SendXAttrEvent();
        UNIT_ASSERT_VALUES_EQUAL("1", env.GetXAttr());
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("GetXAttrCacheMissCount"));
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.GetCounter("InvalidateNodeXAttrEventCount"));
    }

    Y_UNIT_TEST(ShouldInvalidateCachedXAttrWhenSetPosixAclClearsIt)
    {
        // The local backend can clear an ACL even with guest ACLs disabled.
        for (const bool guestPosixAclEnabled: {false, true}) {
            NProto::TFileStoreFeatures features;
            features.SetGuestPosixAclEnabled(guestPosixAclEnabled);
            for (const TString name:
                 {"system.posix_acl_access", "system.posix_acl_default"})
            {
                TMetadataCachingEnv env(features);
                env.SetXAttr("unrelated");

                const auto getAcl = [&] {
                    return env.Bootstrap.Fuse
                        ->SendRequest<TGetXAttrValueRequest>(name, FileNodeId)
                        .GetValue(WaitTimeout);
                };
                // The backend would return "2" on a second read, so the
                // second "1" confirms the ACL is cached.
                UNIT_ASSERT_VALUES_EQUAL("1", getAcl());
                UNIT_ASSERT_VALUES_EQUAL("1", getAcl());

                env.XAttrExists = false;
                auto setAcl = env.Bootstrap.Fuse
                    ->SendRequest<TSetXAttrValueRequest>(
                        name,
                        "header",
                        FileNodeId);
                UNIT_ASSERT_NO_EXCEPTION(setAcl.GetValue(WaitTimeout));

                // The first read fetches and caches the ACL's absence.
                // The second read uses the cached absence.
                env.AssertXAttrAbsent(name);
                env.AssertXAttrAbsent(name);
                UNIT_ASSERT_VALUES_EQUAL("unrelated", env.GetXAttr());
                UNIT_ASSERT_VALUES_EQUAL(
                    2,
                    env.GetCounter("GetXAttrCacheMissCount"));
            }
        }
    }

    Y_UNIT_TEST(ShouldCacheXAttrsForXAttrCacheTTLOrXAttrCacheTimeout)
    {
        TMetadataCachingEnv env;

        //
        // A nonzero XAttrCacheTTL is used instead of XAttrCacheTimeout (15s
        // by default).
        //

        UNIT_ASSERT_VALUES_EQUAL("1", env.GetXAttr());
        env.Timer->AdvanceTime(TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL("1", env.GetXAttr());
        env.Timer->AdvanceTime(CacheTTL);
        UNIT_ASSERT_VALUES_EQUAL("2", env.GetXAttr());

        //
        // Zero XAttrCacheTTL - the backend doesn't support FileSystemEvents,
        // XAttrCacheTimeout is used.
        //

        env.XAttrCacheTTL = 0;
        env.Timer->AdvanceTime(CacheTTL);
        UNIT_ASSERT_VALUES_EQUAL("3", env.GetXAttr());
        UNIT_ASSERT_VALUES_EQUAL("3", env.GetXAttr());
        env.Timer->AdvanceTime(TDuration::Seconds(15));
        UNIT_ASSERT_VALUES_EQUAL("4", env.GetXAttr());
    }

    Y_UNIT_TEST(ShouldNotCacheXAttrsRacingWithInvalidations)
    {
        TMetadataCachingEnv env;

        //
        // The first request is delayed until the invalidation is applied.
        //

        auto promise = NewPromise<NProto::TGetNodeXAttrResponse>();
        std::atomic<bool> requested = false;
        env.Bootstrap.Service->SetHandlerGetNodeXAttr(
            [&] (auto callContext, auto request)
            {
                Y_UNUSED(callContext);
                Y_UNUSED(request);
                auto response = env.HandleGetNodeXAttr();
                if (!requested.exchange(true)) {
                    return promise.GetFuture().Apply(
                        [response] (const auto&) { return response; });
                }
                return MakeFuture(response);
            });

        auto getXAttr = env.Bootstrap.Fuse->SendRequest<TGetXAttrValueRequest>(
            "user.a",
            FileNodeId);
        UNIT_ASSERT(WaitForCondition(
            WaitTimeout,
            [&] { return requested.load(); }));

        env.SendXAttrEvent();
        promise.SetValue({});
        UNIT_ASSERT_VALUES_EQUAL("1", getXAttr.GetValue(WaitTimeout));

        UNIT_ASSERT_VALUES_EQUAL("2", env.GetXAttr());
        UNIT_ASSERT_VALUES_EQUAL(2, env.GetCounter("GetXAttrCacheMissCount"));
    }

    Y_UNIT_TEST(ShouldReadAfterSetXAttrRacingWithInvalidations)
    {
        TMetadataCachingEnv env;
        env.XAttrCacheTTL = 0;

        //
        // SetXAttr is delayed until a GetXAttr started after an invalidation
        // caches the old value.
        //

        auto promise = NewPromise();
        std::atomic<bool> requested = false;
        env.Bootstrap.Service->SetHandlerSetNodeXAttr(
            [&] (auto callContext, auto request)
            {
                Y_UNUSED(callContext);
                Y_UNUSED(request);
                requested = true;
                NProto::TSetNodeXAttrResponse response;
                response.SetVersion(100);
                return promise.GetFuture().Apply(
                    [response] (const auto&) { return response; });
            });

        auto setXAttr =
            env.Bootstrap.Fuse->SendRequest<TSetXAttrValueRequest>(
                "user.a",
                "new",
                FileNodeId);
        UNIT_ASSERT(WaitForCondition(
            WaitTimeout,
            [&] { return requested.load(); }));

        env.EventHandler->OnDisconnect(1 /* sourceId */);
        UNIT_ASSERT_VALUES_EQUAL("1", env.GetXAttr());
        UNIT_ASSERT_VALUES_EQUAL("1", env.GetXAttr());
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("GetXAttrCacheMissCount"));

        //
        // The SetXAttr response may not be cached, but it invalidates the
        // older value.
        //

        promise.SetValue();
        UNIT_ASSERT_NO_EXCEPTION(setXAttr.GetValue(WaitTimeout));
        UNIT_ASSERT_VALUES_EQUAL("2", env.GetXAttr());
        UNIT_ASSERT_VALUES_EQUAL(2, env.GetCounter("GetXAttrCacheMissCount"));
    }

    Y_UNIT_TEST(ShouldReadAfterSetXAttrRacingWithAbsentXAttr)
    {
        TMetadataCachingEnv env;
        env.XAttrCacheTTL = 0;
        env.XAttrExists = false;

        //
        // The absence is found out before SetXAttr, but the response arrives
        // after the SetXAttr response.
        //

        auto promise = NewPromise<NProto::TGetNodeXAttrResponse>();
        std::atomic<bool> requested = false;
        env.Bootstrap.Service->SetHandlerGetNodeXAttr(
            [&] (auto callContext, auto request)
            {
                Y_UNUSED(callContext);
                Y_UNUSED(request);
                auto response = env.HandleGetNodeXAttr();
                if (!requested.exchange(true)) {
                    return promise.GetFuture().Apply(
                        [response] (const auto&) { return response; });
                }
                return MakeFuture(response);
            });

        auto getXAttr = env.Bootstrap.Fuse->SendRequest<TGetXAttrValueRequest>(
            "user.a",
            FileNodeId);
        UNIT_ASSERT(WaitForCondition(
            WaitTimeout,
            [&] { return requested.load(); }));

        env.SetXAttr("new");
        UNIT_ASSERT_VALUES_EQUAL("new", env.GetXAttr());

        //
        // The absence has been found out by a request started before the
        // SetXAttr response - it is not cached, the set value is kept.
        //

        promise.SetValue({});
        UNIT_ASSERT_EXCEPTION_SATISFIES(
            getXAttr.GetValue(WaitTimeout),
            TSystemError,
            [] (const TSystemError& e) { return e.Status() == ENODATA; });

        UNIT_ASSERT_VALUES_EQUAL("new", env.GetXAttr());
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("GetXAttrCacheMissCount"));
    }

    Y_UNIT_TEST(ShouldReadAfterSetXAttrRacingWithDelayedGetXAttr)
    {
        CheckReadAfterSetXAttrRacingWithDelayedGetXAttr(
            true /* xattrExists */);
    }

    Y_UNIT_TEST(ShouldReadAfterSetXAttrRacingWithDelayedAbsentXAttr)
    {
        CheckReadAfterSetXAttrRacingWithDelayedGetXAttr(
            false /* xattrExists */);
    }

    Y_UNIT_TEST(ShouldNotCacheXAttrsRacingWithOwnFailedReplace)
    {
        TMetadataCachingEnv env;
        env.XAttrCacheTTL = 0;

        //
        // GetXAttr is processed by the backend before the xattr is removed by
        // another client, its response arrives after the response to the own
        // failed SetXAttr with XATTR_REPLACE.
        //

        auto promise = NewPromise<NProto::TGetNodeXAttrResponse>();
        std::atomic<bool> requested = false;
        env.Bootstrap.Service->SetHandlerGetNodeXAttr(
            [&] (auto callContext, auto request)
            {
                Y_UNUSED(callContext);
                Y_UNUSED(request);
                auto response = env.HandleGetNodeXAttr();
                if (!requested.exchange(true)) {
                    return promise.GetFuture().Apply(
                        [response] (const auto&) { return response; });
                }
                return MakeFuture(response);
            });
        env.Bootstrap.Service->SetHandlerSetNodeXAttr(
            [] (auto callContext, auto request)
            {
                Y_UNUSED(callContext);
                Y_UNUSED(request);
                return MakeFuture<NProto::TSetNodeXAttrResponse>(
                    TErrorResponse(ErrorAttributeDoesNotExist("user.a")));
            });

        auto getXAttr = env.Bootstrap.Fuse->SendRequest<TGetXAttrValueRequest>(
            "user.a",
            FileNodeId);
        UNIT_ASSERT(WaitForCondition(
            WaitTimeout,
            [&] { return requested.load(); }));

        auto setXAttr =
            env.Bootstrap.Fuse->SendRequest<TSetXAttrValueRequest>(
                "user.a",
                "new",
                FileNodeId);
        UNIT_ASSERT(setXAttr.Wait(WaitTimeout));
        env.XAttrExists = false;

        //
        // The older value is not cached, the own absence is kept.
        //

        promise.SetValue({});
        UNIT_ASSERT_VALUES_EQUAL("1", getXAttr.GetValue(WaitTimeout));
        env.AssertXAttrAbsent();
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("GetXAttrCacheMissCount"));
    }

    Y_UNIT_TEST(ShouldNotCacheResponsesRacingWithInvalidations)
    {
        TMetadataCachingEnv env;

        //
        // The invalidation is applied while the request is in flight - the
        // response may be stale.
        //

        //
        // The first request is delayed until the invalidations are applied.
        //

        auto promise = NewPromise<NProto::TGetNodeAttrResponse>();
        std::atomic<bool> requested = false;
        env.Bootstrap.Service->SetHandlerGetNodeAttr(
            [&] (auto callContext, auto request)
            {
                Y_UNUSED(callContext);
                auto response = env.HandleGetNodeAttr(*request);
                if (!requested.exchange(true)) {
                    return promise.GetFuture().Apply(
                        [response] (const auto&) { return response; });
                }
                return MakeFuture(response);
            });

        auto lookup =
            env.Bootstrap.Fuse->SendRequest<TLookupRequest>("f", RootNodeId);
        UNIT_ASSERT(WaitForCondition(
            WaitTimeout,
            [&] { return requested.load(); }));

        NProto::TFileSystemEvent event;
        auto* invalidate = event.MutableInvalidateNodeRef();
        invalidate->SetNodeId(RootNodeId);
        invalidate->SetName("f");
        env.SendEvent(event);

        event.Clear();
        event.MutableInvalidateNode()->SetNodeId(FileNodeId);
        env.SendEvent(event);

        promise.SetValue({});
        UNIT_ASSERT_VALUES_EQUAL(FileNodeId, lookup.GetValue(WaitTimeout));

        env.GetAttr(FileNodeId);
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("GetAttrCacheMissCount"));
        env.Lookup("f");
        UNIT_ASSERT_VALUES_EQUAL(2, env.GetCounter("LookupCacheMissCount"));
    }

    Y_UNIT_TEST(ShouldApplyNodeAttrsCacheLimitFromFeatures)
    {
        constexpr ui32 Limit = 16;

        NProto::TFileStoreFeatures features;
        features.SetNodeAttrsCacheLimit(Limit);
        TMetadataCachingEnv env(features);

        //
        // Limit + 1 nodes are cached - at least one of the first Limit nodes
        // is evicted.
        //

        for (ui32 i = 0; i <= Limit; ++i) {
            env.GetAttr(RootNodeId + i);
        }
        for (ui32 i = 0; i < Limit; ++i) {
            env.GetAttr(RootNodeId + i);
        }

        UNIT_ASSERT_GT(env.GetCounter("GetAttrCacheMissCount"), Limit + 1);
    }

    Y_UNIT_TEST(ShouldApplyNodeRefCacheLimitFromFeatures)
    {
        constexpr ui32 Limit = 16;

        NProto::TFileStoreFeatures features;
        features.SetNodeRefCacheLimit(Limit);
        TMetadataCachingEnv env(features);

        //
        // Limit + 1 NodeRefs are cached - at least one of the first Limit
        // NodeRefs is evicted.
        //

        for (ui32 i = 0; i <= Limit; ++i) {
            env.Lookup(ToString(i));
        }
        for (ui32 i = 0; i < Limit; ++i) {
            env.Lookup(ToString(i));
        }

        UNIT_ASSERT_GT(env.GetCounter("LookupCacheMissCount"), Limit + 1);
    }

    Y_UNIT_TEST(ShouldNotAllowGuestCachingUponLookupAndLocalChangeRace)
    {
        TMetadataCachingEnv env;
        env.Bootstrap.Service->SetHandlerSetNodeAttr(
            [] (auto callContext, auto request)
            {
                Y_UNUSED(callContext);
                NProto::TSetNodeAttrResponse response;
                *response.MutableNode() = MakeFileAttr(request->GetNodeId());
                return MakeFuture(response);
            });

        const auto timeouts = GetTimeoutsUponRace(
            env,
            "f",
            InvalidNodeId,
            [&] {
                auto setAttr =
                    env.Bootstrap.Fuse->SendRequest<TSetAttrRequest>(
                        FileNodeId,
                        0 /* fh */);
                UNIT_ASSERT_NO_EXCEPTION(setAttr.GetValue(WaitTimeout));
            });
        UNIT_ASSERT_VALUES_EQUAL(0, timeouts.first);
        UNIT_ASSERT_VALUES_EQUAL(0, timeouts.second);

        //
        // Without a race the guest may cache the reply.
        //

        const auto noRaceTimeouts =
            GetTimeoutsUponRace(env, "f", InvalidNodeId, [] {});
        UNIT_ASSERT_GT(noRaceTimeouts.first, 0);
        UNIT_ASSERT_GT(noRaceTimeouts.second, 0);
    }

    Y_UNIT_TEST(ShouldNotAllowGuestCachingUponGetAttrAndEventRace)
    {
        TMetadataCachingEnv env;

        const auto timeouts = GetTimeoutsUponRace(
            env,
            {} /* name */,
            FileNodeId,
            [&] {
                NProto::TFileSystemEvent event;
                event.MutableInvalidateNode()->SetNodeId(FileNodeId);
                env.SendEvent(event);
            });
        UNIT_ASSERT_VALUES_EQUAL(0, timeouts.first);
    }

    Y_UNIT_TEST(ShouldNotAllowGuestCachingUponEvictedInvalidation)
    {
        constexpr ui32 Limit = 16;

        NProto::TFileStoreFeatures features;
        features.SetNodeAttrsCacheLimit(Limit);
        TMetadataCachingEnv env(features);

        //
        // The invalidations of many other nodes may evict the invalidation of
        // the requested node - the reply still may not be cached.
        //

        const auto timeouts = GetTimeoutsUponRace(
            env,
            {} /* name */,
            FileNodeId,
            [&] {
                for (ui64 i = 0; i <= 64 * Limit; ++i) {
                    NProto::TFileSystemEvent event;
                    event.MutableInvalidateNode()->SetNodeId(FileNodeId + i);
                    env.SendEvent(event);
                }
            });
        UNIT_ASSERT_VALUES_EQUAL(0, timeouts.first);
    }

    Y_UNIT_TEST(ShouldAllowGuestCachingOfOwnChanges)
    {
        TMetadataCachingEnv env;

        std::atomic<ui64> lastNodeId = FileNodeId;
        env.Bootstrap.Service->SetHandlerCreateNode(
            [&] (auto callContext, auto request)
            {
                Y_UNUSED(callContext);
                NProto::TCreateNodeResponse response;
                auto* node = response.MutableNode();
                if (request->HasLink()) {
                    *node = MakeFileAttr(request->GetLink().GetTargetNode());
                } else {
                    *node = MakeFileAttr(++lastNodeId);
                    if (request->HasDirectory()) {
                        node->SetType(NProto::E_DIRECTORY_NODE);
                    } else if (request->HasSymLink()) {
                        node->SetType(NProto::E_LINK_NODE);
                    }
                }
                return MakeFuture(response);
            });
        env.Bootstrap.Service->SetHandlerCreateHandle(
            [&] (auto callContext, auto request)
            {
                Y_UNUSED(callContext);
                Y_UNUSED(request);
                NProto::TCreateHandleResponse response;
                response.SetHandle(1);
                *response.MutableNodeAttr() = MakeFileAttr(++lastNodeId);
                return MakeFuture(response);
            });

        env.Bootstrap.Service->SetHandlerSetNodeAttr(
            [] (auto callContext, auto request)
            {
                Y_UNUSED(callContext);
                NProto::TSetNodeAttrResponse response;
                *response.MutableNode() = MakeFileAttr(request->GetNodeId());
                return MakeFuture(response);
            });

        auto assertCacheable = [] (const fuse_entry_out& entry)
        {
            UNIT_ASSERT_GT(entry.attr_valid, 0);
            UNIT_ASSERT_GT(entry.entry_valid, 0);
        };

        auto check = [&] {
            auto mkDir = std::make_shared<TMkDirRequest>("d", RootNodeId);
            env.Bootstrap.Fuse->SendRequest(mkDir).GetValue(WaitTimeout);
            assertCacheable(mkDir->Out->Body);

            auto mkNode = std::make_shared<TMkNodeRequest>("n", RootNodeId);
            env.Bootstrap.Fuse->SendRequest(mkNode).GetValue(WaitTimeout);
            assertCacheable(mkNode->Out->Body);

            auto symLink =
                std::make_shared<TSymLinkRequest>("s", "t", RootNodeId);
            env.Bootstrap.Fuse->SendRequest(symLink).GetValue(WaitTimeout);
            assertCacheable(symLink->Out->Body);

            auto link =
                std::make_shared<TLinkRequest>("l", FileNodeId, RootNodeId);
            env.Bootstrap.Fuse->SendRequest(link).GetValue(WaitTimeout);
            assertCacheable(link->Out->Body);

            auto create =
                std::make_shared<TCreateHandleRequest>("c", RootNodeId);
            create->In->Body.flags = O_CREAT | O_RDWR;
            create->In->Body.mode = 0644;
            env.Bootstrap.Fuse->SendRequest(create).GetValue(WaitTimeout);
            assertCacheable(create->Out->Body.Entry);

            auto setAttr =
                std::make_shared<TSetAttrRequest>(FileNodeId, 0 /* fh */);
            env.Bootstrap.Fuse->SendRequest(setAttr).GetValue(WaitTimeout);
            UNIT_ASSERT_GT(setAttr->Out->Body.attr_valid, 0);
        };

        check();

        //
        // The invalidations of everything raise the watermark.
        //

        env.EventHandler->OnDisconnect(1 /* sourceId */);
        check();
    }

    Y_UNIT_TEST(ShouldNotAllowGuestCachingUponSetAttrAndEventRace)
    {
        TMetadataCachingEnv env;

        auto promise = NewPromise();
        std::atomic<bool> requested = false;
        env.Bootstrap.Service->SetHandlerSetNodeAttr(
            [&] (auto callContext, auto request)
            {
                Y_UNUSED(callContext);
                requested = true;
                NProto::TSetNodeAttrResponse response;
                *response.MutableNode() = MakeFileAttr(request->GetNodeId());
                return promise.GetFuture().Apply(
                    [response] (const auto&) { return response; });
            });

        auto setAttr =
            std::make_shared<TSetAttrRequest>(FileNodeId, 0 /* fh */);
        auto future = env.Bootstrap.Fuse->SendRequest(setAttr);
        UNIT_ASSERT(WaitForCondition(
            WaitTimeout,
            [&] { return requested.load(); }));

        //
        // The node is changed by another client while SetAttr is in flight -
        // the response may not reflect that change.
        //

        NProto::TFileSystemEvent event;
        event.MutableInvalidateNode()->SetNodeId(FileNodeId);
        env.SendEvent(event);

        promise.SetValue();
        UNIT_ASSERT_NO_EXCEPTION(future.GetValue(WaitTimeout));
        UNIT_ASSERT_VALUES_EQUAL(0, setAttr->Out->Body.attr_valid);
    }

    Y_UNIT_TEST(ShouldIgnoreCacheTTLsWithoutFileSystemEvents)
    {
        //
        // The backend returns nonzero TTLs, but the session has started
        // without the FileSystemEvents - the invalidations would not be
        // received.
        //

        TMetadataCachingEnv env(
            {} /* features */,
            false /* fileSystemEventsEnabled */);

        env.Lookup("f");
        env.Lookup("f");
        UNIT_ASSERT_VALUES_EQUAL(2, env.GetCounter("LookupCacheMissCount"));

        env.GetAttr(FileNodeId);
        env.GetAttr(FileNodeId);
        UNIT_ASSERT_VALUES_EQUAL(2, env.GetCounter("GetAttrCacheMissCount"));

        //
        // The xattrs fall back to XAttrCacheTimeout.
        //

        UNIT_ASSERT_VALUES_EQUAL("1", env.GetXAttr());
        UNIT_ASSERT_VALUES_EQUAL("1", env.GetXAttr());
        env.Timer->AdvanceTime(TDuration::Seconds(15));
        UNIT_ASSERT_VALUES_EQUAL("2", env.GetXAttr());
    }

    Y_UNIT_TEST(ShouldCacheAttrsOfNodesNotLookedUp)
    {
        TMetadataCachingEnv env;

        //
        // The guest never looks the root up.
        //

        env.GetAttr(RootNodeId);
        env.GetAttr(RootNodeId);
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("GetAttrCacheMissCount"));
    }

    Y_UNIT_TEST(ShouldInvalidateAccessAclUponChmod)
    {
        // Disable filesystem events to exercise invalidation by the SetAttr
        // completion handler.
        TMetadataCachingEnv env({}, false /* fileSystemEventsEnabled */);
        env.Bootstrap.Service->SetHandlerSetNodeAttr(
            [] (auto, auto request)
            {
                NProto::TSetNodeAttrResponse response;
                *response.MutableNode() = MakeFileAttr(request->GetNodeId());
                return MakeFuture(response);
            });

        const auto getAcl = [&] {
            return env.Bootstrap.Fuse->SendRequest<TGetXAttrValueRequest>(
                "system.posix_acl_access",
                FileNodeId).GetValue(WaitTimeout);
        };

        // The mock returns a new value on every backend read, so the ACL
        // value shows when the cache was refreshed.
        UNIT_ASSERT_VALUES_EQUAL("1", getAcl());
        UNIT_ASSERT_VALUES_EQUAL("1", getAcl());
        env.SetXAttr("unrelated");

        auto setAttr =
            std::make_shared<TSetAttrRequest>(FileNodeId, 0 /* fh */);
        UNIT_ASSERT_NO_EXCEPTION(
            env.Bootstrap.Fuse->SendRequest(setAttr).GetValue(WaitTimeout));
        UNIT_ASSERT_VALUES_EQUAL("1", getAcl());

        setAttr = std::make_shared<TSetAttrRequest>(FileNodeId, 0 /* fh */);
        setAttr->In->Body.valid = FUSE_SET_ATTR_MODE;
        setAttr->In->Body.mode = S_IFREG | 0611;
        UNIT_ASSERT_NO_EXCEPTION(
            env.Bootstrap.Fuse->SendRequest(setAttr).GetValue(WaitTimeout));

        UNIT_ASSERT_VALUES_EQUAL("2", getAcl());
        UNIT_ASSERT_VALUES_EQUAL("2", getAcl());
        UNIT_ASSERT_VALUES_EQUAL("unrelated", env.GetXAttr());
    }

    Y_UNIT_TEST(ShouldInvalidateNodeAttrsUponSetPosixAcl)
    {
        // Changing either ACL can update ctime. Advance the mock ctime to
        // tell when GetAttr refreshes the cached node attributes.
        for (const bool guestPosixAclEnabled: {false, true}) {
            std::atomic<ui64> ctime = 1;
            NProto::TFileStoreFeatures features;
            features.SetGuestPosixAclEnabled(guestPosixAclEnabled);
            TMetadataCachingEnv env(features);
            const auto getCTime = [&] {
                auto request =
                    std::make_shared<TGetAttrRequest>(RootNodeId);
                env.Bootstrap.Fuse->SendRequest(request).GetValue(WaitTimeout);
                return request->Out->Body.attr.ctime;
            };
            const auto setXAttr = [&](const TString& name) {
                UNIT_ASSERT_VALUES_EQUAL(
                    0,
                    env.Bootstrap.Fuse
                        ->SendRequest<TSetXAttrValueRequest>(
                            name,
                            "acl",
                            RootNodeId)
                        .GetValue(WaitTimeout));
            };

            env.Bootstrap.Service->SetHandlerGetNodeAttr(
                [&] (auto, auto request)
                {
                    auto response = env.HandleGetNodeAttr(*request);
                    response.MutableNode()->SetCTime(
                        TDuration::Seconds(ctime.load()).MicroSeconds());
                    return MakeFuture(response);
                });

            UNIT_ASSERT_VALUES_EQUAL(1, getCTime());
            ++ctime;
            setXAttr("user.a");
            UNIT_ASSERT_VALUES_EQUAL(1, getCTime());

            for (const TString name:
                 {"system.posix_acl_access", "system.posix_acl_default"})
            {
                ++ctime;
                setXAttr(name);
                UNIT_ASSERT_VALUES_EQUAL(ctime.load(), getCTime());
            }
            UNIT_ASSERT_VALUES_EQUAL(3, env.GetCounter("GetAttrCacheMissCount"));
        }
    }

    Y_UNIT_TEST(ShouldInvalidateCachesUponLocalChanges)
    {
        TMetadataCachingEnv env;

        env.Bootstrap.Service->SetHandlerSetNodeAttr(
            [] (auto callContext, auto request)
            {
                Y_UNUSED(callContext);
                NProto::TSetNodeAttrResponse response;
                *response.MutableNode() = MakeFileAttr(request->GetNodeId());
                return MakeFuture(response);
            });
        env.Bootstrap.Service->SetHandlerUnlinkNode(
            [] (auto callContext, auto request)
            {
                Y_UNUSED(callContext);
                Y_UNUSED(request);
                return MakeFuture(NProto::TUnlinkNodeResponse());
            });
        env.Bootstrap.Service->SetHandlerCreateNode(
            [] (auto callContext, auto request)
            {
                Y_UNUSED(callContext);
                Y_UNUSED(request);
                NProto::TCreateNodeResponse response;
                auto* node = response.MutableNode();
                node->SetId(FileNodeId + 1);
                node->SetType(NProto::E_DIRECTORY_NODE);
                return MakeFuture(response);
            });

        //
        // SetAttr invalidates the node.
        //

        env.Lookup("f");
        auto setAttr = env.Bootstrap.Fuse->SendRequest<TSetAttrRequest>(
            FileNodeId,
            0 /* fh */);
        UNIT_ASSERT_NO_EXCEPTION(setAttr.GetValue(WaitTimeout));
        env.GetAttr(FileNodeId);
        env.GetAttr(FileNodeId);
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("GetAttrCacheMissCount"));

        //
        // MkDir invalidates the parent (MTime/CTime/Links change).
        //

        auto mkDir =
            env.Bootstrap.Fuse->SendRequest<TMkDirRequest>("d", FileNodeId);
        UNIT_ASSERT_NO_EXCEPTION(mkDir.GetValue(WaitTimeout));
        env.GetAttr(FileNodeId);
        UNIT_ASSERT_VALUES_EQUAL(2, env.GetCounter("GetAttrCacheMissCount"));

        //
        // Unlink invalidates the NodeRef and the target node (Links change).
        //

        env.Lookup("f");
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("LookupCacheMissCount"));

        auto unlink =
            env.Bootstrap.Fuse->SendRequest<TUnlinkRequest>("f", RootNodeId);
        UNIT_ASSERT_NO_EXCEPTION(unlink.GetValue(WaitTimeout));

        env.GetAttr(FileNodeId);
        UNIT_ASSERT_VALUES_EQUAL(3, env.GetCounter("GetAttrCacheMissCount"));
        env.Lookup("f");
        UNIT_ASSERT_VALUES_EQUAL(2, env.GetCounter("LookupCacheMissCount"));

        //
        // Local invalidations are not counted as events.
        //

        UNIT_ASSERT_VALUES_EQUAL(0, env.GetCounter("InvalidateNodeEventCount"));
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            env.GetCounter("InvalidateNodeRefEventCount"));
    }

    Y_UNIT_TEST(ShouldReportCacheSizes)
    {
        TMetadataCachingEnv env;

        UNIT_ASSERT_VALUES_EQUAL(0, env.GetCounter("NodeAttrsCacheSize"));
        UNIT_ASSERT_VALUES_EQUAL(0, env.GetCounter("NodeRefCacheSize"));
        UNIT_ASSERT_VALUES_EQUAL(0, env.GetCounter("XAttrCacheSize"));

        env.Lookup("f");
        env.GetAttr(RootNodeId);
        UNIT_ASSERT_VALUES_EQUAL("1", env.GetXAttr());
        UNIT_ASSERT_VALUES_EQUAL(2, env.GetCounter("NodeAttrsCacheSize"));
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("NodeRefCacheSize"));
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("XAttrCacheSize"));

        //
        // The disconnect invalidates the entries lazily - they are dropped
        // upon access or eviction.
        //

        env.EventHandler->OnDisconnect(1 /* sourceId */);
        UNIT_ASSERT_VALUES_EQUAL(2, env.GetCounter("NodeAttrsCacheSize"));
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("NodeRefCacheSize"));
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("XAttrCacheSize"));

        env.Lookup("f");
        UNIT_ASSERT_VALUES_EQUAL(2, env.GetCounter("LookupCacheMissCount"));
    }
}

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TInvalidationsTest)
{
    Y_UNIT_TEST(ShouldKeepOneTombstonePerKey)
    {
        TInvalidations<ui64> invalidations(2 /* maxTombstoneCount */);

        invalidations.Invalidate(1, 5 /* version */);
        invalidations.Invalidate(2, 6 /* version */);
        for (ui64 version = 7; version < 100; ++version) {
            invalidations.Invalidate(1, version);
        }

        //
        // The repeated invalidations of key 1 don't evict anything - the
        // watermark is not raised.
        //

        UNIT_ASSERT(!invalidations.IsCacheable(1, 98 /* version */));
        UNIT_ASSERT(invalidations.IsCacheable(1, 99 /* version */));
        UNIT_ASSERT(!invalidations.IsCacheable(2, 5 /* version */));
        UNIT_ASSERT(invalidations.IsCacheable(2, 6 /* version */));
        UNIT_ASSERT(invalidations.IsCacheable(3, 0 /* version */));
    }

    Y_UNIT_TEST(ShouldEvictLeastRecentlyInvalidatedKey)
    {
        TInvalidations<ui64> invalidations(2 /* maxTombstoneCount */);

        invalidations.Invalidate(1, 5 /* version */);
        invalidations.Invalidate(2, 6 /* version */);
        invalidations.Invalidate(1, 7 /* version */);
        UNIT_ASSERT(invalidations.IsCacheable(4, 0 /* version */));

        //
        // Key 2 is the least recently invalidated one - its version becomes
        // the watermark.
        //

        invalidations.Invalidate(3, 8 /* version */);
        UNIT_ASSERT(!invalidations.IsCacheable(4, 5 /* version */));
        UNIT_ASSERT(invalidations.IsCacheable(4, 6 /* version */));
        UNIT_ASSERT(invalidations.IsCacheable(2, 6 /* version */));
        UNIT_ASSERT(!invalidations.IsCacheable(1, 6 /* version */));
        UNIT_ASSERT(invalidations.IsCacheable(1, 7 /* version */));
        UNIT_ASSERT(!invalidations.IsCacheable(3, 7 /* version */));
    }

    Y_UNIT_TEST(ShouldKeepMaxVersionOfKey)
    {
        TInvalidations<ui64> invalidations(2 /* maxTombstoneCount */);

        invalidations.Invalidate(1, 7 /* version */);
        invalidations.Invalidate(1, 5 /* version */);
        UNIT_ASSERT(!invalidations.IsCacheable(1, 6 /* version */));
        UNIT_ASSERT(invalidations.IsCacheable(1, 7 /* version */));
    }

    Y_UNIT_TEST(ShouldRaiseWatermarkWithoutTombstones)
    {
        TInvalidations<ui64> invalidations(0 /* maxTombstoneCount */);

        invalidations.Invalidate(1, 5 /* version */);
        UNIT_ASSERT(!invalidations.IsCacheable(1, 4 /* version */));
        UNIT_ASSERT(!invalidations.IsCacheable(2, 4 /* version */));
        UNIT_ASSERT(invalidations.IsCacheable(2, 5 /* version */));
    }

    Y_UNIT_TEST(ShouldInvalidateSources)
    {
        TInvalidations<ui64> invalidations(2 /* maxTombstoneCount */);

        invalidations.InvalidateSource(1 /* sourceId */, 5 /* version */);
        UNIT_ASSERT(!invalidations.IsSourceValid(1, 4 /* version */));
        UNIT_ASSERT(invalidations.IsSourceValid(1, 5 /* version */));
        UNIT_ASSERT(invalidations.IsSourceValid(2, 4 /* version */));

        //
        // The unknown source is invalidated along with any source.
        //

        UNIT_ASSERT(!invalidations.IsSourceValid(UnknownSourceId, 4));
        UNIT_ASSERT(invalidations.IsSourceValid(UnknownSourceId, 5));

        //
        // The source invalidations don't affect the keys.
        //

        UNIT_ASSERT(invalidations.IsCacheable(1, 0 /* version */));
    }

    Y_UNIT_TEST(ShouldNotOverflowCapacity)
    {
        TInvalidations<ui64> invalidations(Max<ui32>() /* maxTombstoneCount */);

        invalidations.Invalidate(1, 5 /* version */);
        invalidations.Invalidate(2, 6 /* version */);
        UNIT_ASSERT(!invalidations.IsCacheable(1, 4 /* version */));
        UNIT_ASSERT(invalidations.IsCacheable(3, 0 /* version */));
    }
}

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TNodeAttrsCacheTest)
{
    Y_UNIT_TEST(ShouldInvalidateNodeAttrsOfSource)
    {
        TNodeAttrsCache cache(10 /* maxEntryCount */, 1 /* shardCount */);
        const auto t0 = TInstant::Seconds(100);

        cache.Add(MakeFileAttr(1), 1 /* version */, 1 /* sourceId */, t0);
        cache.Add(MakeFileAttr(2), 1 /* version */, 2 /* sourceId */, t0);

        //
        // The attrs received from the source are dropped, the attrs fetched
        // from it by the requests started before the invalidation are not
        // cached.
        //

        cache.InvalidateSource(1 /* sourceId */, 5 /* version */);
        UNIT_ASSERT(!cache.Get(1, t0 - CacheTTL));
        UNIT_ASSERT(cache.Get(2, t0 - CacheTTL));
        UNIT_ASSERT_VALUES_EQUAL(1, cache.GetEntryCount());

        cache.Add(MakeFileAttr(1), 4 /* version */, 1 /* sourceId */, t0);
        UNIT_ASSERT(!cache.Get(1, t0 - CacheTTL));
        cache.Add(MakeFileAttr(1), 5 /* version */, 1 /* sourceId */, t0);
        UNIT_ASSERT(cache.Get(1, t0 - CacheTTL));
    }

    Y_UNIT_TEST(ShouldCacheNodeAttrsUntilDeadline)
    {
        TNodeAttrsCache cache(10 /* maxEntryCount */, 1 /* shardCount */);
        const auto t0 = TInstant::Seconds(100);

        cache.Add(MakeFileAttr(1), 1 /* version */, SourceId, t0 + CacheTTL);
        UNIT_ASSERT_VALUES_EQUAL(1, cache.Get(1, t0)->GetId());
        UNIT_ASSERT(!cache.Get(2, t0));

        UNIT_ASSERT(!cache.Get(1, t0 + CacheTTL));
        UNIT_ASSERT_VALUES_EQUAL(0, cache.GetEntryCount());
    }

    Y_UNIT_TEST(ShouldNotCacheNodeAttrsFetchedBeforeInvalidation)
    {
        TNodeAttrsCache cache(10 /* maxEntryCount */, 1 /* shardCount */);
        const auto t0 = TInstant::Seconds(100);

        //
        // The node is not cached upon invalidation.
        //

        cache.Invalidate(1, 5 /* version */);
        cache.Add(MakeFileAttr(1), 4 /* version */, SourceId, t0 + CacheTTL);
        UNIT_ASSERT(!cache.Get(1, t0));

        cache.Add(MakeFileAttr(1), 6 /* version */, SourceId, t0 + CacheTTL);
        UNIT_ASSERT(cache.Get(1, t0));

        //
        // The node is cached upon invalidation.
        //

        cache.Invalidate(1, 8 /* version */);
        UNIT_ASSERT(!cache.Get(1, t0));
        cache.Add(MakeFileAttr(1), 7 /* version */, SourceId, t0 + CacheTTL);
        UNIT_ASSERT(!cache.Get(1, t0));

        //
        // All the nodes of the source are invalidated.
        //

        cache.Add(MakeFileAttr(1), 9 /* version */, SourceId, t0 + CacheTTL);
        UNIT_ASSERT(cache.Get(1, t0));
        cache.InvalidateSource(SourceId, 10 /* version */);
        UNIT_ASSERT(!cache.Get(1, t0));
        cache.Add(MakeFileAttr(2), 9 /* version */, SourceId, t0 + CacheTTL);
        UNIT_ASSERT(!cache.Get(2, t0));
    }

    Y_UNIT_TEST(ShouldRaiseWatermarkUponTombstoneEviction)
    {
        TNodeAttrsCache cache(2 /* maxEntryCount */, 1 /* shardCount */);
        const auto t0 = TInstant::Seconds(100);

        cache.Invalidate(1, 5 /* version */);
        cache.Invalidate(2, 6 /* version */);
        cache.Invalidate(3, 7 /* version */);

        cache.Add(MakeFileAttr(1), 4 /* version */, SourceId, t0 + CacheTTL);
        UNIT_ASSERT(!cache.Get(1, t0));
        cache.Add(MakeFileAttr(4), 4 /* version */, SourceId, t0 + CacheTTL);
        UNIT_ASSERT(!cache.Get(4, t0));

        cache.Add(MakeFileAttr(4), 5 /* version */, SourceId, t0 + CacheTTL);
        UNIT_ASSERT(cache.Get(4, t0));
        cache.Add(MakeFileAttr(2), 5 /* version */, SourceId, t0 + CacheTTL);
        UNIT_ASSERT(!cache.Get(2, t0));
    }
}

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TXAttrCacheInvalidationTest)
{
    Y_UNIT_TEST(ShouldInvalidateXAttrsOfSource)
    {
        TXAttrCache cache(
            std::make_shared<TTestTimer>(),
            10 /* maxEntryCount */,
            1 /* shardCount */,
            TDuration::Seconds(15));

        cache.Add(
            1,
            "a",
            "v1",
            1 /* version */,
            1 /* cacheVersion */,
            1 /* sourceId */,
            {} /* cacheTTL */);
        cache.AddAbsent(
            1,
            "b",
            1 /* cacheVersion */,
            2 /* sourceId */,
            {} /* cacheTTL */);

        cache.InvalidateSource(1 /* sourceId */, 5 /* version */);
        UNIT_ASSERT(!cache.Get(1, "a"));
        UNIT_ASSERT(cache.Get(1, "b"));

        cache.Add(
            1,
            "a",
            "v2",
            2 /* version */,
            4 /* cacheVersion */,
            1 /* sourceId */,
            {} /* cacheTTL */);
        UNIT_ASSERT(!cache.Get(1, "a"));
    }

    Y_UNIT_TEST(ShouldExpireXAttrsUponCacheTTLOrTimeout)
    {
        auto timer = std::make_shared<TTestTimer>();
        TXAttrCache cache(
            timer,
            10 /* maxEntryCount */,
            1 /* shardCount */,
            TDuration::Seconds(15));

        cache.Add(
            1,
            "a",
            "v1",
            1 /* version */,
            1 /* cacheVersion */,
            SourceId,
            TDuration::Minutes(1) /* cacheTTL */);
        cache.Add(
            1,
            "b",
            "v2",
            1 /* version */,
            1 /* cacheVersion */,
            SourceId,
            {} /* cacheTTL */);

        timer->AdvanceTime(TDuration::Seconds(15));
        UNIT_ASSERT(cache.Get(1, "a"));
        UNIT_ASSERT(!cache.Get(1, "b"));

        timer->AdvanceTime(TDuration::Seconds(45));
        UNIT_ASSERT(!cache.Get(1, "a"));
    }

    Y_UNIT_TEST(ShouldNotCacheResponsesStartedBeforeOwnValue)
    {
        TXAttrCache cache(
            std::make_shared<TTestTimer>(),
            10 /* maxEntryCount */,
            1 /* shardCount */,
            TDuration::Seconds(15));

        cache.AddOwn(
            1,
            "a",
            TString("v2"),
            2 /* version */,
            1 /* cacheVersion */,
            5 /* invalidationVersion */,
            SourceId,
            {} /* cacheTTL */);
        UNIT_ASSERT_VALUES_EQUAL("v2", *cache.Get(1, "a")->Value);

        //
        // The responses to the requests started before the own value has
        // been cached are not cached, the own value is kept.
        //

        cache.AddAbsent(
            1,
            "a",
            4 /* cacheVersion */,
            SourceId,
            {} /* cacheTTL */);
        cache.Add(
            1,
            "a",
            "v3",
            3 /* version */,
            4 /* cacheVersion */,
            SourceId,
            {} /* cacheTTL */);
        UNIT_ASSERT_VALUES_EQUAL("v2", *cache.Get(1, "a")->Value);

        cache.AddAbsent(
            1,
            "a",
            5 /* cacheVersion */,
            SourceId,
            {} /* cacheTTL */);
        auto xattr = cache.Get(1, "a");
        UNIT_ASSERT(xattr && !xattr->Value);

        //
        // An own value which may not be cached erases the cached entry.
        //

        cache.InvalidateSource(SourceId, 10 /* version */);
        cache.AddAbsent(
            1,
            "a",
            10 /* cacheVersion */,
            SourceId,
            {} /* cacheTTL */);
        UNIT_ASSERT(cache.Get(1, "a"));
        cache.AddOwn(
            1,
            "a",
            TString("v4"),
            4 /* version */,
            9 /* cacheVersion */,
            11 /* invalidationVersion */,
            SourceId,
            {} /* cacheTTL */);
        UNIT_ASSERT(!cache.Get(1, "a"));
        cache.AddAbsent(
            1,
            "a",
            10 /* cacheVersion */,
            SourceId,
            {} /* cacheTTL */);
        UNIT_ASSERT(!cache.Get(1, "a"));

        //
        // The own absence (F_REPLACE) is handled the same way.
        //

        cache.AddOwn(
            1,
            "b",
            Nothing(),
            0 /* version */,
            11 /* cacheVersion */,
            12 /* invalidationVersion */,
            SourceId,
            {} /* cacheTTL */);
        cache.Add(
            1,
            "b",
            "v5",
            5 /* version */,
            11 /* cacheVersion */,
            SourceId,
            {} /* cacheTTL */);
        xattr = cache.Get(1, "b");
        UNIT_ASSERT(xattr && !xattr->Value);
    }

    Y_UNIT_TEST(ShouldInvalidateAllXAttrsOfNode)
    {
        TXAttrCache cache(
            std::make_shared<TTestTimer>(),
            10 /* maxEntryCount */,
            1 /* shardCount */,
            TDuration::Seconds(15));

        cache.Add(
            1,
            "a",
            "v1",
            1 /* version */,
            1 /* cacheVersion */,
            SourceId,
            {} /* cacheTTL */);
        cache.AddAbsent(
            1,
            "b",
            1 /* cacheVersion */,
            SourceId,
            {} /* cacheTTL */);
        cache.Add(
            2,
            "a",
            "v2",
            1 /* version */,
            1 /* cacheVersion */,
            SourceId,
            {} /* cacheTTL */);

        //
        // All the xattrs of the node are dropped, the other nodes are not
        // affected.
        //

        cache.Invalidate(1 /* ino */, 5 /* version */);
        UNIT_ASSERT(!cache.Get(1, "a"));
        UNIT_ASSERT(!cache.Get(1, "b"));
        UNIT_ASSERT(cache.Get(2, "a"));

        //
        // The values fetched by the requests started before the invalidation
        // are not cached.
        //

        cache.Add(
            1,
            "a",
            "v3",
            2 /* version */,
            4 /* cacheVersion */,
            SourceId,
            {} /* cacheTTL */);
        UNIT_ASSERT(!cache.Get(1, "a"));
        cache.AddAbsent(
            1,
            "b",
            4 /* cacheVersion */,
            SourceId,
            {} /* cacheTTL */);
        UNIT_ASSERT(!cache.Get(1, "b"));

        cache.Add(
            1,
            "a",
            "v4",
            3 /* version */,
            5 /* cacheVersion */,
            SourceId,
            {} /* cacheTTL */);
        UNIT_ASSERT_VALUES_EQUAL("v4", *cache.Get(1, "a")->Value);
    }

    Y_UNIT_TEST(ShouldNotCacheXAttrsFetchedBeforeInvalidation)
    {
        TXAttrCache cache(
            std::make_shared<TTestTimer>(),
            10 /* maxEntryCount */,
            1 /* shardCount */,
            TDuration::Seconds(15));

        cache.Add(
            1,
            "a",
            "v1",
            1 /* version */,
            1 /* cacheVersion */,
            SourceId,
            {} /* cacheTTL */);
        UNIT_ASSERT(cache.Get(1, "a"));

        //
        // The cached value is erased, the values fetched by the requests
        // started before the invalidation are not cached.
        //

        cache.Invalidate(1, "a", 5 /* version */);
        UNIT_ASSERT(!cache.Get(1, "a"));
        cache.Add(
            1,
            "a",
            "v2",
            2 /* version */,
            4 /* cacheVersion */,
            SourceId,
            {} /* cacheTTL */);
        UNIT_ASSERT(!cache.Get(1, "a"));
        cache.AddAbsent(
            1,
            "a",
            4 /* cacheVersion */,
            SourceId,
            {} /* cacheTTL */);
        UNIT_ASSERT(!cache.Get(1, "a"));

        cache.AddAbsent(
            1,
            "a",
            6 /* cacheVersion */,
            SourceId,
            {} /* cacheTTL */);
        auto xattr = cache.Get(1, "a");
        UNIT_ASSERT(xattr && !xattr->Value);

        //
        // Other xattrs are not affected.
        //

        cache.Add(
            1,
            "b",
            "v3",
            3 /* version */,
            4 /* cacheVersion */,
            SourceId,
            {} /* cacheTTL */);
        UNIT_ASSERT(cache.Get(1, "b"));

        cache.InvalidateSource(SourceId, 10 /* version */);
        UNIT_ASSERT(!cache.Get(1, "a"));
        UNIT_ASSERT(!cache.Get(1, "b"));
        cache.Add(
            1,
            "b",
            "v4",
            4 /* version */,
            9 /* cacheVersion */,
            SourceId,
            {} /* cacheTTL */);
        UNIT_ASSERT(!cache.Get(1, "b"));
        cache.Add(
            1,
            "b",
            "v5",
            5 /* version */,
            10 /* cacheVersion */,
            SourceId,
            {} /* cacheTTL */);
        UNIT_ASSERT_VALUES_EQUAL("v5", *cache.Get(1, "b")->Value);
    }
}

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TNodeRefCacheTest)
{
    Y_UNIT_TEST(ShouldCacheNodeRefsUntilDeadline)
    {
        TNodeRefCache cache(10 /* maxEntryCount */, 1 /* shardCount */);
        const auto t0 = TInstant::Seconds(100);

        cache.Add(1, "a", 10, 1 /* version */, SourceId, t0 + CacheTTL);
        UNIT_ASSERT_VALUES_EQUAL(10, cache.Get(1, "a", t0));
        UNIT_ASSERT_VALUES_EQUAL(InvalidNodeId, cache.Get(1, "b", t0));
        UNIT_ASSERT_VALUES_EQUAL(InvalidNodeId, cache.Get(2, "a", t0));

        UNIT_ASSERT_VALUES_EQUAL(
            InvalidNodeId,
            cache.Get(1, "a", t0 + CacheTTL));
        UNIT_ASSERT_VALUES_EQUAL(0, cache.GetEntryCount());
    }

    Y_UNIT_TEST(ShouldNotCacheNodeRefsFetchedBeforeInvalidation)
    {
        TNodeRefCache cache(10 /* maxEntryCount */, 1 /* shardCount */);
        const auto t0 = TInstant::Seconds(100);

        cache.Add(1, "a", 10, 1 /* version */, SourceId, t0 + CacheTTL);
        UNIT_ASSERT_VALUES_EQUAL(10, cache.Invalidate(1, "a", 5 /* version */));
        UNIT_ASSERT_VALUES_EQUAL(InvalidNodeId, cache.Get(1, "a", t0));

        cache.Add(1, "a", 10, 4 /* version */, SourceId, t0 + CacheTTL);
        UNIT_ASSERT_VALUES_EQUAL(InvalidNodeId, cache.Get(1, "a", t0));

        cache.Add(1, "a", 11, 6 /* version */, SourceId, t0 + CacheTTL);
        UNIT_ASSERT_VALUES_EQUAL(11, cache.Get(1, "a", t0));

        cache.InvalidateSource(SourceId, 7 /* version */);
        UNIT_ASSERT_VALUES_EQUAL(InvalidNodeId, cache.Get(1, "a", t0));
        cache.Add(1, "b", 12, 6 /* version */, SourceId, t0 + CacheTTL);
        UNIT_ASSERT_VALUES_EQUAL(InvalidNodeId, cache.Get(1, "b", t0));
    }

    Y_UNIT_TEST(ShouldRaiseWatermarkUponTombstoneEviction)
    {
        TNodeRefCache cache(2 /* maxEntryCount */, 1 /* shardCount */);
        const auto t0 = TInstant::Seconds(100);

        //
        // The tombstone of "a" is evicted - all the requests started before
        // its invalidation are not cached anymore.
        //

        UNIT_ASSERT_VALUES_EQUAL(
            InvalidNodeId,
            cache.Invalidate(1, "a", 5 /* version */));
        UNIT_ASSERT_VALUES_EQUAL(
            InvalidNodeId,
            cache.Invalidate(1, "b", 6 /* version */));
        UNIT_ASSERT_VALUES_EQUAL(
            InvalidNodeId,
            cache.Invalidate(1, "c", 7 /* version */));

        cache.Add(1, "a", 10, 4 /* version */, SourceId, t0 + CacheTTL);
        UNIT_ASSERT_VALUES_EQUAL(InvalidNodeId, cache.Get(1, "a", t0));
        cache.Add(1, "d", 11, 4 /* version */, SourceId, t0 + CacheTTL);
        UNIT_ASSERT_VALUES_EQUAL(InvalidNodeId, cache.Get(1, "d", t0));

        cache.Add(1, "d", 11, 5 /* version */, SourceId, t0 + CacheTTL);
        UNIT_ASSERT_VALUES_EQUAL(11, cache.Get(1, "d", t0));
        cache.Add(1, "b", 12, 5 /* version */, SourceId, t0 + CacheTTL);
        UNIT_ASSERT_VALUES_EQUAL(InvalidNodeId, cache.Get(1, "b", t0));
    }

    Y_UNIT_TEST(ShouldEvictLeastRecentlyUsedNodeRefs)
    {
        TNodeRefCache cache(2 /* maxEntryCount */, 1 /* shardCount */);
        const auto t0 = TInstant::Seconds(100);

        cache.Add(1, "a", 10, 1 /* version */, SourceId, t0 + CacheTTL);
        cache.Add(1, "b", 11, 1 /* version */, SourceId, t0 + CacheTTL);
        UNIT_ASSERT_VALUES_UNEQUAL(InvalidNodeId, cache.Get(1, "a", t0));
        cache.Add(1, "c", 12, 1 /* version */, SourceId, t0 + CacheTTL);

        UNIT_ASSERT_VALUES_EQUAL(2, cache.GetEntryCount());
        UNIT_ASSERT_VALUES_UNEQUAL(InvalidNodeId, cache.Get(1, "a", t0));
        UNIT_ASSERT_VALUES_EQUAL(InvalidNodeId, cache.Get(1, "b", t0));
        UNIT_ASSERT_VALUES_UNEQUAL(InvalidNodeId, cache.Get(1, "c", t0));
    }
}

}   // namespace NCloud::NFileStore::NFuse
