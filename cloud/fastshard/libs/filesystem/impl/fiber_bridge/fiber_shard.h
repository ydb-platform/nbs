#pragma once

#include <cloud/fastshard/libs/common/error.h>
#include <cloud/fastshard/libs/filesystem/iface/fs.h>
#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/storage/core/libs/common/error.h>

#include <silk/fibers/fiber.h>
#include <silk/fibers/future.h>
#include <silk/util/logger.h>

#include <library/cpp/threading/future/future.h>

#include <util/generic/deque.h>
#include <util/string/builder.h>
#include <util/system/spinlock.h>

#include <memory>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

/**
 * Tracks the termination futures of the fibers spawned by TFiberShard so
 * that no spawned fiber can outlive the shard object. The caller-visible
 * promise of each call is fulfilled from inside the still-running fiber
 * (before the thread-mode exit hop), so it cannot serve as a join point -
 * only the termination future, which the fiber runtime sets after the
 * fiber has left every scheduler structure, can.
 */
class TInflightFiberRegistry
{
private:
    TAdaptiveLock Lock;
    bool Draining = false;
    TDeque<std::unique_ptr<silk::FiberFuture>> Futures;

public:
    /**
     * Marks the registry as being drained.
     *
     * @return - true if the registry wasn't marked as draining, false
     *  otherwise.
     */
    bool StartDraining()
    {
        with_lock (Lock) {
            if (Draining) {
                return false;
            }

            Draining = true;
            return true;
        }
    }

    /**
     * Returns a fresh termination future to pass to FiberScheduler::run.
     * Prunes the futures of already-finished fibers, so the deque stays
     * bounded by the number of concurrently running fibers.
     *
     * If registry is being drained, returns nullptr instead.
     *
     * @return - Pointer owned by the registry, stable until WaitAll.
     */
    silk::FiberFuture* Acquire()
    {
        with_lock (Lock) {
            if (Draining) {
                return nullptr;
            }

            for (auto it = Futures.begin(); it != Futures.end();) {
                int fiberResult = 0;
                if ((*it)->isSet(&fiberResult)) {
                    it = Futures.erase(it);
                } else {
                    ++it;
                }
            }

            Futures.push_back(std::make_unique<silk::FiberFuture>());
            return Futures.back().get();
        }
    }

    /**
     * Removes a future whose fiber failed to spawn - the runtime will
     * never set it, so WaitAll must not wait for it.
     *
     * @param future - Pointer previously returned by Acquire.
     */
    void Remove(silk::FiberFuture* future)
    {
        with_lock (Lock) {
            for (auto it = Futures.begin(); it != Futures.end(); ++it) {
                if (it->get() == future) {
                    Futures.erase(it);
                    return;
                }
            }
        }
    }

    /**
     * Waits until every tracked fiber has terminated. Once this returns,
     * no tracked fiber can touch the shard, the scheduler lists or its
     * own parameters anymore.
     */
    void WaitAll()
    {
        TDeque<std::unique_ptr<silk::FiberFuture>> local;
        with_lock (Lock) {
            std::swap(local, Futures);
        }

        for (const auto& future: local) {
            const int fiberResult = future->wait();
            if (fiberResult) {
                SILK_WARN(
                    "shard fiber exited with error: %s",
                    NCloud::NFastShard::SystemErrorText(fiberResult).c_str());
            }
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

template <typename TFiberShardImpl>
class TFiberShard: public IFileSystemShard
{
private:
    std::shared_ptr<TFiberShardImpl> Impl;

    //
    // Mutable because the const CollectStats also spawns a fiber.
    //

    mutable TInflightFiberRegistry InflightFibers;

    struct TTearDownState: silk::FiberFuture
    {
        NThreading::TPromise<NProto::TError> Promise =
            NThreading::NewPromise<NProto::TError>();

    };
    std::shared_ptr<TTearDownState> TearDownState =
        std::make_shared<TTearDownState>();

public:
    explicit TFiberShard(std::shared_ptr<TFiberShardImpl> impl)
        : Impl(std::move(impl))
    {}

    ~TFiberShard() override
    {
        Y_ABORT_UNLESS(TearDownState->Promise.HasValue());
    }

private:
#define FAST_SHARD_FB_DEFINE_METHOD(name, ns, ...)                             \
    struct TFiberShard##name##Params                                           \
    {                                                                          \
        std::shared_ptr<TFiberShardImpl> Impl;                                 \
        std::shared_ptr<ns::T##name##Request> Request;                         \
        NThreading::TPromise<ns::T##name##Response> Promise;                   \
    };                                                                         \
                                                                               \
    static int name##FiberMain(TFiberShard##name##Params* params) noexcept     \
    {                                                                          \
        auto response = params->Impl->name(std::move(*params->Request));       \
                                                                               \
        /*                                                                     \
         * SetValue synchronously runs the subscribed callbacks. Thread mode   \
         * moves this fiber to the worker pool for the duration of the call,   \
         * so a slow or blocking callback cannot stall the fibers homed on     \
         * this scheduler thread. The callbacks still run on the fiber's       \
         * 64KiB stack.                                                        \
         */                                                                    \
                                                                               \
        silk::FiberScheduler::ThreadModeScope threadModeScope;                 \
        params->Promise.SetValue(std::move(response));                         \
        return 0;                                                              \
    }                                                                          \
    // FAST_SHARD_FB_DEFINE_METHOD

    FAST_SHARD_PUBLIC_METHODS(FAST_SHARD_FB_DEFINE_METHOD, NFileStore::NProto)

#undef FAST_SHARD_FB_DEFINE_METHOD

    struct TFiberShardCollectStatsParams
    {
        std::shared_ptr<TFiberShardImpl> Impl;
        TFileSystemShardStats* Stats = nullptr;
        NThreading::TPromise<NProto::TError> Promise;
        // CollectBasicStats instead of CollectStats.
        bool Basic = false;
    };

    static int CollectStatsFiberMain(
        TFiberShardCollectStatsParams* params) noexcept
    {
        auto e = params->Basic
            ? params->Impl->CollectBasicStats(params->Stats)
            : params->Impl->CollectStats(params->Stats);

        //
        // See the comment about SetValue in the request method fiber main.
        //

        silk::FiberScheduler::ThreadModeScope threadModeScope;
        params->Promise.SetValue(std::move(e));
        return 0;
    }

    NThreading::TFuture<NProto::TError> RunCollectStats(
        TFileSystemShardStats* stats,
        bool basic) const
    {
        auto* fiberFuture = InflightFibers.Acquire();
        if (!fiberFuture) {
            return NThreading::MakeFuture(
                MakeError(E_REJECTED, "shutting down"));
        }

        auto promise = NThreading::NewPromise<NProto::TError>();
        auto future = promise.GetFuture();

        int r = silk::FiberScheduler::run(
            CollectStatsFiberMain,
            TFiberShardCollectStatsParams{
                .Impl = Impl,
                .Stats = stats,
                .Promise = promise,
                .Basic = basic,
            },
            fiberFuture);
        if (r) {
            InflightFibers.Remove(fiberFuture);
            promise.SetValue(MakeError(
                E_FAIL,
                TStringBuilder() << "failed to spawn fiber: "
                                 << NCloud::NFastShard::SystemErrorText(r)));
        }

        return future;
    }

    struct TFiberShardInitParams
    {
        std::shared_ptr<TFiberShardImpl> Impl;
        NThreading::TPromise<NProto::TError> Promise;
    };

    static int InitFiberMain(TFiberShardInitParams* params) noexcept
    {
        auto e = params->Impl->Init();

        //
        // See the comment about SetValue in the request method fiber main.
        //

        silk::FiberScheduler::ThreadModeScope threadModeScope;
        params->Promise.SetValue(std::move(e));
        return 0;
    }

    struct TFiberShardFormatParams
    {
        std::shared_ptr<TFiberShardImpl> Impl;
        NThreading::TPromise<NProto::TError> Promise;
    };

    static int FormatFiberMain(TFiberShardFormatParams* params) noexcept
    {
        auto e = params->Impl->Format();

        //
        // See the comment about SetValue in the request method fiber main.
        //

        silk::FiberScheduler::ThreadModeScope threadModeScope;
        params->Promise.SetValue(e);
        return 0;
    }

    static void DoTearDown(
        TFiberShardImpl& impl,
        TInflightFiberRegistry& inflight) noexcept
    {
        impl.TearDown();
        inflight.WaitAll();
    }

    struct TFiberShardTearDownParams
    {
        std::shared_ptr<TFiberShardImpl> Impl;
        TInflightFiberRegistry* InflightFibers = nullptr;

        // holding this to make sure that tear-down state lives at least as long
        // as the on-completion callback
        std::shared_ptr<TTearDownState> TearDownState;
    };

    static int TearDownFiberMain(TFiberShardTearDownParams* params) noexcept
    {
        DoTearDown(*params->Impl, *params->InflightFibers);
        return 0;
    }

    static void OnTearDownFiberCompletion(silk::FiberFuture* f) noexcept
    {
        auto* state = static_cast<TTearDownState*>(f);
        const int r = state->wait(); // already set

        //
        // Unfortunately, ThreadModeScope doesn't work in this context.
        //

        state->Promise.SetValue(
            r ? MakeError(MAKE_SYSTEM_ERROR(r), "unexpected tear-down error")
            : MakeError(S_OK));
    }

    struct TFiberShardCleanupParams
    {
        std::shared_ptr<TFiberShardImpl> Impl;
    };

    static int CleanupFiberMain(TFiberShardCleanupParams* params) noexcept
    {
        params->Impl->RunCleanup();
        return 0;
    }

public:
    [[nodiscard]] NThreading::TFuture<NProto::TError> Init() override
    {
        auto promise = NThreading::NewPromise<NProto::TError>();
        auto future = promise.GetFuture();

        auto* initFiberFuture = InflightFibers.Acquire();
        if (!initFiberFuture) {
            return NThreading::MakeFuture(
                MakeError(E_REJECTED, "shutting down"));
        }
        const int ir = silk::FiberScheduler::run(
            InitFiberMain,
            TFiberShardInitParams{
                .Impl = Impl,
                .Promise = promise,
            },
            initFiberFuture);
        if (ir) {
            InflightFibers.Remove(initFiberFuture);
            promise.SetValue(MakeError(
                E_FAIL,
                TStringBuilder() << "failed to spawn init fiber: "
                                 << NCloud::NFastShard::SystemErrorText(ir)));
        }

        auto* cleanupFiberFuture = InflightFibers.Acquire();
        if (!cleanupFiberFuture) {
            //
            // We should still wait for init fiber completion.
            //

            return future;
        }

        const int cr = silk::FiberScheduler::run(
            CleanupFiberMain,
            TFiberShardCleanupParams{.Impl = Impl},
            cleanupFiberFuture);
        if (cr) {
            InflightFibers.Remove(cleanupFiberFuture);
            SILK_ERROR(
                "failed to spawn cleanup fiber: %s",
                NCloud::NFastShard::SystemErrorText(cr).c_str());
        }

        return future;
    }

    [[nodiscard]] NThreading::TFuture<NProto::TError> Format() override
    {
        auto* fiberFuture = InflightFibers.Acquire();
        if (!fiberFuture) {
            return NThreading::MakeFuture(
                MakeError(E_REJECTED, "shutting down"));
        }

        auto promise = NThreading::NewPromise<NProto::TError>();
        auto future = promise.GetFuture();

        const int r = silk::FiberScheduler::run(
            FormatFiberMain,
            TFiberShardFormatParams{.Impl = Impl, .Promise = promise},
            fiberFuture);
        if (r) {
            InflightFibers.Remove(fiberFuture);
            promise.SetValue(MakeError(
                E_FAIL,
                TStringBuilder() << "failed to spawn format fiber: "
                                 << NCloud::NFastShard::SystemErrorText(r)));
        }

        return future;
    }

    NThreading::TFuture<NCloud::NProto::TError> TearDown() override
    {
        //
        // Stop accepting new requests. If it's already been called, wait till
        // the other caller completes tear-down, then exit.
        //

        if (!InflightFibers.StartDraining()) {
            return TearDownState->Promise;
        }

        //
        // Stop background work.
        //

        Impl->StopCleanup();

        //
        // Register TearDownState promise setter. We must set the resulting
        // promise outside of the tear-down fiber because otherwise we might
        // start destroying silk runtime before it cleans up this fiber - i.e.
        // by setting the promise we might signal to the caller that we're done
        // whereas silk runtime still has work to do.
        //

        const bool subscribed =
            TearDownState->subscribe(OnTearDownFiberCompletion);
        Y_ABORT_UNLESS(subscribed); // if it's false it means logic violation -
                                    // this future has already been set

        //
        // Perform shard-specific teardown.
        //

        const int r = silk::FiberScheduler::run(
            TearDownFiberMain,
            TFiberShardTearDownParams{
                .Impl = Impl,
                .InflightFibers = &InflightFibers,
                .TearDownState = TearDownState},
            &*TearDownState);
        if (r) {
            //
            // Should not happen. Tearing down in-place - for safety.
            //

            SILK_ERROR(
                "failed to spawn tear-down fiber: %s - tearing down in-place.",
                NCloud::NFastShard::SystemErrorText(r).c_str());
            DoTearDown(*Impl, InflightFibers);
            TearDownState->Promise.SetValue({});
        }

        return TearDownState->Promise;
    }

#define FAST_SHARD_FB_DEFINE_METHOD(name, ns, ...)                             \
    NThreading::TFuture<ns::T##name##Response> name(                           \
        ns::T##name##Request request) override                                 \
    {                                                                          \
        auto* fiberFuture = InflightFibers.Acquire();                          \
        if (!fiberFuture) {                                                    \
            ns::T##name##Response response;                                    \
            *response.MutableError() = MakeError(E_REJECTED, "shutting down"); \
            return NThreading::MakeFuture(response);                           \
        }                                                                      \
                                                                               \
        auto promise = NThreading::NewPromise<ns::T##name##Response>();        \
        auto future = promise.GetFuture();                                     \
                                                                               \
        int r = silk::FiberScheduler::run(                                     \
            name##FiberMain,                                                   \
            TFiberShard##name##Params{                                         \
                .Impl = Impl,                                                  \
                .Request = std::make_shared<ns::T##name##Request>(             \
                    std::move(request)),                                       \
                .Promise = promise,                                            \
            },                                                                 \
            fiberFuture);                                                      \
        if (r) {                                                               \
            InflightFibers.Remove(fiberFuture);                                \
            ns::T##name##Response response;                                    \
            *response.MutableError() = MakeError(                              \
                E_FAIL,                                                        \
                TStringBuilder() << "failed to spawn fiber: "                  \
                                 << NCloud::NFastShard::SystemErrorText(r));   \
            promise.SetValue(std::move(response));                             \
        }                                                                      \
                                                                               \
        return future;                                                         \
    }                                                                          \
    // FAST_SHARD_FB_DEFINE_METHOD

    FAST_SHARD_PUBLIC_METHODS(FAST_SHARD_FB_DEFINE_METHOD, NFileStore::NProto)

#undef FAST_SHARD_FB_DEFINE_METHOD

    [[nodiscard]] NThreading::TFuture<NProto::TError> CollectStats(
        TFileSystemShardStats* stats) const override
    {
        return RunCollectStats(stats, false /* basic */);
    }

    [[nodiscard]] NThreading::TFuture<NProto::TError> CollectBasicStats(
        TFileSystemShardStats* stats) const override
    {
        return RunCollectStats(stats, true /* basic */);
    }

    //
    // The layout is immutable after initialization and its dump does no page
    // IO, so no fiber is needed here.
    //

    void DumpLayoutHtml(IOutputStream& out) const override
    {
        Impl->DumpLayoutHtml(out);
    }

    void DumpLayoutJson(IOutputStream& out) const override
    {
        Impl->DumpLayoutJson(out);
    }

    [[nodiscard]] NCloud::NProto::TError ValidateConfigUpdate(
        const NCloud::NProto::NFastShard::TFastShardConfig& oldConfig,
        const NCloud::NProto::NFastShard::TFastShardConfig& newConfig)
        const override
    {
        return Impl->ValidateConfigUpdate(oldConfig, newConfig);
    }
};

}   // namespace NCloud::NFastShard
