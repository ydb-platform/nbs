#include "endpoint_router.h"

#include <cloud/blockstore/libs/service/service_method.h>

#include <library/cpp/threading/hot_swap/hot_swap.h>

#include <util/generic/ptr.h>

#include <atomic>

namespace NCloud::NBlockStore::NCells {

using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TIoCounters
{
    std::atomic<ui64> SuccessCount = 0;
    std::atomic<ui64> ErrorCount = 0;

    TIoOperationStats Snapshot() const
    {
        return {
            .SuccessCount = SuccessCount.load(std::memory_order_relaxed),
            .ErrorCount = ErrorCount.load(std::memory_order_relaxed),
        };
    }

    void IncCounters(bool hasError)
    {
        auto& counter = hasError ? ErrorCount : SuccessCount;
        counter.fetch_add(1, std::memory_order_relaxed);
    }
};

// THotSwap stores an atomically refcounted object, while an endpoint is held
// by a shared_ptr, hence the wrapper.
struct TTarget: public TAtomicRefCount<TTarget>
{
    const IBlockStorePtr Endpoint;
    TIoCounters Read;
    TIoCounters Write;
    TIoCounters Zero;

    explicit TTarget(IBlockStorePtr endpoint)
        : Endpoint(std::move(endpoint))
    {}

    TEndpointIoStats GetIoStats() const
    {
        return {
            .Read = Read.Snapshot(),
            .Write = Write.Snapshot(),
            .Zero = Zero.Snapshot(),
        };
    }
};

template <typename TRequest>
void NoteCompletedIo(TTarget& target, bool hasError)
{
    if constexpr (TBlockStoreMethodTraits<TRequest>::IsReadRequest()) {
        target.Read.IncCounters(hasError);
    } else if constexpr (
        TBlockStoreMethodTraits<TRequest>::IsExactWriteRequest())
    {
        target.Write.IncCounters(hasError);
    } else if constexpr (TBlockStoreMethodTraits<TRequest>::IsZeroRequest()) {
        target.Zero.IncCounters(hasError);
    }
}

////////////////////////////////////////////////////////////////////////////////

class TEndpointRouter final
    : public TBlockStoreImpl<TEndpointRouter, IEndpointRouter>
{
private:
    // read on every request and replaced rarely, so reads have to stay
    // wait-free instead of serializing on a lock
    THotSwap<TTarget> Target;

public:
    explicit TEndpointRouter(IBlockStorePtr target)
        : Target(MakeIntrusive<TTarget>(std::move(target)))
    {}

    void Start() override
    {}

    void Stop() override
    {}

    TStorageBuffer AllocateBuffer(size_t bytesCount) override
    {
        return Target.AtomicLoad()->Endpoint->AllocateBuffer(bytesCount);
    }

    bool SetTarget(IBlockStorePtr target) override
    {
        Target.AtomicStore(MakeIntrusive<TTarget>(std::move(target)));
        return true;
    }

    TTargetSnapshot GetTargetSnapshot() const override
    {
        const auto target = Target.AtomicLoad();
        return {.Endpoint = target->Endpoint, .Io = target->GetIoStats()};
    }

    template <typename TMethod>
    TFuture<typename TMethod::TResponse> Execute(
        TCallContextPtr callContext,
        std::shared_ptr<typename TMethod::TRequest> request)
    {
        using TResponse = TMethod::TResponse;

        auto target = Target.AtomicLoad();

        auto future = TMethod::Execute(
            target->Endpoint.get(),
            std::move(callContext),
            std::move(request));

        // the target must outlive the request it is serving, even if it gets
        // replaced in the meantime
        return future.Apply(
            [target = std::move(target)](const TFuture<TResponse>& f)
            {
                NoteCompletedIo<typename TMethod::TRequest>(
                    *target,
                    f.HasException() || HasError(f.GetValue()));
                return f;
            });
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IEndpointRouterPtr CreateEndpointRouter(IBlockStorePtr target)
{
    return std::make_shared<TEndpointRouter>(std::move(target));
}

}   // namespace NCloud::NBlockStore::NCells
