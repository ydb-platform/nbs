#include "request_queue.h"

#include <contrib/ydb/library/actors/core/events.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/deque.h>
#include <util/generic/size_literals.h>
#include <util/generic/vector.h>

namespace NCloud::NBlockStore::NIcV2 {

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TTestSender final: IDataRequestSender
{
    TVector<ui64> Sent;
    TDeque<NThreading::TPromise<TDataResponseResult>> Pending;
    NThreading::TPromise<void> Closed = NThreading::NewPromise<void>();
    bool ReplyInline = false;
    size_t CloseCalls = 0;

    // IDataRequestSender implementation
    TDataResponseFuture Request(
        std::unique_ptr<NActors::IEventBase> event,
        TDuration timeout) override
    {
        Y_UNUSED(timeout);
        Sent.push_back(
            dynamic_cast<const NActors::TEvents::TEvWakeup&>(*event).Tag);
        if (ReplyInline) {
            return NThreading::MakeFuture<TDataResponseResult>(TDataResponse{});
        }

        Pending.push_back(NThreading::NewPromise<TDataResponseResult>());
        return Pending.back().GetFuture();
    }

    NThreading::TFuture<void> Close() override
    {
        ++CloseCalls;
        return Closed.GetFuture();
    }

    void Reply()
    {
        UNIT_ASSERT(!Pending.empty());
        auto promise = std::move(Pending.front());
        Pending.pop_front();
        promise.SetValue(TDataResponse{});
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TFixture
{
    const std::shared_ptr<TTestSender> Sender = std::make_shared<TTestSender>();
    const TRequestTrackerCounters Counters = CreateDataCountersStub().Tracker;
    TRequestQueue Queue;
    TVector<ui64> Cancelled;
    size_t Completed = 0;

    explicit TFixture(ui32 requests, ui64 bytes)
        : Queue(
              Sender,
              {
                  .MaxInflightRequests = requests,
                  .MaxInflightBytes = bytes,
                  .SyncExecute = false,
              },
              Counters)
    {}

    TRequestQueue::TRequest MakeRequest(ui64 tag, ui64 bytes)
    {
        UNIT_ASSERT(!HasError(Queue.CheckRequest(bytes)));
        return {
            .Bytes = bytes,
            .Event = std::make_unique<NActors::TEvents::TEvWakeup>(tag),
            .Timeout = TDuration::Seconds(1),
            .Complete =
                [this, tag, bytes](const TDataResponseFuture& reply)
            {
                if (!reply.Initialized()) {
                    Cancelled.push_back(tag);
                    return;
                }
                Queue.Release(bytes);
                ++Completed;
            },
        };
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TRequestQueueTest)
{
    Y_UNIT_TEST(RejectsOnlyRequestsLargerThanTheWholeBudget)
    {
        TFixture f(1, 4_KB);
        f.Queue.Submit(f.MakeRequest(1, 4_KB));
        UNIT_ASSERT(!HasError(f.Queue.CheckRequest(4_KB)));
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            f.Queue.CheckRequest(4_KB + 1).GetCode());
        UNIT_ASSERT_VALUES_EQUAL(1, f.Counters.ByteBudgetExceeded->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, f.Counters.InflightRequests->Val());
        UNIT_ASSERT_VALUES_EQUAL(4_KB, f.Counters.InflightBytes->Val());
        f.Sender->Reply();
        UNIT_ASSERT_VALUES_EQUAL(0, f.Counters.InflightBytes->Val());
    }

    Y_UNIT_TEST(WaitsForHeadAndStartsAllRequestsThatFit)
    {
        constexpr ui64 Budget = 8_KB;
        constexpr ui64 LargeRequestBytes = 6_KB;
        TFixture f(4, Budget);
        f.Queue.Submit(f.MakeRequest(1, 4_KB));
        f.Queue.Submit(f.MakeRequest(2, 4_KB));
        f.Queue.Submit(f.MakeRequest(3, LargeRequestBytes));
        f.Sender->Reply();

        // The last request fits the free space, but must wait behind 3.
        f.Queue.Submit(f.MakeRequest(4, Budget - LargeRequestBytes));
        UNIT_ASSERT_VALUES_EQUAL(2, f.Sender->Sent.size());
        UNIT_ASSERT_VALUES_EQUAL(4_KB, f.Counters.InflightBytes->Val());
        f.Sender->Reply();
        UNIT_ASSERT_VALUES_EQUAL(4, f.Sender->Sent.size());
        UNIT_ASSERT_VALUES_EQUAL(3, f.Sender->Sent.at(2));
        UNIT_ASSERT_VALUES_EQUAL(4, f.Sender->Sent.at(3));
        UNIT_ASSERT_VALUES_EQUAL(Budget, f.Counters.InflightBytes->Val());
        f.Sender->Reply();
        f.Sender->Reply();
        UNIT_ASSERT_VALUES_EQUAL(4, f.Completed);
        UNIT_ASSERT_VALUES_EQUAL(0, f.Counters.InflightRequests->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, f.Counters.InflightBytes->Val());
    }

    Y_UNIT_TEST(ZeroByteRequestNeedsOnlyARequestSlot)
    {
        TFixture f(2, 4_KB);
        f.Queue.Submit(f.MakeRequest(1, 0));
        f.Queue.Submit(f.MakeRequest(2, 4_KB));
        f.Queue.Submit(f.MakeRequest(3, 0));
        UNIT_ASSERT_VALUES_EQUAL(2, f.Sender->Sent.size());
        UNIT_ASSERT_VALUES_EQUAL(1, f.Counters.AdmissionLimitReached->Val());

        f.Sender->Reply();
        UNIT_ASSERT_VALUES_EQUAL(3, f.Sender->Sent.size());
        UNIT_ASSERT_VALUES_EQUAL(2, f.Counters.InflightRequests->Val());
        UNIT_ASSERT_VALUES_EQUAL(4_KB, f.Counters.InflightBytes->Val());
        f.Sender->Reply();
        f.Sender->Reply();
        UNIT_ASSERT_VALUES_EQUAL(3, f.Completed);
    }

    Y_UNIT_TEST(InlineRepliesDoNotReenterTheDrainLoop)
    {
        TFixture f(1, 4_KB);
        f.Queue.Submit(f.MakeRequest(1, 4_KB));
        size_t sentDuringCallback = 0;
        auto second = f.MakeRequest(2, 4_KB);
        second.Complete = [&](const TDataResponseFuture& reply)
        {
            if (reply.Initialized()) {
                f.Queue.Release(4_KB);
                sentDuringCallback = f.Sender->Sent.size();
            }
        };
        f.Queue.Submit(std::move(second));
        f.Queue.Submit(f.MakeRequest(3, 4_KB));

        UNIT_ASSERT_VALUES_EQUAL(1, f.Sender->Sent.size());
        f.Sender->ReplyInline = true;
        f.Sender->Reply();
        UNIT_ASSERT_VALUES_EQUAL(2, sentDuringCallback);
        UNIT_ASSERT_VALUES_EQUAL(3, f.Sender->Sent.size());
        UNIT_ASSERT_VALUES_EQUAL(0, f.Counters.InflightBytes->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, f.Counters.InflightRequests->Val());
    }

    Y_UNIT_TEST(StopCancelsPendingAndPrecheckedRequests)
    {
        TFixture f(1, 4_KB);
        f.Queue.Submit(f.MakeRequest(1, 4_KB));
        f.Queue.Submit(f.MakeRequest(2, 4_KB));
        auto prepared = f.MakeRequest(3, 4_KB);

        auto closed = f.Queue.WhenClosed();
        f.Queue.RequestStop();
        f.Queue.Submit(std::move(prepared));
        f.Queue.RequestStop();
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, f.Queue.CheckRequest(0).GetCode());
        UNIT_ASSERT_VALUES_EQUAL(1, f.Sender->CloseCalls);
        UNIT_ASSERT_VALUES_EQUAL(1, f.Sender->Sent.size());
        UNIT_ASSERT_VALUES_EQUAL(2, f.Cancelled.size());
        UNIT_ASSERT_VALUES_EQUAL(2, f.Cancelled.at(0));
        UNIT_ASSERT_VALUES_EQUAL(3, f.Cancelled.at(1));
        UNIT_ASSERT_VALUES_EQUAL(4_KB, f.Counters.InflightBytes->Val());

        f.Sender->Reply();
        UNIT_ASSERT_VALUES_EQUAL(1, f.Completed);
        UNIT_ASSERT_VALUES_EQUAL(0, f.Counters.InflightBytes->Val());
        UNIT_ASSERT(!closed.IsReady());
        f.Sender->Closed.SetValue();
        UNIT_ASSERT(closed.HasValue());
    }
}

}   // namespace NCloud::NBlockStore::NIcV2
