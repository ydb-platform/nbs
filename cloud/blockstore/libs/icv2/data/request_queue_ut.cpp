#include "request_queue.h"

#include <contrib/ydb/library/actors/core/events.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/deque.h>
#include <util/generic/size_literals.h>
#include <util/generic/vector.h>
#include <util/generic/yexception.h>

namespace NCloud::NBlockStore::NIcV2 {

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TTestSender final: IDataRequestSender
{
    TVector<ui64> Sent;
    TDeque<NThreading::TPromise<TDataResponseResult>> Pending;
    NThreading::TPromise<void> Closed = NThreading::NewPromise<void>();
    bool ReplyInline = false;
    bool ThrowOnNextRequest = false;
    size_t CloseCalls = 0;

    // IDataRequestSender implementation
    TDataResponseFuture Request(
        std::unique_ptr<NActors::IEventBase> event,
        TDuration timeout) override
    {
        Y_UNUSED(timeout);

        if (ThrowOnNextRequest) {
            ThrowOnNextRequest = false;
            throw TServiceError(E_UNAVAILABLE) << "send failed";
        }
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
    const TDataPlaneCounters Counters = CreateDataCountersStub();
    const std::shared_ptr<TRequestQueue> Queue;
    size_t Completed = 0;

    explicit TFixture(ui32 requests, ui64 bytes)
        : Queue(
              std::make_shared<TRequestQueue>(
                  Sender,
                  TDataConfig{
                      .MaxInflightRequests = requests,
                      .MaxInflightBytes = bytes,
                      .SyncExecute = false,
                  },
                  Counters.Tracker))
    {}

    TRequestQueue::TRequest MakeRequest(ui64 tag, ui64 bytes)
    {
        UNIT_ASSERT(!HasError(Queue->CheckRequest(bytes)));
        return {
            .Bytes = bytes,
            .Event = std::make_unique<NActors::TEvents::TEvWakeup>(tag),
            .Timeout = TDuration::Seconds(1),
            .Counters = Counters.Read,
        };
    }

    auto Submit(TRequestQueue::TRequest request)
    {
        return Queue->Submit<TResultOrError<void>>(
            std::move(request),
            [this](const TDataResponse& reply)
            {
                Y_UNUSED(reply);
                ++Completed;
                return TResultOrError<void>{};
            });
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TRequestQueueTest)
{
    Y_UNIT_TEST(RejectsOnlyRequestsLargerThanTheWholeBudget)
    {
        TFixture f(1, 4_KB);
        f.Submit(f.MakeRequest(1, 4_KB));
        UNIT_ASSERT(!HasError(f.Queue->CheckRequest(4_KB)));
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            f.Queue->CheckRequest(4_KB + 1).GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            f.Counters.Tracker.ByteBudgetExceeded->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, f.Counters.Tracker.InflightRequests->Val());
        UNIT_ASSERT_VALUES_EQUAL(4_KB, f.Counters.Tracker.InflightBytes->Val());
        f.Sender->Reply();
        UNIT_ASSERT_VALUES_EQUAL(0, f.Counters.Tracker.InflightBytes->Val());
    }

    Y_UNIT_TEST(CountsEachWaiterOnceAndSumsTimeUntilSendOrCancellation)
    {
        TFixture f(3, 4_KB);
        const auto& counters = f.Counters.Tracker;
        f.Submit(f.MakeRequest(1, 4_KB));
        UNIT_ASSERT(HasError(f.Queue->CheckRequest(4_KB + 1)));
        UNIT_ASSERT_VALUES_EQUAL(0, counters.PostponedRequests->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, counters.PostponedTimeUs->Val());

        f.Submit(f.MakeRequest(2, 4_KB));
        f.Submit(f.MakeRequest(3, 4_KB));
        UNIT_ASSERT_VALUES_EQUAL(2, counters.PostponedRequests->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, counters.ByteBudgetExceeded->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, counters.PostponedTimeUs->Val());

        const auto start = TMonotonic::Now();
        Sleep(TDuration::MilliSeconds(1));
        const auto waitUs =
            static_cast<i64>((TMonotonic::Now() - start).MicroSeconds());
        f.Sender->Reply();
        const auto firstWaitUs = counters.PostponedTimeUs->Val();
        UNIT_ASSERT(firstWaitUs >= waitUs);

        f.Queue->RequestStop();
        const auto totalWaitUs = counters.PostponedTimeUs->Val();
        UNIT_ASSERT(totalWaitUs >= firstWaitUs + waitUs);
        UNIT_ASSERT_VALUES_EQUAL(2, counters.PostponedRequests->Val());

        f.Sender->Reply();
        f.Sender->Closed.SetValue();
        UNIT_ASSERT_VALUES_EQUAL(totalWaitUs, counters.PostponedTimeUs->Val());
    }

    Y_UNIT_TEST(WaitsForHeadAndStartsAllRequestsThatFit)
    {
        constexpr ui64 Budget = 8_KB;
        constexpr ui64 LargeRequestBytes = 6_KB;
        TFixture f(4, Budget);
        f.Submit(f.MakeRequest(1, 4_KB));
        f.Submit(f.MakeRequest(2, 4_KB));
        f.Submit(f.MakeRequest(3, LargeRequestBytes));
        f.Sender->Reply();

        // The last request fits the free space, but must wait behind 3.
        f.Submit(f.MakeRequest(4, Budget - LargeRequestBytes));
        UNIT_ASSERT_VALUES_EQUAL(2, f.Sender->Sent.size());
        UNIT_ASSERT_VALUES_EQUAL(4_KB, f.Counters.Tracker.InflightBytes->Val());
        f.Sender->Reply();
        UNIT_ASSERT_VALUES_EQUAL((TVector<ui64>{1, 2, 3, 4}), f.Sender->Sent);
        UNIT_ASSERT_VALUES_EQUAL(
            Budget,
            f.Counters.Tracker.InflightBytes->Val());
        f.Sender->Reply();
        f.Sender->Reply();
        UNIT_ASSERT_VALUES_EQUAL(4, f.Completed);
        UNIT_ASSERT_VALUES_EQUAL(0, f.Counters.Tracker.InflightRequests->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, f.Counters.Tracker.InflightBytes->Val());
    }

    Y_UNIT_TEST(ZeroByteRequestNeedsOnlyARequestSlot)
    {
        TFixture f(2, 4_KB);
        f.Submit(f.MakeRequest(1, 0));
        f.Submit(f.MakeRequest(2, 4_KB));
        f.Submit(f.MakeRequest(3, 0));
        UNIT_ASSERT_VALUES_EQUAL(2, f.Sender->Sent.size());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            f.Counters.Tracker.PostponedRequests->Val());

        f.Sender->Reply();
        UNIT_ASSERT_VALUES_EQUAL(3, f.Sender->Sent.size());
        UNIT_ASSERT_VALUES_EQUAL(2, f.Counters.Tracker.InflightRequests->Val());
        UNIT_ASSERT_VALUES_EQUAL(4_KB, f.Counters.Tracker.InflightBytes->Val());
        f.Sender->Reply();
        f.Sender->Reply();
        UNIT_ASSERT_VALUES_EQUAL(3, f.Completed);
    }

    Y_UNIT_TEST(ReleasesBudgetAfterDecodeAndBeforePublishingTheResult)
    {
        TFixture f(1, 4_KB);
        ui64 bytesDuringDecode = 0;
        auto future = f.Queue->Submit<TResultOrError<void>>(
            f.MakeRequest(1, 4_KB),
            [&](const TDataResponse& reply) -> TResultOrError<void>
            {
                Y_UNUSED(reply);
                bytesDuringDecode = f.Counters.Tracker.InflightBytes->Val();
                throw yexception() << "decode failed";
            });
        bool released = false;
        future.Subscribe(
            [&](const NThreading::TFuture<TResultOrError<void>>& result)
            {
                Y_UNUSED(result);
                released = !f.Counters.Tracker.InflightBytes->Val() &&
                           !f.Counters.Tracker.InflightRequests->Val();
            });

        f.Sender->Reply();
        UNIT_ASSERT_VALUES_EQUAL(4_KB, bytesDuringDecode);
        UNIT_ASSERT(released);
        UNIT_ASSERT_VALUES_EQUAL(
            E_FAIL,
            future.GetValue().GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(1, f.Counters.Read->Errors->Val());
    }

    Y_UNIT_TEST(ReleasesBudgetAndContinuesDrainingWhenSenderThrows)
    {
        TFixture f(1, 4_KB);
        f.Sender->ThrowOnNextRequest = true;
        auto direct = f.Submit(f.MakeRequest(1, 4_KB));
        UNIT_ASSERT(direct.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(
            E_UNAVAILABLE,
            direct.GetValue().GetError().GetCode());

        f.Submit(f.MakeRequest(2, 4_KB));
        auto queued = f.Submit(f.MakeRequest(3, 4_KB));
        auto next = f.Submit(f.MakeRequest(4, 4_KB));
        UNIT_ASSERT(!queued.HasValue());
        f.Sender->ThrowOnNextRequest = true;
        f.Sender->Reply();

        UNIT_ASSERT(queued.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(
            E_UNAVAILABLE,
            queued.GetValue().GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(2, f.Counters.Read->Errors->Val());
        UNIT_ASSERT_VALUES_EQUAL((TVector<ui64>{2, 4}), f.Sender->Sent);
        f.Sender->Reply();
        UNIT_ASSERT(next.HasValue());
        UNIT_ASSERT(!HasError(next.GetValue()));
        UNIT_ASSERT_VALUES_EQUAL(0, f.Counters.Tracker.InflightBytes->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, f.Counters.Tracker.InflightRequests->Val());
        f.Sender->Closed.SetValue();
        UNIT_ASSERT(f.Queue->RequestStop().HasValue());
    }

    Y_UNIT_TEST(InlineRepliesDoNotReenterTheDrainLoop)
    {
        TFixture f(1, 4_KB);
        TVector<size_t> sentDuringCallbacks;
        auto onReply =
            [&](const NThreading::TFuture<TResultOrError<void>>& reply)
        {
            Y_UNUSED(reply);
            sentDuringCallbacks.push_back(f.Sender->Sent.size());
        };
        f.Submit(f.MakeRequest(1, 4_KB)).Subscribe(onReply);
        f.Submit(f.MakeRequest(2, 4_KB)).Subscribe(onReply);
        f.Submit(f.MakeRequest(3, 4_KB));

        UNIT_ASSERT_VALUES_EQUAL(1, f.Sender->Sent.size());
        f.Sender->ReplyInline = true;
        f.Sender->Reply();
        UNIT_ASSERT_VALUES_EQUAL((TVector<size_t>{1, 2}), sentDuringCallbacks);
        UNIT_ASSERT_VALUES_EQUAL(3, f.Sender->Sent.size());
        UNIT_ASSERT_VALUES_EQUAL(0, f.Counters.Tracker.InflightBytes->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, f.Counters.Tracker.InflightRequests->Val());
    }

    Y_UNIT_TEST(SubmitFromCallbackDoesNotDrainTheBacklog)
    {
        constexpr ui64 CallbackTag = 5;
        TFixture f(1, 4_KB);
        size_t sentBySubmit = 0;
        f.Submit(f.MakeRequest(1, 4_KB))
            .Subscribe(
                [&](const NThreading::TFuture<TResultOrError<void>>& reply)
                {
                    Y_UNUSED(reply);
                    const size_t before = f.Sender->Sent.size();
                    f.Submit(f.MakeRequest(CallbackTag, 4_KB));
                    sentBySubmit = f.Sender->Sent.size() - before;
                });
        for (ui64 tag = 2; tag < CallbackTag; ++tag) {
            f.Submit(f.MakeRequest(tag, 4_KB));
        }

        f.Sender->ReplyInline = true;
        f.Sender->Reply();
        UNIT_ASSERT_VALUES_EQUAL(0, sentBySubmit);
        UNIT_ASSERT_VALUES_EQUAL(
            (TVector<ui64>{1, 2, 3, 4, CallbackTag}),
            f.Sender->Sent);
        UNIT_ASSERT_VALUES_EQUAL(0, f.Counters.Tracker.InflightRequests->Val());
    }

    Y_UNIT_TEST(MaximumLimitsKeepBytesWithinThePackedCounter)
    {
        constexpr ui64 HalfRange = 1_TB / 2;
        TFixture f(Max<ui32>(), Max<ui64>());
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            f.Queue->CheckRequest(1_TB).GetCode());

        f.Submit(f.MakeRequest(1, HalfRange));
        f.Submit(f.MakeRequest(2, HalfRange - 1));
        f.Submit(f.MakeRequest(3, 1));
        UNIT_ASSERT_VALUES_EQUAL((TVector<ui64>{1, 2}), f.Sender->Sent);
        UNIT_ASSERT_VALUES_EQUAL(
            1_TB - 1,
            f.Counters.Tracker.InflightBytes->Val());

        f.Sender->Reply();
        UNIT_ASSERT_VALUES_EQUAL((TVector<ui64>{1, 2, 3}), f.Sender->Sent);
        f.Sender->Reply();
        f.Sender->Reply();
        UNIT_ASSERT_VALUES_EQUAL(3, f.Completed);
        UNIT_ASSERT_VALUES_EQUAL(0, f.Counters.Tracker.InflightBytes->Val());
        f.Sender->Closed.SetValue();
        UNIT_ASSERT(f.Queue->RequestStop().HasValue());
    }

    Y_UNIT_TEST(StopWaitsForInlineReplyDuringDrain)
    {
        TFixture f(1, 4_KB);
        f.Sender->Closed.SetValue();
        f.Submit(f.MakeRequest(1, 4_KB));
        bool closedInCallback = true;
        f.Submit(f.MakeRequest(2, 4_KB))
            .Subscribe(
                [&](const NThreading::TFuture<TResultOrError<void>>& reply)
                {
                    Y_UNUSED(reply);
                    closedInCallback = f.Queue->RequestStop().IsReady();
                });
        auto pending = f.Submit(f.MakeRequest(3, 4_KB));

        f.Sender->ReplyInline = true;
        f.Sender->Reply();
        UNIT_ASSERT(!closedInCallback);
        UNIT_ASSERT(f.Queue->WhenClosed().HasValue());
        UNIT_ASSERT_VALUES_EQUAL((TVector<ui64>{1, 2}), f.Sender->Sent);
        UNIT_ASSERT(pending.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            pending.GetValue().GetError().GetCode());
    }

    Y_UNIT_TEST(StopCancelsPendingAndPrecheckedRequests)
    {
        TFixture f(1, 4_KB);
        f.Submit(f.MakeRequest(1, 4_KB));
        auto second = f.Submit(f.MakeRequest(2, 4_KB));
        auto prepared = f.MakeRequest(3, 4_KB);

        auto closed = f.Queue->WhenClosed();
        f.Queue->RequestStop();
        auto third = f.Submit(std::move(prepared));
        f.Queue->RequestStop();
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            f.Queue->CheckRequest(0).GetCode());
        UNIT_ASSERT_VALUES_EQUAL(1, f.Sender->CloseCalls);
        UNIT_ASSERT_VALUES_EQUAL(1, f.Sender->Sent.size());
        UNIT_ASSERT(second.HasValue());
        UNIT_ASSERT(third.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            second.GetValue().GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            third.GetValue().GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(4_KB, f.Counters.Tracker.InflightBytes->Val());

        f.Sender->Reply();
        UNIT_ASSERT_VALUES_EQUAL(1, f.Completed);
        UNIT_ASSERT_VALUES_EQUAL(0, f.Counters.Tracker.InflightBytes->Val());
        UNIT_ASSERT(!closed.IsReady());
        f.Sender->Closed.SetValue();
        UNIT_ASSERT(closed.HasValue());
    }
}

}   // namespace NCloud::NBlockStore::NIcV2
