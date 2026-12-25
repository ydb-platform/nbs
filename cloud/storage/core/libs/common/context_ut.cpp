#include "context.h"

#include <cloud/storage/core/protos/throttler.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/datetime/cputimer.h>

namespace NCloud {

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TCallContext)
{
    Y_UNIT_TEST(ShouldUseConsistentWaitTimesWhenReplyArrivesDuringPrediction)
    {
        struct TProvider final: IPostponeTimeProvider
        {
            TCallContextBase& Context;

            explicit TProvider(TCallContextBase& context)
                : Context(context)
            {}

            TDuration GetPossiblePostponeDuration() const override
            {
                NProto::TThrottlerInfo reply;
                reply.SetDelay(TDuration::Seconds(2).MicroSeconds());
                reply.SetShapingDelay(TDuration::Seconds(1).MicroSeconds());
                Context.ConsumeThrottlerInfo(reply);
                return TDuration::Seconds(4);
            }
        };

        auto context = MakeIntrusive<TCallContextBase>(ui64{1});
        constexpr ui64 start = 1;
        const auto now = start + DurationToCyclesSafe(TDuration::Seconds(6));
        const auto elapsed = CyclesToDurationSafe(now - start);
        context->SetRequestStartedCycles(start);
        context->AddTime(EProcessingStage::Postponed, TDuration::Seconds(1));
        context->SetPostponeTimeProvider(std::make_shared<TProvider>(*context));

        UNIT_ASSERT_VALUES_EQUAL(
            elapsed - TDuration::Seconds(5),
            context->CalcRequestTime(now).ExecutionTime);
        UNIT_ASSERT_VALUES_EQUAL(
            elapsed - TDuration::Seconds(4),
            context->CalcRequestTime(now).ExecutionTime);
    }

    void CheckCalcRequestTime(
        ui64 cycles,
        TCallContextBasePtr context,
        TRequestTime requestTimeAnswer)
    {
        auto requestTime = context->CalcRequestTime(cycles);
        UNIT_ASSERT_VALUES_EQUAL(requestTimeAnswer.ExecutionTime,
            requestTime.ExecutionTime);
        UNIT_ASSERT_VALUES_EQUAL(requestTimeAnswer.TotalTime,
            requestTime.TotalTime);
    }

    Y_UNIT_TEST(CheckCalcRequestTime)
    {
        auto callContext = MakeIntrusive<TCallContextBase>(static_cast<ui64>(0));
        callContext->SetRequestStartedCycles(5);
        CheckCalcRequestTime(
            3, callContext, {TDuration::Zero(), TDuration::Zero()});

        CheckCalcRequestTime(
            20,
            callContext,
            TRequestTime {
                .TotalTime = CyclesToDurationSafe(15),
                .ExecutionTime = CyclesToDurationSafe(15)});

        callContext->SetResponseSentCycles(13);

        CheckCalcRequestTime(
            20,
            callContext,
            TRequestTime {
                .TotalTime = CyclesToDurationSafe(15),
                .ExecutionTime = CyclesToDurationSafe(7)});

        callContext->SetResponseSentCycles(0);

        CheckCalcRequestTime(
            20,
            callContext,
            TRequestTime {
                .TotalTime = CyclesToDurationSafe(15),
                .ExecutionTime = CyclesToDurationSafe(2)});
    }
}

}   // namespace NCloud
