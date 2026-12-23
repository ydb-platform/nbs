#include "metrics.h"

#include <library/cpp/testing/unittest/registar.h>

#include <array>

namespace NCloud::NBlockStore::NIcV2 {

////////////////////////////////////////////////////////////////////////////////

using NCloud::NIcV2::EChannelCloseReason;
using NCloud::NIcV2::EPeerFailureReason;
using NCloud::NIcV2::EPeerState;

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TIcV2MetricsTest)
{
    Y_UNIT_TEST(ServiceCountersAreRegisteredUnderTheirNames)
    {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const auto stats = MakeServiceCounters(counters);
        UNIT_ASSERT(
            stats.AcceptedConnections ==
            counters->GetCounter("AcceptedConnections", true));
        UNIT_ASSERT(
            stats.RejectedConnections ==
            counters->GetCounter("RejectedConnections", true));
        UNIT_ASSERT(
            stats.ListenerErrors ==
            counters->GetCounter("ListenerErrors", true));
        UNIT_ASSERT(
            stats.Listening == counters->GetCounter("Listening", false));
        UNIT_ASSERT(
            stats.HandshakeErrors ==
            counters->GetCounter("HandshakeErrors", true));
        UNIT_ASSERT(
            stats.HandshakeTimeouts ==
            counters->GetCounter("HandshakeTimeouts", true));
        UNIT_ASSERT(
            stats.PendingHandshakes ==
            counters->GetCounter("PendingHandshakes", false));
        UNIT_ASSERT(
            stats.ChannelSetupErrors ==
            counters->GetCounter("ChannelSetupErrors", true));
        UNIT_ASSERT(
            stats.ActiveConnections ==
            counters->GetCounter("ActiveConnections", false));
        UNIT_ASSERT(
            stats.DataBindingLimitReached ==
            counters->GetCounter("DataBindingLimitReached", true));
    }

    Y_UNIT_TEST(TransportMetricsReportQueueSizeAndLimit)
    {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        auto metrics = CreateTransportMetrics(counters);
        const auto queue = counters->GetCounter("OutputQueueBytes", false);
        const auto limit =
            counters->GetCounter("OutputQueueLimitReached", true);

        metrics->OnOutputQueueBytesChanged(100);
        metrics->OnOutputQueueBytesChanged(-40);
        metrics->OnOutputQueueLimitReached();
        UNIT_ASSERT_VALUES_EQUAL(60, queue->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, limit->Val());
    }

    Y_UNIT_TEST(PeerMetricsReportAttemptsFailuresAndStates)
    {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        auto metrics = CreatePeerMetrics(MakeCellPeerCounters(counters));
        const auto attempts = counters->GetCounter("ConnectionAttempts", true);
        const auto established =
            counters->GetCounter("ConnectionEstablished", true);
        const auto failures = counters->GetCounter("ConnectionFailures", true);
        const auto closes = counters->GetCounter("ChannelCloses", true);
        const auto connectTimeouts =
            counters->GetCounter("ConnectionTimeouts", true);
        const auto localCloses =
            counters->GetCounter("ChannelLocalCloses", true);
        const auto connecting = counters->GetCounter("PeersConnecting", false);
        const auto connected = counters->GetCounter("PeersConnected", false);
        const auto disconnected =
            counters->GetCounter("PeersDisconnected", false);

        // Entering Connecting counts an attempt; repeats change nothing.
        metrics->OnStateChanged(EPeerState::Connecting);
        metrics->OnStateChanged(EPeerState::Connecting);
        UNIT_ASSERT_VALUES_EQUAL(1, attempts->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, connecting->Val());

        metrics->OnConnectionFailed(EPeerFailureReason::ConnectTimeout);
        metrics->OnStateChanged(EPeerState::Disconnected);
        metrics->OnStateChanged(EPeerState::Connecting);
        metrics->OnStateChanged(EPeerState::Connected);
        metrics->OnStateChanged(EPeerState::Connected);
        UNIT_ASSERT_VALUES_EQUAL(2, attempts->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, established->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, connected->Val());

        metrics->OnChannelClosed(EChannelCloseReason::Local);
        metrics->OnStateChanged(EPeerState::Disconnected);
        UNIT_ASSERT_VALUES_EQUAL(0, connecting->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, connected->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, disconnected->Val());

        // The state gauge is released with the metrics.
        metrics.reset();
        UNIT_ASSERT_VALUES_EQUAL(1, failures->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, connectTimeouts->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, closes->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, localCloses->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, disconnected->Val());
    }

    Y_UNIT_TEST(PeerMetricsAggregateFailureReasons)
    {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        auto metrics = CreatePeerMetrics(MakeCellPeerCounters(counters));
        const auto failures = counters->GetCounter("ConnectionFailures", true);
        const auto timeouts =
            counters->GetCounter("ConnectionTimeouts", true);
        const auto connectErrors =
            counters->GetCounter("ConnectErrors", true);
        const auto setupErrors =
            counters->GetCounter("ConnectionSetupErrors", true);
        const auto closes = counters->GetCounter("ChannelCloses", true);
        const auto transportCloses =
            counters->GetCounter("ChannelTransportCloses", true);
        const auto protocolCloses =
            counters->GetCounter("ChannelProtocolCloses", true);
        const auto localCloses =
            counters->GetCounter("ChannelLocalCloses", true);

        constexpr std::array Reasons{
            EPeerFailureReason::DnsError,
            EPeerFailureReason::DnsTimeout,
            EPeerFailureReason::ConnectError,
            EPeerFailureReason::ConnectTimeout,
            EPeerFailureReason::HandshakeError,
            EPeerFailureReason::HandshakeTimeout,
            EPeerFailureReason::ChannelSetupError,
            EPeerFailureReason::InternalError,
        };
        for (const auto reason: Reasons) {
            metrics->OnConnectionFailed(reason);
        }

        UNIT_ASSERT_VALUES_EQUAL(8, failures->Val());
        UNIT_ASSERT_VALUES_EQUAL(3, timeouts->Val());
        UNIT_ASSERT_VALUES_EQUAL(2, connectErrors->Val());
        UNIT_ASSERT_VALUES_EQUAL(3, setupErrors->Val());

        constexpr std::array CloseReasons{
            EChannelCloseReason::TransportError,
            EChannelCloseReason::ProtocolError,
            EChannelCloseReason::HandlerFailed,
            EChannelCloseReason::Local,
        };
        for (const auto reason: CloseReasons) {
            metrics->OnChannelClosed(reason);
        }

        UNIT_ASSERT_VALUES_EQUAL(4, closes->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, transportCloses->Val());
        UNIT_ASSERT_VALUES_EQUAL(2, protocolCloses->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, localCloses->Val());
    }
}

}   // namespace NCloud::NBlockStore::NIcV2
