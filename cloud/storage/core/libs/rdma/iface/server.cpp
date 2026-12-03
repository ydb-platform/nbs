#include "server.h"

#include "protocol.h"

#include <cloud/storage/core/libs/common/page_size.h>

#include <library/cpp/monlib/service/pages/templates.h>

#include <util/system/align.h>

namespace NCloud::NStorage::NRdma {

////////////////////////////////////////////////////////////////////////////////

TServerConfig::TServerConfig() = default;

void TServerConfig::Validate(TLog& log)
{
    // Compatibility with the old config.
    if (SendQueueSize == 0 && QueueSize > 0) {
        SendQueueSize = QueueSize;
    }
    if (RecvQueueSize == 0 && QueueSize > 0) {
        RecvQueueSize = QueueSize;
    }

    BufferPool.Validate(log);
    constexpr ui8 ThreeBitsMax = 7;
    constexpr ui8 FiveBitsMax = 31;
    if (QpRetryCount > ThreeBitsMax) {
        RDMA_WARN(
            log,
            "QpRetryCount=" << QpRetryCount
                            << " is greater than 7, set QpRetryCount=7");
        QpRetryCount = ThreeBitsMax;
    }
    if (QpRnrRetryCount > ThreeBitsMax) {
        RDMA_WARN(
            log,
            "QpRnrRetryCount=" << QpRnrRetryCount
                               << " is greater than 7, set QpRnrRetryCount=7");
        QpRnrRetryCount = ThreeBitsMax;
    }
    // Eager receive slots come from the buffer pool, which hands out
    // page-aligned page-multiple buffers. The alignment is what the aligned
    // data feature (RDMA_PROTO_FLAG_DATA_AT_THE_END) relies on: data placed at
    // the end of such a buffer is block-aligned, so the handler can pass it
    // to O_DIRECT I/O without a copy. Rounding the limit up to a page turns
    // the padding into usable eager capacity.
    const size_t pageSize = GetPlatformPageSize();
    const size_t maxEagerRequestBytes = Min(
        AlignUp<size_t>(MaxEagerRequestBytes, pageSize),
        AlignDown<size_t>(MaxBufferSize, pageSize),
        AlignDown<size_t>(BufferPool.MaxChunkAlloc, pageSize));
    if (maxEagerRequestBytes != MaxEagerRequestBytes) {
        RDMA_WARN(
            log,
            "MaxEagerRequestBytes=" << MaxEagerRequestBytes
                                    << " adjusted to " << maxEagerRequestBytes
                                    << " (page multiple, at most MaxBufferSize "
                                       "and BufferPool.MaxChunkAlloc so that "
                                       "receive slot buffers come from pooled "
                                       "chunks)");
        MaxEagerRequestBytes = maxEagerRequestBytes;
    }
    const ui32 maxEagerResponseBytes =
        Min<ui32>(MaxBufferSize, RDMA_MAX_EAGER_RESPONSE_BYTES);
    if (MaxEagerResponseBytes > maxEagerResponseBytes) {
        RDMA_WARN(
            log,
            "MaxEagerResponseBytes="
                << MaxEagerResponseBytes << " is greater than "
                << maxEagerResponseBytes << " (MaxBufferSize, at most "
                << RDMA_MAX_EAGER_RESPONSE_BYTES
                << "), set MaxEagerResponseBytes=" << maxEagerResponseBytes);
        MaxEagerResponseBytes = maxEagerResponseBytes;
    }
    if (QpTimeout > FiveBitsMax) {
        RDMA_WARN(
            log,
            "QpTimeout=" << QpTimeout
                         << " is greater than 31, set QpTimeout=31");
        QpTimeout = FiveBitsMax;
    }
    if (QpMinRnrTimer > FiveBitsMax) {
        RDMA_WARN(
            log,
            "QpMinRnrTimer=" << QpMinRnrTimer
                             << " is greater than 31, set QpMinRnrTimer=31");
        QpMinRnrTimer = FiveBitsMax;
    }
}

void TServerConfig::DumpHtml(IOutputStream& out) const
{
#define ENTRY(name, val, ...)                   \
    TABLER() {                                  \
        TABLED() { out << #name; }              \
        TABLED() { out << val; }                \
    }

    HTML(out) {
        TABLE_CLASS("table table-condensed") {
            TABLEBODY() {
                ENTRY(Backlog, Backlog);
                ENTRY(QueueSize, QueueSize);
                ENTRY(MaxBufferSize, MaxBufferSize);
                ENTRY(WaitMode, WaitMode);
                ENTRY(PollerThreads, PollerThreads);
                ENTRY(MaxInflightBytes, MaxInflightBytes);
                ENTRY(AdaptiveWaitSleepDelay, AdaptiveWaitSleepDelay.ToString());
                ENTRY(AdaptiveWaitSleepDuration, AdaptiveWaitSleepDuration.ToString());
                ENTRY(AlignedDataEnabled, true);
                ENTRY(IpTypeOfService, static_cast<ui32>(IpTypeOfService));
                ENTRY(SourceInterface, SourceInterface);
                ENTRY(VerbsQP, VerbsQP);
                ENTRY(SendQueueSize, SendQueueSize);
                ENTRY(RecvQueueSize, RecvQueueSize);
                ENTRY(BufferPool.ChunkSize, BufferPool.ChunkSize);
                ENTRY(BufferPool.MaxChunkAlloc, BufferPool.MaxChunkAlloc);
                ENTRY(BufferPool.MaxFreeChunks, BufferPool.MaxFreeChunks);
                ENTRY(StrictValidation, StrictValidation);
                ENTRY(QpTimeout, static_cast<ui32>(QpTimeout));
                ENTRY(QpRetryCount, static_cast<ui32>(QpRetryCount));
                ENTRY(QpMinRnrTimer, static_cast<ui32>(QpMinRnrTimer));
                ENTRY(QpRnrRetryCount, static_cast<ui32>(QpRnrRetryCount));
                ENTRY(MaxEagerRequestBytes, MaxEagerRequestBytes);
                ENTRY(MaxEagerResponseBytes, MaxEagerResponseBytes);
                ENTRY(MaxInlineResponseBytes, MaxInlineResponseBytes);
            }
        }
    }

#undef ENTRY
}

}   // namespace NCloud::NStorage::NRdma

////////////////////////////////////////////////////////////////////////////////

template <>
inline void Out<NCloud::NStorage::NRdma::EWaitMode>(
    IOutputStream& o,
    const NCloud::NStorage::NRdma::EWaitMode mode)
{
    switch (mode) {
    case NCloud::NStorage::NRdma::EWaitMode::Poll:
        o << "POLL";
        break;

    case NCloud::NStorage::NRdma::EWaitMode::BusyWait:
        o << "BUSY_WAIT";
        break;

    case NCloud::NStorage::NRdma::EWaitMode::AdaptiveWait:
        o << "ADAPTIVE_WAIT";
        break;
    }
}
