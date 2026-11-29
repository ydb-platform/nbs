#pragma once

#include "private.h"

#include <cloud/storage/core/libs/rdma/iface/buffer.h>

#include <util/datetime/base.h>
#include <util/generic/size_literals.h>
#include <util/generic/string.h>

namespace NCloud::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

enum class ETestMode
{
    Target,
    Initiator
};

////////////////////////////////////////////////////////////////////////////////

enum class EWaitMode
{
    Poll,
    BusyWait,
    AdaptiveWait,
};

////////////////////////////////////////////////////////////////////////////////

enum class EStorageKind
{
    Null,
    Memory,
    LocalAIO,
    LocalURing,
    Rdma,
};

////////////////////////////////////////////////////////////////////////////////

struct TOptions
{
    ETestMode TestMode = ETestMode::Target;
    TString VerboseLevel;

    // connection options
    TString Host = "localhost";
    ui32 Port = 1234;
    ui32 Backlog = 10;
    ui32 QueueSize = 256;
    ui32 SendQueueSize = 256;
    ui32 RecvQueueSize = 256;
    ui32 PollerThreads = 1;
    EWaitMode WaitMode = EWaitMode::Poll;
    ui32 ConnectTimeout = 5;
    ui8 Tos = 0;
    TString SourceInterface;
    bool VerbsQP = false;
    ui32 ResolveTimeout = 10000;
    ui32 FlushTimeout = 10000;
    ui8 QpRetryCount = 7;
    ui8 QpRnrRetryCount = 7;
    ui8 QpTimeout = 0;
    ui8 QpMinRnrTimer = 0;
    bool UseMemoryWindows = false;
    ui32 MemoryWindowsPoolSize = 0;
    ui32 MaxEagerRequestBytes = 0;
    ui32 MaxEagerResponseBytes = 0;
    ui16 MaxInlineRequestBytes = 0;
    ui16 MaxInlineResponseBytes = 0;

    // storage options
    EStorageKind StorageKind = EStorageKind::Null;
    TString StoragePath;
    ui32 BlockSize = 4_KB;
    ui32 BlocksCount = 1024*1024;

    // test options
    ui32 MaxIoDepth = 1;
    ui32 MinBlocksCount = 1;
    ui32 MaxBlocksCount = 1;
    ui32 WriteRate = 50;
    TDuration TestDuration;

    ui32 ThreadPool = 0;

    // request tracing
    TString TracePath;
    ui32 TraceRate = 1;

    NCloud::NStorage::NRdma::TBufferPoolConfig BufferPool;

    void Parse(int argc, char** argv);
};

}   // namespace NCloud::NBlockStore
