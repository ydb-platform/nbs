#include "shard_impl.h"

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 LoadRequestPageCount = 256;

}   // namespace

////////////////////////////////////////////////////////////////////////////////

NProto::TError THashTableIndexShardImpl::Init()
{
    auto [lastLsn, error] = Storage->Init(Generation);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "Init::Storage.Init error=%s",
            FormatError(error).c_str());
        return error;
    }

    PageStore->InitLastLsn(lastLsn);
    Initialized = true;

    error = CheckFormat();
    if (HasError(error)) {
        // TODO(#6958): return original error as soon as the client (tablet)
        // is ready
        return MakeError(S_FALSE);
    }

    error = LoadComponents();
    if (HasError(error)) {
        return error;
    }

    TVector<ui64> nodeIds;
    error = Nodes.CollectNodesForCleanup(&nodeIds);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[F=%s] Init::Nodes.CollectNodesForCleanup error=%s",
            FileSystemId.c_str(),
            FormatError(error).c_str());
        return error;
    }

    {
        std::lock_guard g(CleanupMutex);
        for (const ui64 nodeId: nodeIds) {
            CleanupNodeIds.push_back(nodeId);
        }
    }

    error = LoadDupCache();
    if (HasError(error)) {
        return error;
    }

    Ready = true;
    CleanupWakeup.set();

    return {};
}

void THashTableIndexShardImpl::TearDown()
{
    Ready = false;

    StopCleanup();
    Storage->TearDown();

    if (CleanupStarted) {
        CleanupExited.wait();
    }
}

NProto::TError THashTableIndexShardImpl::LoadComponents()
{
    std::lock_guard g(LayoutMutex);

    for (auto& c: Layout) {
        if (!c.LoadUponInit) {
            continue;
        }

        const ui64 firstPageNo = c.OffsetBytes / PageSize;
        const ui64 pageCount = c.SizeBytes / PageSize;

        for (ui64 i = 0; i < pageCount; i += LoadRequestPageCount) {
            auto error = PageStore->LoadPages(
                firstPageNo + i,
                Min(LoadRequestPageCount, pageCount - i));
            if (HasError(error)) {
                SILK_LOG(
                    LogLevel(error),
                    "[F=%s] LoadComponents::LoadPages component=%s"
                    " firstPageNo=%lu error=%s",
                    FileSystemId.c_str(),
                    c.Name.c_str(),
                    firstPageNo + i,
                    FormatError(error).c_str());
                return error;
            }
        }
    }

    return {};
}

NProto::TError THashTableIndexShardImpl::CheckFormat()
{
    auto lc = MakeLoggingContext();

    TWriteContext writeContext;
    TWriteContextGuard wcg(writeContext, *PageStore);
    wcg.Init();

    {
        std::lock_guard g(LayoutMutex);

        for (auto& c: Layout) {
            if (!c.Component) {
                continue;
            }

            auto error = c.Component->CheckFormat(writeContext);
            if (HasError(error)) {
                SILK_ERROR(
                    "[%s] CheckFormat::{%s} error=%s",
                    lc.Describe().c_str(),
                    c.Component->Describe().c_str(),
                    FormatError(error).c_str());
                wcg.Rollback();
                return error;
            }
        }

        wcg.Link();
    }

    auto pages = CollectPages(writeContext);
    auto error = Storage->WriteLogRecord(
        std::move(writeContext.Headers),
        writeContext.ExtractPageGroups(),
        writeContext.GetLink());
    if (HasError(error)) {
        SILK_ERROR(
            "[%s] CheckFormat::WriteLogRecord error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());

        PageStore->RollbackPages(writeContext.Lsn, pages);
        return error;
    }

    SILK_INFO("[%s] CheckFormat complete", lc.Describe().c_str());

    PageStore->CommitPages(writeContext.Lsn, pages);
    return {};
}

NProto::TError THashTableIndexShardImpl::Format()
{
    auto error = CheckInitialized();
    if (HasError(error)) {
        return error;
    }

    //
    // The whole format runs under Mutex - no other shard op can
    // interleave with it.
    //

    std::lock_guard g(Mutex);

    //
    // The layout covers all the pages this shard may ever touch: the
    // metadata structures and the data region which takes the rest of
    // ExpectedGroupCapacity.
    //

    ui64 totalPageCount = 0;
    for (const auto& c: Layout) {
        totalPageCount = Max(
            totalPageCount,
            (c.OffsetBytes + c.SizeBytes) / PageSize);
    }

    SILK_INFO(
        "[F=%s] Format: wiping %lu pages",
        FileSystemId.c_str(),
        totalPageCount);

    constexpr ui64 WipeBatchPageCount = 256;

    for (ui64 batchStart = 0; batchStart < totalPageCount;
            batchStart += WipeBatchPageCount)
    {
        const ui64 batchEnd =
            Min(batchStart + WipeBatchPageCount, totalPageCount);

        TWriteContext writeContext;
        TWriteContextGuard wcg(writeContext, *PageStore);
        wcg.Init();

        for (ui64 pageNo = batchStart; pageNo < batchEnd; ++pageNo) {
            TBuffer zeroPage;
            zeroPage.Fill(0, PageSize);
            error = PageStore->WritePage(
                writeContext.Lsn,
                pageNo,
                std::move(zeroPage),
                writeContext.PageGroups);
            if (HasError(error)) {
                SILK_ERROR(
                    "[F=%s] Format::WritePage pageNo=%lu error=%s",
                    FileSystemId.c_str(),
                    pageNo,
                    FormatError(error).c_str());
                return error;
            }
        }

        wcg.Link();

        auto pages = CollectPages(writeContext);
        error = Storage->WriteLogRecord(
            std::move(writeContext.Headers),
            writeContext.ExtractPageGroups(),
            writeContext.GetLink());
        if (HasError(error)) {
            SILK_ERROR(
                "[F=%s] Format::WriteLogRecord error=%s",
                FileSystemId.c_str(),
                FormatError(error).c_str());
            PageStore->RollbackPages(writeContext.Lsn, pages);
            return error;
        }

        PageStore->CommitPages(writeContext.Lsn, pages);

        //
        // Dropping the batch from the page cache right away - otherwise
        // the cache would grow to the whole group capacity by the end of
        // the wipe.
        //

        error = PageStore->Clear();
        if (HasError(error)) {
            SILK_ERROR(
                "[F=%s] Format::PageStore.Clear error=%s",
                FileSystemId.c_str(),
                FormatError(error).c_str());
            return error;
        }
    }

    //
    // Everything on the storage side is zero now - drop all cached
    // in-memory state so subsequent operations observe the empty shard.
    //

    InitDataStructures();

    error = CheckFormat();
    if (HasError(error)) {
        SILK_ERROR(
            "[F=%s] CheckFormat failed: %s",
            FileSystemId.c_str(),
            FormatError(error).c_str());
        return error;
    }

    Ready = true;
    CleanupWakeup.set();

    SILK_INFO("[F=%s] Format complete", FileSystemId.c_str());
    return {};
}

}   // namespace NCloud::NFastShard
