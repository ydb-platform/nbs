#include "tablet_state_impl.h"

#include "helpers.h"

#include <cloud/filestore/libs/storage/model/utils.h>

namespace NCloud::NFileStore::NStorage {

namespace
{

ui64 SizeSum(const TString& v1, const TString& v2)
{
    return v1.size() + v2.size();
}

ui64 SizeDiff(const TString& v1, const TString& v2)
{
    return v1.size() - v2.size();
}

} // namespace

////////////////////////////////////////////////////////////////////////////////
// Nodes

void TIndexTabletState::UpdateUsedBlocksCount(
    IIndexTabletDatabase& db,
    ui64 currentSize,
    ui64 prevSize)
{
    i64 delta = GetBlocksDifference(prevSize, currentSize, GetBlockSize());
    if (delta > 0) {
        IncrementUsedBlocksCount(db, delta);
    } else if (delta < 0) {
        DecrementUsedBlocksCount(db, -delta);
    }
}

void TIndexTabletState::CreateNodeWithId(
    IIndexTabletDatabase& db,
    ui64 nodeId,
    ui64 commitId,
    const NProto::TNode& attrs)
{
    db.WriteNode(nodeId, commitId, attrs);
    IncrementUsedNodesCount(db);

    // so far symlink node has size
    UpdateUsedBlocksCount(db, attrs.GetSize(), 0);

    UpdateQuotaUsage(
        db,
        attrs.GetQuotaId(),
        static_cast<i64>(attrs.GetSize()),
        1);
}

ui64 TIndexTabletState::CreateNode(
    IIndexTabletDatabase& db,
    ui64 commitId,
    const NProto::TNode& attrs)
{
    const ui64 nodeId =
        ShardedId(IncrementLastNodeId(db), GetFileSystem().GetShardNo());

    CreateNodeWithId(db, nodeId, commitId, attrs);

    return nodeId;
}

void TIndexTabletState::UpdateNode(
    IIndexTabletDatabase& db,
    TVector<NProto::TFileSystemEvent>& fileSystemEvents,
    ui64 nodeId,
    ui64 minCommitId,
    ui64 maxCommitId,
    const NProto::TNode& attrs,
    const NProto::TNode& prevAttrs)
{
    //
    // Any attr change produces InvalidateNode, including the time-only ones:
    // the file MTime/CTime upon writes and the parent directory MTime/CTime
    // upon CreateNode/UnlinkNode/RenameNode - the clients cache the
    // timestamps as well.
    //

    AddInvalidateNodeEvent(fileSystemEvents, nodeId);

    UpdateUsedBlocksCount(db, attrs.GetSize(), prevAttrs.GetSize());

    const ui32 prevQuotaId = prevAttrs.GetQuotaId();
    const ui32 newQuotaId = attrs.GetQuotaId();
    if (prevQuotaId == newQuotaId) {
        const i64 sizeDelta = static_cast<i64>(attrs.GetSize())
            - static_cast<i64>(prevAttrs.GetSize());
        UpdateQuotaUsage(db, newQuotaId, sizeDelta, 0);
    } else {
        // The node's QuotaId itself changed (attach/detach/reattach) - move
        // its full usage from the old bucket to the new one rather than
        // just applying the size delta to a single quota.
        UpdateQuotaUsage(
            db,
            prevQuotaId,
            -static_cast<i64>(prevAttrs.GetSize()),
            -1);
        UpdateQuotaUsage(
            db,
            newQuotaId,
            static_cast<i64>(attrs.GetSize()),
            1);
    }

    ui64 checkpointId = Impl->Checkpoints.FindCheckpoint(nodeId, minCommitId);
    if (checkpointId == InvalidCommitId) {
        // in-place update. The new version starts at maxCommitId, so that the
        // node's CommitId points to its last modification.
        // TODO(#5953): get rid of the special case for the root node. Older
        // versions read it at CommitId 0 upon tablet start, so it should stay
        // there until newer versions no longer need it
        db.WriteNode(
            nodeId,
            nodeId == RootNodeId ? minCommitId : maxCommitId,
            attrs);
    } else {
        // copy-on-write update
        db.WriteNode(nodeId, maxCommitId, attrs);
        db.WriteNodeVer(nodeId, checkpointId, maxCommitId, prevAttrs);

        AddCheckpointNode(db, checkpointId, nodeId);
    }
}

NProto::TError TIndexTabletState::RemoveNode(
    IIndexTabletDatabase& db,
    TVector<NProto::TFileSystemEvent>& fileSystemEvents,
    const INodeIndexTabletDatabase::TNode& node,
    ui64 minCommitId,
    ui64 maxCommitId)
{
    // SymLinks have size (equal to TargetPath) but store no real data so there
    // is no need to write deletion markers upon SymLink removal
    if (!node.Attrs.GetSymLink()) {
        auto e = Truncate(
            db,
            node.NodeId,
            maxCommitId,
            node.Attrs.GetSize(),
            0);

        if (HasError(e)) {
            return e;
        }
    }

    db.DeleteNode(node.NodeId);
    DecrementUsedNodesCount(db);

    AddInvalidateNodeEvent(fileSystemEvents, node.NodeId);

    UpdateUsedBlocksCount(db, 0, node.Attrs.GetSize());

    UpdateQuotaUsage(
        db,
        node.Attrs.GetQuotaId(),
        -static_cast<i64>(node.Attrs.GetSize()),
        -1);

    ui64 checkpointId = Impl->Checkpoints.FindCheckpoint(node.NodeId, minCommitId);
    if (checkpointId != InvalidCommitId) {
        // keep history version
        db.WriteNodeVer(node.NodeId, checkpointId, maxCommitId, node.Attrs);
        AddCheckpointNode(db, checkpointId, node.NodeId);
    }

    return {};
}

bool TIndexTabletState::UnlinkDestroysNode(
    const INodeIndexTabletDatabase::TNode& node) const
{
    return node.Attrs.GetLinks() <= 1 && !HasOpenHandles(node.NodeId);
}

NProto::TError TIndexTabletState::UnlinkNode(
    IIndexTabletDatabase& db,
    TVector<NProto::TFileSystemEvent>& fileSystemEvents,
    ui64 parentNodeId,
    const TString& name,
    const INodeIndexTabletDatabase::TNode& node,
    ui64 minCommitId,
    ui64 maxCommitId,
    bool removeNodeRef,
    bool deferDestruction)
{
    const bool destroysNode = UnlinkDestroysNode(node);

    if (!destroysNode || deferDestruction) {
        auto attrs = CopyAttrs(node.Attrs, E_CM_CMTIME | E_CM_UNREF);
        UpdateNode(
            db,
            fileSystemEvents,
            node.NodeId,
            minCommitId,
            maxCommitId,
            attrs,
            node.Attrs);

        if (destroysNode) {
            AddDeferredNodeDestruction(db, node.NodeId);
        }
    } else {
        auto e = RemoveNode(
            db,
            fileSystemEvents,
            node,
            minCommitId,
            maxCommitId);

        if (HasError(e)) {
            return e;
        }
    }
    if (!removeNodeRef) {
        // do not remove node ref
        return {};
    }

    RemoveNodeRef(
        db,
        fileSystemEvents,
        parentNodeId,
        minCommitId,
        maxCommitId,
        name,
        node.NodeId,
        "", // shardId
        "" // shardNodeName
    );

    return {};
}

void TIndexTabletState::UnlinkExternalNode(
    IIndexTabletDatabase& db,
    TVector<NProto::TFileSystemEvent>& fileSystemEvents,
    ui64 parentNodeId,
    const TString& name,
    const TString& shardId,
    const TString& shardNodeName,
    ui64 minCommitId,
    ui64 maxCommitId)
{
    RemoveNodeRef(
        db,
        fileSystemEvents,
        parentNodeId,
        minCommitId,
        maxCommitId,
        name,
        InvalidNodeId, // prevChildNodeId
        shardId,
        shardNodeName);
}

bool TIndexTabletState::ReadNode(
    INodeIndexTabletDatabase& db,
    ui64 nodeId,
    ui64 commitId,
    TMaybe<INodeIndexTabletDatabase::TNode>& node)
{
    bool ready = db.ReadNode(nodeId, commitId, node);

    if (ready && node) {
        // fast path
        return true;
    }

    ui64 checkpointId = Impl->Checkpoints.FindCheckpoint(nodeId, commitId);
    if (checkpointId != InvalidCommitId) {
        // there could be history versions
        if (!db.ReadNodeVer(nodeId, commitId, node)) {
            ready = false;
        }
    }

    return ready;
}

void TIndexTabletState::RewriteNode(
    IIndexTabletDatabase& db,
    ui64 nodeId,
    ui64 minCommitId,
    ui64 maxCommitId,
    const NProto::TNode& attrs)
{
    ui64 checkpointId = Impl->Checkpoints.FindCheckpoint(nodeId, minCommitId);
    if (checkpointId != InvalidCommitId) {
        // keep history version
        db.WriteNodeVer(nodeId, checkpointId, maxCommitId, attrs);

        AddCheckpointNode(db, checkpointId, nodeId);
    } else {
        // no need this version any more
        db.DeleteNodeVer(nodeId, minCommitId);
    }
}

void TIndexTabletState::WriteOrphanNode(
    IIndexTabletDatabase& db,
    const TString& message,
    ui64 nodeId)
{
    ReportGeneratedOrphanNode(message);
    db.WriteOrphanNode(nodeId);
    Impl->OrphanNodeIds.insert(nodeId);
}

void TIndexTabletState::AddDeferredNodeDestruction(
    IIndexTabletDatabase& db,
    ui64 nodeId)
{
    db.WriteDeferredNodeDestruction(nodeId);
    Impl->DeferredNodeDestructionIds.insert(nodeId);
}

void TIndexTabletState::RemoveDeferredNodeDestruction(
    IIndexTabletDatabase& db,
    ui64 nodeId)
{
    db.DeleteDeferredNodeDestruction(nodeId);
    Impl->DeferredNodeDestructionIds.erase(nodeId);
}

bool TIndexTabletState::HasDeferredNodeDestruction(ui64 nodeId) const
{
    return Impl->DeferredNodeDestructionIds.contains(nodeId);
}

ui64 TIndexTabletState::GetDeferredNodeDestructionCount() const
{
    return Impl->DeferredNodeDestructionIds.size();
}

TVector<ui64> TIndexTabletState::GetDeferredNodeDestructionIds(
    ui64 maxCount) const
{
    TVector<ui64> nodeIds;
    nodeIds.reserve(
        Min<ui64>(maxCount, Impl->DeferredNodeDestructionIds.size()));

    for (const ui64 nodeId: Impl->DeferredNodeDestructionIds) {
        if (nodeIds.size() >= maxCount) {
            break;
        }

        nodeIds.push_back(nodeId);
    }

    return nodeIds;
}

bool TIndexTabletState::HasPendingNodeCreateInShard(const TString& nodeName) const
{
    return Impl->PendingNodeCreateInShardNames.contains(nodeName);
}

void TIndexTabletState::StartNodeCreateInShard(const TString& nodeName)
{
    Impl->PendingNodeCreateInShardNames.insert(nodeName);
}

void TIndexTabletState::EndNodeCreateInShard(const TString& nodeName)
{
    Impl->PendingNodeCreateInShardNames.erase(nodeName);
}


////////////////////////////////////////////////////////////////////////////////
// NodeAttrs

ui64 TIndexTabletState::CreateNodeAttr(
    IIndexTabletDatabase& db,
    TVector<NProto::TFileSystemEvent>& fileSystemEvents,
    ui64 nodeId,
    ui64 commitId,
    const TString& name,
    const TString& value)
{
    ui64 version = IncrementLastXAttr(db);
    db.WriteNodeAttr(nodeId, commitId, name, value, version);

    IncrementAttrsUsedBytesCount(db, SizeSum(name, value));

    //
    // The clients may have cached the absence of the attribute.
    //

    AddInvalidateNodeXAttrEvent(fileSystemEvents, nodeId, name);

    return version;
}

ui64 TIndexTabletState::UpdateNodeAttr(
    IIndexTabletDatabase& db,
    TVector<NProto::TFileSystemEvent>& fileSystemEvents,
    ui64 nodeId,
    ui64 minCommitId,
    ui64 maxCommitId,
    const TIndexTabletDatabase::TNodeAttr& attr,
    const TString& newValue)
{
    ui64 version = IncrementLastXAttr(db);
    ui64 checkpointId = Impl->Checkpoints.FindCheckpoint(nodeId, minCommitId);
    if (checkpointId == InvalidCommitId) {
        // simple in-place update
        db.WriteNodeAttr(nodeId, minCommitId, attr.Name, newValue, version);
    } else {
        // copy-on-write update
        db.WriteNodeAttr(nodeId, maxCommitId, attr.Name, newValue, version);
        db.WriteNodeAttrVer(
            nodeId,
            checkpointId,
            maxCommitId,
            attr.Name,
            attr.Value,
            attr.Version);

        AddCheckpointNode(db, checkpointId, nodeId);
    }

    if (newValue.size() > attr.Value.size()) {
        IncrementAttrsUsedBytesCount(db, SizeDiff(newValue, attr.Value));
    } else {
        DecrementAttrsUsedBytesCount(db, SizeDiff(attr.Value, newValue));
    }

    AddInvalidateNodeXAttrEvent(fileSystemEvents, nodeId, attr.Name);

    return version;
}

void TIndexTabletState::RemoveNodeAttr(
    IIndexTabletDatabase& db,
    TVector<NProto::TFileSystemEvent>& fileSystemEvents,
    ui64 nodeId,
    ui64 minCommitId,
    ui64 maxCommitId,
    const TIndexTabletDatabase::TNodeAttr& attr)
{
    db.DeleteNodeAttr(nodeId, attr.Name);

    ui64 checkpointId = Impl->Checkpoints.FindCheckpoint(nodeId, minCommitId);
    if (checkpointId != InvalidCommitId) {
        // keep history version
        db.WriteNodeAttrVer(
            nodeId,
            checkpointId,
            maxCommitId,
            attr.Name,
            attr.Value,
            attr.Version);

        AddCheckpointNode(db, checkpointId, nodeId);
    }

    DecrementAttrsUsedBytesCount(db, SizeSum(attr.Name, attr.Value));

    AddInvalidateNodeXAttrEvent(fileSystemEvents, nodeId, attr.Name);
}

bool TIndexTabletState::ReadNodeAttr(
    INodeIndexTabletDatabase& db,
    ui64 nodeId,
    ui64 commitId,
    const TString& name,
    TMaybe<TIndexTabletDatabase::TNodeAttr>& attr)
{
    bool ready = db.ReadNodeAttr(nodeId, commitId, name, attr);

    if (ready && attr) {
        // fast path
        return true;
    }

    ui64 checkpointId = Impl->Checkpoints.FindCheckpoint(nodeId, commitId);
    if (checkpointId != InvalidCommitId) {
        // there could be history versions
        if (!db.ReadNodeAttrVer(nodeId, commitId, name, attr)) {
            ready = false;
        }
    }

    return ready;
}

bool TIndexTabletState::ReadNodeAttrs(
    INodeIndexTabletDatabase& db,
    ui64 nodeId,
    ui64 commitId,
    TVector<TIndexTabletDatabase::TNodeAttr>& attrs)
{
    bool ready = db.ReadNodeAttrs(nodeId, commitId, attrs);

    ui64 checkpointId = Impl->Checkpoints.FindCheckpoint(nodeId, commitId);
    if (checkpointId != InvalidCommitId) {
        // there could be history versions
        if (!db.ReadNodeAttrVers(nodeId, commitId, attrs)) {
            ready = false;
        }
    }

    return ready;
}

void TIndexTabletState::RewriteNodeAttr(
    IIndexTabletDatabase& db,
    ui64 nodeId,
    ui64 minCommitId,
    ui64 maxCommitId,
    const TIndexTabletDatabase::TNodeAttr& attr)
{
    ui64 checkpointId = Impl->Checkpoints.FindCheckpoint(nodeId, minCommitId);
    if (checkpointId != InvalidCommitId) {
        // keep history version
        db.WriteNodeAttrVer(
            nodeId,
            checkpointId,
            maxCommitId,
            attr.Name,
            attr.Value,
            attr.Version);

        AddCheckpointNode(db, checkpointId, nodeId);
    } else {
        // no need this version any more
        db.DeleteNodeAttrVer(nodeId, minCommitId, attr.Name);
    }
}

////////////////////////////////////////////////////////////////////////////////
// HasXAttrs

void TIndexTabletState::WriteHasXAttrs(
    IIndexTabletDatabase& db,
    const TIndexTabletState::EHasXAttrs hasXAttrs)
{
    SetHasXAttrs(db, static_cast<ui64>(hasXAttrs));
}

namespace {

////////////////////////////////////////////////////////////////////////////////
// Functions that compress and decompress NodeRefs

inline void TryToEncodeShardId(
    const TString& mainFsId,
    INodeIndexTabletDatabase::TNodeRef& nodeRef)
{
    if (!nodeRef.TryToEncodeShardId(mainFsId)) {
        ReportMalformedShardNodeRef(
            TStringBuilder()
            << "ShardId: " << nodeRef.ShardId.Quote()
            << ", ShardNodeName: " << nodeRef.ShardNodeName.Quote());
    }
}

inline bool TryToDecodeShardId(
    const TString& mainFsId,
    INodeIndexTabletDatabase::TNodeRef& nodeRef)
{
    if (!nodeRef.TryToDecodeShardId(mainFsId)) {
        // This is a kind of impossible situation meaning that data in
        // the table is corrupted
        ReportMalformedEncodedShardNodeRef(
            TStringBuilder()
            << "Filesystem: " << mainFsId
            << ", encoded ShardId: " << nodeRef.ShardId.Quote()
            << ", encoded ShardNodeName: " << nodeRef.ShardNodeName.Quote());

        return false;
    }

    return true;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////
// NodeRefs

void TIndexTabletState::CreateNodeRef(
    IIndexTabletDatabase& db,
    TVector<NProto::TFileSystemEvent>& fileSystemEvents,
    ui64 nodeId,
    ui64 commitId,
    const TString& childName,
    ui64 childNodeId,
    const TString& shardId,
    const TString& shardNodeName,
    bool markExhaustive)
{
    INodeIndexTabletDatabase::TNodeRef nodeRef {
        .NodeId = nodeId,
        .Name = childName,
        .ChildNodeId = childNodeId,
        .ShardId = shardId,
        .ShardNodeName = shardNodeName,
        .MinCommitId = commitId,
        .MaxCommitId = InvalidCommitId
    };

    if (GetCompressNodeRef()) {
        TryToEncodeShardId(GetMainFileSystemId(), nodeRef);
    }

    db.WriteNodeRef(nodeRef, markExhaustive);

    AddInvalidateNodeRefEvent(fileSystemEvents, nodeId, childName);
}

void TIndexTabletState::RemoveNodeRef(
    IIndexTabletDatabase& db,
    TVector<NProto::TFileSystemEvent>& fileSystemEvents,
    ui64 nodeId,
    ui64 minCommitId,
    ui64 maxCommitId,
    const TString& childName,
    ui64 prevChildNodeId,
    const TString& shardId,
    const TString& shardNodeName)
{
    db.DeleteNodeRef(nodeId, childName);

    AddInvalidateNodeRefEvent(fileSystemEvents, nodeId, childName);

    ui64 checkpointId = Impl->Checkpoints.FindCheckpoint(nodeId, minCommitId);
    if (checkpointId != InvalidCommitId) {
        // keep history version
        db.WriteNodeRefVer(
            nodeId,
            checkpointId,
            maxCommitId,
            childName,
            prevChildNodeId,
            shardId,
            shardNodeName);

        AddCheckpointNode(db, checkpointId, nodeId);
    }
}

bool TIndexTabletState::ReadNodeRef(
    INodeIndexTabletDatabase& db,
    ui64 nodeId,
    ui64 commitId,
    const TString& name,
    TMaybe<INodeIndexTabletDatabase::TNodeRef>& ref)
{
    bool ready = db.ReadNodeRef(nodeId, commitId, name, ref);

    if (ref && !TryToDecodeShardId(GetMainFileSystemId(), ref.GetRef())) {
        ref.Clear();
    }

    if (ready && ref) {
        // fast path
        return true;
    }

    ui64 checkpointId = Impl->Checkpoints.FindCheckpoint(nodeId, commitId);
    if (checkpointId != InvalidCommitId) {
        // there could be history versions
        if (!db.ReadNodeRefVer(nodeId, commitId, name, ref)) {
            ready = false;
        }
    }

    return ready;
}

bool TIndexTabletState::ReadNodeRefs(
    INodeIndexTabletDatabase& db,
    ui64 nodeId,
    ui64 commitId,
    const TString& cookie,
    TVector<INodeIndexTabletDatabase::TNodeRef>& refs,
    ui32 maxBytes,
    TString* next,
    bool noAutoPrecharge,
    NProto::EListNodesSizeMode sizeMode)
{
    bool ready = db.ReadNodeRefs(
        nodeId,
        commitId,
        cookie,
        refs,
        maxBytes,
        next,
        nullptr, // skippedRefs
        noAutoPrecharge,
        sizeMode);

    std::erase_if(
        refs,
        [this](INodeIndexTabletDatabase::TNodeRef& ref)
        { return !TryToDecodeShardId(GetMainFileSystemId(), ref); });

    ui64 checkpointId = Impl->Checkpoints.FindCheckpoint(nodeId, commitId);
    if (checkpointId != InvalidCommitId) {
        // there could be history versions
        if (!db.ReadNodeRefVers(nodeId, commitId, refs)) {
            ready = false;
        }
    }

    return ready;
}

bool TIndexTabletState::ReadNodeRefsAtMost(
    INodeIndexTabletDatabase& db,
    ui64 startNodeId,
    const TString& startCookie,
    ui64 maxCount,
    TVector<INodeIndexTabletDatabase::TNodeRef>& refs,
    ui64& nextNodeId,
    TString& nextCookie)
{
    bool ready = db.ReadNodeRefsAtMost(
        startNodeId,
        startCookie,
        maxCount,
        refs,
        nextNodeId,
        nextCookie);

    std::erase_if(
        refs,
        [this](INodeIndexTabletDatabase::TNodeRef& ref)
        { return !TryToDecodeShardId(GetMainFileSystemId(), ref); });

    return ready;
}

bool TIndexTabletState::PrechargeNodeRefs(
    INodeIndexTabletDatabase& db,
    ui64 nodeId,
    const TString& cookie,
    ui64 rowsToPrecharge,
    ui64 bytesToPrecharge)
{
    return db
        .PrechargeNodeRefs(nodeId, cookie, rowsToPrecharge, bytesToPrecharge);
}

bool TIndexTabletState::PrechargeNodeRefsFrom(
    INodeIndexTabletDatabase& db,
    ui64 startNodeId,
    const TString& startCookie,
    ui64 rowsToPrecharge,
    ui64 bytesToPrecharge)
{
    return db.PrechargeNodeRefsFrom(
        startNodeId,
        startCookie,
        rowsToPrecharge,
        bytesToPrecharge);
}

void TIndexTabletState::RewriteNodeRef(
    IIndexTabletDatabase& db,
    ui64 nodeId,
    ui64 minCommitId,
    ui64 maxCommitId,
    const TString& childName,
    ui64 childNodeId,
    const TString& shardId,
    const TString& shardNodeName)
{
    ui64 checkpointId = Impl->Checkpoints.FindCheckpoint(nodeId, minCommitId);
    if (checkpointId != InvalidCommitId) {
        // keep history version
        db.WriteNodeRefVer(
            nodeId,
            checkpointId,
            maxCommitId,
            childName,
            childNodeId,
            shardId,
            shardNodeName);

        AddCheckpointNode(db, checkpointId, nodeId);
    } else {
        // no need this version any more
        db.DeleteNodeRefVer(nodeId, minCommitId, childName);
    }
}

bool TIndexTabletState::TryLockNodeRef(TNodeRefKey key)
{
    return Impl->LockedNodeRefs.emplace(std::move(key)).second;
}

bool TIndexTabletState::UnlockNodeRef(const TNodeRefKey& key)
{
    // Note that in some cases it is expected that the key is not present in
    // LockedNodeRefs (e.g. upon self-rename, we may lock the node ref once, but
    // then try to unlock it twice)
    return Impl->LockedNodeRefs.erase(key) != 0;
}

bool TIndexTabletState::IsNodeRefLocked(const TNodeRefKey& key) const
{
    return Impl->LockedNodeRefs.contains(key);
}

void TIndexTabletState::EnqueueNodeRefWaiter(
    TNodeRefKey key,
    THolder<NActors::IEventHandle> request,
    TRequestInfoPtr requestInfo)
{
    Impl->NodeRefWaiters[std::move(key)].push_back(
        {std::move(request), requestInfo});
}

std::pair<THolder<NActors::IEventHandle>, TRequestInfoPtr>
TIndexTabletState::PopNodeRefWaiter(const TNodeRefKey& key)
{
    auto it = Impl->NodeRefWaiters.find(key);
    if (it == Impl->NodeRefWaiters.end()) {
        return {};
    }

    auto& queue = it->second;
    auto request = std::move(queue.front());
    queue.pop_front();
    if (queue.empty()) {
        Impl->NodeRefWaiters.erase(it);
    }
    return request;
}

void TIndexTabletState::VisitNodeRefLocks(
    const TNodeRefLockVisitor& visitor) const
{
    for (const auto& x: Impl->LockedNodeRefs) {
        visitor(x);
    }
}

////////////////////////////////////////////////////////////////////////////////

INodeIndexTabletDatabase* TIndexTabletState::AccessInMemoryIndexState()
{
    return Impl->InMemoryIndexState.get();
}

void TIndexTabletState::UpdateInMemoryIndexState(
    const TVector<IInMemoryIndexState::TIndexStateRequest>& nodeUpdates)
{
    Impl->InMemoryIndexState->UpdateState(nodeUpdates);
}

void TIndexTabletState::StartNodeSizeUpdate(ui64 nodeId)
{
    ++Impl->NodeId2InFlightSizeUpdates[nodeId];
}

void TIndexTabletState::EndNodeSizeUpdate(ui64 nodeId)
{
    auto it = Impl->NodeId2InFlightSizeUpdates.find(nodeId);
    TABLET_VERIFY_C(
        it != Impl->NodeId2InFlightSizeUpdates.end() && it->second > 0,
        "nodeId: " << nodeId);

    if (--it->second == 0) {
        Impl->NodeId2InFlightSizeUpdates.erase(it);
    }
}

bool TIndexTabletState::HasPendingNodeSizeUpdate(ui64 nodeId) const
{
    return Impl->NodeId2InFlightSizeUpdates.contains(nodeId);
}

void TIndexTabletState::MarkNodeRefsLoadComplete()
{
    Impl->InMemoryIndexState->MarkNodeRefsLoadComplete();
}

void TIndexTabletState::MarkNodeRefsExhaustive(ui64 nodeId)
{
    Impl->InMemoryIndexState->MarkNodeRefsExhaustive(nodeId);
}

TInMemoryIndexStateStats TIndexTabletState::GetInMemoryIndexStateStats() const
{
    return Impl->InMemoryIndexState->GetStats();
}

////////////////////////////////////////////////////////////////////////////////
// FileSystemEvents

void TIndexTabletState::AddInvalidateNodeEvent(
    TVector<NProto::TFileSystemEvent>& fileSystemEvents,
    ui64 nodeId)
{
    if (!FileSystemEventsEnabled) {
        return;
    }

    NProto::TFileSystemEvent event;
    event.MutableInvalidateNode()->SetNodeId(nodeId);
    fileSystemEvents.push_back(std::move(event));
}

void TIndexTabletState::AddInvalidateNodeRefEvent(
    TVector<NProto::TFileSystemEvent>& fileSystemEvents,
    ui64 nodeId,
    const TString& name)
{
    if (!FileSystemEventsEnabled || IsShardInternalNodeRef(nodeId)) {
        return;
    }

    NProto::TFileSystemEvent event;
    auto* invalidate = event.MutableInvalidateNodeRef();
    invalidate->SetNodeId(nodeId);
    invalidate->SetName(name);
    fileSystemEvents.push_back(std::move(event));
}

void TIndexTabletState::AddInvalidateNodeXAttrEvent(
    TVector<NProto::TFileSystemEvent>& fileSystemEvents,
    ui64 nodeId,
    const TString& name)
{
    if (!FileSystemEventsEnabled) {
        return;
    }

    NProto::TFileSystemEvent event;
    auto* invalidate = event.MutableInvalidateNodeXAttr();
    invalidate->SetNodeId(nodeId);
    invalidate->SetName(name);
    fileSystemEvents.push_back(std::move(event));
}

}   // namespace NCloud::NFileStore::NStorage
