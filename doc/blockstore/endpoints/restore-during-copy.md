# Restoring a vhost endpoint during a volume copy

A VM connects to its volume through a [vhost endpoint](endpoints.md#restoring-endpoints). NBS saves the socket path and the logical volume ID, `"disk"`. When NBS restarts, it must reopen the socket and decide **which physical volume should serve the VM**. During a copy that can be `"disk"` or `"disk-copy"`.

## What exists at restart

A **cell** is a shard of the volume catalog. The endpoint server and both volumes in the diagram are in **Cell A**. Cells B and C hold neither volume. They take part in discovery when enabled. All copying happens inside A.

The link is in `Preparing`. The **leader** serves the VM's reads and writes while the **follower** receives the copy. When the copy finishes, the follower takes over as leader. This change of roles is called **handover**.

| Copy direction | Leader serving the VM | Follower receiving data | Follower’s `source-disk-id` tag |
| --- | --- | --- | --- |
| Forward | `"disk"` | `"disk-copy"` | `"disk"` |
| Reverse | `"disk-copy"` | `"disk"` | `"disk-copy"` |

In the reverse case, looking up `"disk"` **succeeds**, but the volume with that name is still receiving data. The local catalog normally tries `"disk-copy"` only if `"disk"` is missing. Finding the follower prevents that fallback. If the multi-cell lookup simply discarded the tagged volume, all three cells would appear to have no match and the endpoint would stay offline.

## Which volume should the client use?

- **`source-disk-id` tells NBS where the data comes from.** This tag belongs to the follower. During lookup, NBS can use it to find the source. When the follower takes over, NBS removes the tag before deleting the old source.
- **`PrincipalDiskId` tells the client where to send I/O.** This field in the `MountVolume` response names the volume to switch to. An empty field means NBS requests no session switch.

For example, during a reverse copy, `MountVolume("disk")` can return `PrincipalDiskId="disk-copy"`. The client switches to `"disk-copy"`, which is still serving reads and writes. After handover, a remount of the old source can return `PrincipalDiskId="disk"`, directing the client back to `"disk"`.

## One request, four paths

The endpoint manager loads the saved request and calls `StartEndpoint("disk")`. The session manager then calls `DescribeVolume("disk")` on the cell manager. **The input is identical in all four cases.** The first decision is whether to query peer cells. The copy direction determines which volume carries the tag.

Follow paths **1–2** for local lookup or **3–4** for multi-cell lookup. The diagram assumes one host per cell, a non-exact initial request and the default retry policy. A **missing volume** and a **missing tag** lead to different actions. If the host cannot find `"disk-copy"` and no other host succeeds, the client retries `StartEndpoint("disk")`. If the host finds `"disk-copy"` and that volume has no `source-disk-id` tag, NBS mounts `"disk-copy"`.

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 26, "rankSpacing": 35, "padding": 8}}}%%
flowchart TD
    START(["StartEndpoint(#quot;disk#quot;)<br/>Use the saved ID"]) --> Q["Cell manager<br/>DescribeVolume(#quot;disk#quot;)"]
    Q --> MODE{"Search other cells?"}

    %% Local service. The mount response guides any switch.
    MODE -->|No| L["Local service<br/>returns #quot;disk#quot; as found"]
    L --> LM["MountVolume(#quot;disk#quot;)"]
    LM -->|1 · Forward| EMPTY["PrincipalDiskId is empty"]
    EMPTY --> LF(["Use #quot;disk#quot;"])
    LM -->|2 · Reverse| RP["PrincipalDiskId<br/>= #quot;disk-copy#quot;"]
    RP --> LS["SwitchSession<br/>Exact lookup of #quot;disk-copy#quot;"]
    LS --> LC["MountVolume(#quot;disk-copy#quot;)"]
    LC --> LR(["Use #quot;disk-copy#quot;"])

    %% One independent lookup per selected host. B and C have no match.
    MODE -->|Yes| P["Multi-cell lookup<br/>Ask hosts in parallel"]
    P --> PEER["Cell B · NotFound<br/>Cell C · NotFound"]
    PEER --> WAIT["No match here<br/>A can still succeed"]
    P --> A["Cell A finds #quot;disk#quot;"]
    A --> ATAG{"source-disk-id<br/>tag present?"}
    ATAG -->|No| D["3 · Forward<br/>MountVolume(#quot;disk#quot;)"]
    D --> FD(["Use #quot;disk#quot;"])
    ATAG -->|Yes| PAIR{"source-disk-id<br/>== #quot;disk-copy#quot;?"}

    %% Only the host in A follows the tag in this example.
    PAIR -->|Yes| SOURCE["4 · Reverse<br/>Exact lookup of #quot;disk-copy#quot;"]
    SOURCE -->|Found #quot;disk-copy#quot;| STAG{"source-disk-id<br/>tag present?"}
    STAG -->|No| DC["MountVolume(#quot;disk-copy#quot;)"]
    DC -->|Success| FR(["Use #quot;disk-copy#quot;"])
    DC -->|#quot;disk-copy#quot; gone| AGAIN(["E_REJECTED<br/>Retry<br/>StartEndpoint(#quot;disk#quot;)"])
    STAG -->|Yes| AGAIN
    SOURCE -->|Returned ID != #quot;disk-copy#quot;| AGAIN

    %% Handover may have removed the source before the exact lookup.
    SOURCE -->|#quot;disk-copy#quot; not found| GONE["Handover may have<br/>removed the source"]
    GONE --> AGAIN
    PAIR -->|No| MISS["Ignore this result"]
    MISS --> STOP(["E_NOT_FOUND<br/>No usable match"])

    classDef ok fill:#ddf6e9,stroke:#278462,color:#103a31
    classDef err fill:#ffebdb,stroke:#b7681a,color:#623515
    classDef extra fill:#e0eefe,stroke:#2668aa,color:#0a3663
    classDef quiet fill:#f2f4f7,stroke:#9aa8b8,color:#36455b
    classDef plain fill:#f5f7fb,stroke:#6283a6,color:#15263a
    classDef decision fill:#f1eeff,stroke:#8164c9,color:#372775
    classDef entry fill:#203657,stroke:#203657,color:#ffffff
    class LF,LR,FD,FR ok
    class AGAIN,STOP err
    class SOURCE,GONE extra
    class PEER,WAIT,MISS quiet
    class L,LM,EMPTY,RP,LS,LC,P,A,D,DC plain
    class MODE,PAIR,ATAG,STAG decision
    class START,Q entry
```

## Which volume serves the VM?

| Path | Lookup · copy | Result of `DescribeVolume("disk")` | Mount and outcome in `Preparing` |
| --- | --- | --- | --- |
| 1 | Local · forward | `"disk"`, already the leader | Mount `"disk"`. No switch is needed. |
| 2 | Local · reverse | `"disk"`, still the follower | Mount `"disk"`. The mount response names `"disk-copy"` as the leader. Switch the session to `"disk-copy"`. |
| 3 | Multi-cell · forward | A returns `"disk"` without a source tag | Mount `"disk"` in A. No extra lookup is needed. |
| 4 | Multi-cell · reverse | A first finds the tagged `"disk"`. An exact lookup then returns `"disk-copy"`. | Mount `"disk-copy"` in A directly. Keep `"disk"` in the saved endpoint. |

**The difference between paths 2 and 4 is when NBS learns the physical ID.** Local lookup returns the catalog entry as it stands. `MountVolume` can report a different leader in `PrincipalDiskId`. Multi-cell lookup can resolve the source before the first mount.

When cell support is disabled or no peers are configured, NBS calls the local service directly. This bypasses `libs/cells/impl/describe_volume.cpp`. If the first mount reports a different leader before the endpoint is registered, a later remount can trigger `SwitchSession`. The session manager looks up the exact physical ID in `PrincipalDiskId` and mounts that volume. This lookup cannot fall back to the other name. The VM keeps its endpoint.

## How the multi-cell lookup works

NBS sends the logical ID to the local service and to selected hosts in the configured peer cells in parallel. Each host has its own `TDescribeResponseHandler`. The first usable volume wins, whether it comes from the local service or a peer. A miss in B or C completes only that host's search. A can succeed before either peer replies.

In the reverse case, the handler for A can make **one extra request to the same host**. This exact lookup disables the automatic `-copy` fallback. Both requests share the original deadline and count as one host result. The extra request never goes to B or C.

| Lookup in A | Request | Next step |
| --- | --- | --- |
| Initial | `DescribeVolume("disk")` with the caller's matching rules | If the volume has no `source-disk-id` tag, use it. If the tag is present, check its value as described below. |
| Copy source | `DescribeVolume("disk-copy")` with `ExactDiskIdMatch=true` | Use `"disk-copy"` only if its ID matches and it has no source tag. A missing volume, a different ID or a source tag makes this host's result retryable. |

### When can the handler follow the tag?

The handler checks three conditions together.

1. The caller allows an alternative ID (`ExactDiskIdMatch=false`).
2. The catalog returned the requested ID. This prevents a second redirect after the catalog has already tried the other name.
3. The tag is nonempty and equals `GetNextDiskId(requestedId)`. This function adds or removes one `-copy` suffix. Here the only accepted value is `"disk-copy"`.

If any check fails, the host contributes no match. For example, `source-disk-id="other-cell/disk-copy"` cannot redirect the search to another cell. If A itself is a peer, its handler still queries the same host in A. A later mount can use a different host in the winning cell.

### What if handover happens during restore?

| Timing | What NBS observes | What runs next |
| --- | --- | --- |
| The source is gone at lookup time | The host reports `NotFound` for `"disk-copy"`. | If no other host succeeds, the cell manager returns `E_REJECTED`. The client retries `StartEndpoint("disk")`. |
| The source disappears between lookup and mount | Mounting the substituted ID `"disk-copy"` returns `E_NOT_FOUND` or SchemeShard `StatusPathDoesNotExist`. | The session manager returns `E_REJECTED` to the restoring client. It retries `StartEndpoint("disk")` within its retry budget. |
| The source is still mounted when leadership changes | A remount of the old source can identify the new leader in `PrincipalDiskId`. | `SwitchSession` opens the new session and switches the existing endpoint to it. |

Both retries start with the saved name and can query all cells again. If handover has completed, the next lookup finds `"disk"` without a source tag. Retrying only `MountVolume("disk-copy")` would keep asking for the deleted source.

The mount retry described here applies only when a missing-volume error for a substituted ID reaches `CreateSessionImpl`. Without it, the restore code could remove the saved endpoint on `StatusPathDoesNotExist` even though `"disk"` is available. If the mount uses the original ID, the error is passed through unchanged. Retries stop when the configured budget runs out.

### How does lookup finish without a usable result?

- **`E_REJECTED` allows a retry.** The exact source lookup can fail because the volume is missing or the reply names a different volume. Even when the ID matches, a `source-disk-id` tag means the host still identifies the volume as a follower. All three cases count as retryable failures. If no host succeeds, the search preserves any retryable follow-up failure. An unavailable cell, a cell with only retryable errors, or a lookup timeout also allows a retry.
- **`E_NOT_FOUND` ends the lookup.** All hosts have finished with no usable volume and no retry condition. For example, the only host that found a volume returned a tag pointing outside the pair. The default policy does not retry this result.

## Where to read the code

Paths are relative to `cloud/blockstore/`.

| Question | Entry point |
| --- | --- |
| Where does restore read the saved request? | [`libs/endpoints/endpoint_manager.cpp`](../../../cloud/blockstore/libs/endpoints/endpoint_manager.cpp) — `DoRestoreEndpoints` |
| Where does the lookup split? | [`libs/cells/iface/cell_manager.cpp`](../../../cloud/blockstore/libs/cells/iface/cell_manager.cpp) and [`libs/cells/impl/cell_manager_impl.cpp`](../../../cloud/blockstore/libs/cells/impl/cell_manager_impl.cpp) — `DescribeVolume` |
| When does the catalog try the other name? | [`libs/storage/ss_proxy/ss_proxy_actor_describevolume.cpp`](../../../cloud/blockstore/libs/storage/ss_proxy/ss_proxy_actor_describevolume.cpp) — `HandleDescribeSchemeResponse` |
| Who follows the tag and combines host replies? | [`libs/cells/impl/describe_volume.cpp`](../../../cloud/blockstore/libs/cells/impl/describe_volume.cpp) — `TDescribeResponseHandler` and `TMultiCellDescribeHandler` |
| Who chooses the mount ID and handles a missing source? | [`libs/endpoints/session_manager.cpp`](../../../cloud/blockstore/libs/endpoints/session_manager.cpp) — `CreateSessionImpl` |
| Who handles a leader reported by mount? | [`libs/client/switchable_client.cpp`](../../../cloud/blockstore/libs/client/switchable_client.cpp) — `ExecuteMountRequest`, then `SwitchSession` in the session manager |
