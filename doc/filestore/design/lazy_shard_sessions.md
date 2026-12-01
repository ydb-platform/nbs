# Lazy shard sessions

Status: proposal.

## Problem

Each mount (VM) creates a session in the main tablet. The main tablet creates
the session in each of the shards and responds only after all the shards have
responded (see "CRUD and Session Management" in [sharding.md](sharding.md)).
`ResetSession` (vhost sends it upon FUSE init and destroy) and
`DestroySession` are sent to all the shards the same way.

So a mount costs two requests per shard (CreateSession and ResetSession).
If 1000 VMs start simultaneously and the filesystem has 25K shards, the main
tablet sends 50M requests to the shards at once. It gets overloaded, the
requests time out and the retries add more load.

## Idea

The main tablet remains the only owner of the sessions, the shards keep the
copies. `CreateSession` doesn't go to all the shards anymore unless it
changes the parameters of an existing session. The main tablet records the
state of the session and starts the sync, which brings the session to the
shards. The client doesn't prepare the shards: if a shard which it uses
doesn't have the session, the shard says so, and only then the client asks
the main tablet to bring the session to this concrete shard. Everything else
works the way it does now.

1. `CreateSession` which creates a new session or recovers an existing one
   (the client has been restarted) carries no shard id. The main tablet runs
   its transaction, records the state of the session - for a recovery it's at
   least the timestamp, even if nothing else has changed - and responds. Then
   it starts the sync. No shard is contacted before the response.
2. The client sends nothing to a shard before it uses the shard and doesn't
   keep track of the shards which have its session. A shard which doesn't
   have the session - the sync hasn't brought it there yet, or the shard has
   lost it, e.g. after a restart - responds to a request of the client with
   `E_FS_INVALID_SESSION`. Only then the client sends `CreateSession` for
   this shard through the main tablet. The main tablet syncs the session with
   the shard synchronously: the request waits only for `CreateSession` to
   this concrete shard, not to all the shards. After that the client retries
   its request.
3. `SyncShardSessions` syncs the current state of the main tablet with the
   shards in batches. It's launched by `CreateSession` (1) and regularly,
   more often than now.
4. The sync and the requests which go to all the shards don't overlap. The
   sync is not started until a change of a session (it's created with new
   parameters, reset or destroyed) is completed, and such a request is
   rejected until the sync is complete.
5. `CreateSession` which changes the parameters of an existing session (a VM
   is being migrated), `ResetSession` and `DestroySession` keep their
   semantics: the main tablet sends them to all the shards and responds after
   all the shards have responded. `ResetSession` and `DestroySession` are to
   be handled later. For now only their retries are taken care of: such a
   request is rejected at once while another session request of the same
   client is in flight, so a retry doesn't add to the load.

| 1000 simultaneous mounts, 25K shards | Current | Proposed |
| --- | --- | --- |
| `CreateSession`: requests to shards | 25M, the clients wait for all of them | none before the response: the sync brings the sessions to the shards in batches. One per shard which a client reaches before the sync does |
| `CreateSession`: duration | a fan-out to all the shards | a transaction of the main tablet |
| `ResetSession`, `DestroySession` | 25M requests to shards each | not changed, but a retry of a request which is still in flight is rejected at once and sends nothing to the shards |

```mermaid
flowchart LR
    Client["Client<br/>(a VM mount<br/>served by vhost)"]
    Main["Main tablet<br/>owns the sessions"]
    Shard["Shard tablets<br/>keep the copies<br/>of the sessions"]

    ToMain("CreateSession<br/>(may name a shard)<br/>ResetSession<br/>DestroySession")
    Sync("SyncShardSessions")
    PerSession("per-session requests:<br/>CreateSession<br/>ResetSession<br/>DestroySession")
    ToShard("requests for the nodes<br/>of the shard")

    Client --- ToMain --> Main
    Main --- Sync --> Shard
    Main --- PerSession --> Shard
    Client --- ToShard --> Shard

    classDef request fill:none,stroke:none
    class ToMain,Sync,PerSession,ToShard request
```

## CreateSession

```mermaid
sequenceDiagram
    participant C as Client (vhost)
    participant M as Main tablet
    participant S as Shard K

    C->>M: CreateSession (no shard id)
    Note over M: The transaction:<br/>create or recover<br/>the session,<br/>record its state
    M-->>C: CreateSessionResponse
    Note over M,S: SyncShardSessions brings<br/>the state to the shards<br/>in the background

    Note over C,S: The client sends its requests for the nodes<br/>of shard K to the shard. If the shard doesn't have<br/>the session - the sync hasn't brought it yet, or<br/>the shard has lost it, e.g. after a restart - it<br/>responds with E_FS_INVALID_SESSION

    C->>M: CreateSession (ShardFileSystemId = shard K)
    Note over M: The session<br/>is not changed
    M->>S: CreateSession
    Note over S: The transaction:<br/>create or recover<br/>the session
    S-->>M: CreateSessionResponse
    M-->>C: CreateSessionResponse

    Note over C,S: The client retries the request
```

* **CreateSession without a shard.** The client sends it when it starts and
  after its restart. The transaction of the main tablet creates the session
  or recovers it and records its state: a recovery updates the timestamp of
  the session (`RecoveryTimestampUs`) even if nothing else has changed. The
  response is sent right after the transaction. Then the main tablet starts
  the sync, which brings the state to the shards.
* **CreateSession for a shard.** The client doesn't prepare a shard before it
  uses it: usually the sync has brought the session there by then. If it
  hasn't, or if the shard has lost its copy of the session (e.g. after its
  restart the copy is not active anymore), the shard fails the request of the
  client with `E_FS_INVALID_SESSION`. Only then the client sends
  `CreateSession` with the id of the shard (`ShardFileSystemId`) to the main
  tablet. The main tablet syncs the session with this shard: it sends
  `CreateSession` to the shard - the per-session request which it sends to
  all the shards now - and responds after the shard has responded. The
  request is synchronous, but it waits for this concrete shard only. It
  doesn't change the state of the session in the main tablet, so it doesn't
  start the sync and is not rejected during it. After that the client retries
  the request which has failed. The client keeps no state for that: it
  doesn't track which shards have its session.
* **Unconfirmed writes.** Now a restart of a client reaches every shard:
  `CreateSession` is sent to all of them, and a tablet which recovers a
  session drops the unconfirmed writes of the previous incarnation of the
  client. With the lazy sessions a shard isn't told that a client has been
  restarted, so such writes stay until the shard notices that the connection
  of the previous incarnation is gone or until they time out. An old write
  which is replayed over a newer one is a race which is to be fixed
  separately and more reliably, e.g. by rejecting the writes which overlap
  with unconfirmed ones (see also #8201). `CreateSession` is going to stop
  discarding unconfirmed data at all then.
* **New parameters.** `CreateSession` which changes the parameters of an
  existing session works the way it does now: the main tablet sends it to
  all the shards and responds after all the shards have responded. It happens
  when a VM is being migrated and its new vhost adds a subsession with a new
  `MountSeqNumber`. The shards need it: a shard which doesn't know the new
  subsession would take `DestroySession` of the old one for the destruction
  of the whole session.
* **Requests of the tablets.** The requests which a tablet sends to a shard
  on behalf of a client (`CreateNode`, `UnlinkNode`, `GetNodeAttr`,
  `RenameNodeInDestination` and the like) are processed by the shard without
  a session, so they don't depend on whether the shard has got the session.
  The requests which need a session in a shard come from the client.

## ResetSession and DestroySession

They are processed the way they are now: the transaction of the main tablet,
then a per-session request to each shard, the response after all the shards
have responded. They are to be handled later.

Until then their retries must not multiply the load. A client which hasn't
got a response in time sends the request again, and the main tablet would
start one more round of requests to all the shards while the previous one is
still in flight. So the main tablet rejects a `ResetSession` or a
`DestroySession` at once (`E_REJECTED`, the client retries it later) if
another session request of the same client - a `CreateSession` without a
shard, a `ResetSession` or a `DestroySession` - is in flight, including its
requests to the shards. The requests are matched by the client id only:
that's sufficient for now and can be refined later.

A shard may not have the session now. Such a shard has nothing to reset or
destroy and responds with success (it already does so for `DestroySession`).

## Shard sessions sync

`SyncShardSessions` syncs the current state of the main tablet with the
shards: creates the sessions which a shard doesn't have or which are not
active there, updates the ones which differ and destroys the ones which the
main tablet doesn't have. It works in batches: a shard gets everything in a
single request instead of a request per session, and a limited number of
shards is processed at a time.

The sync is launched when `CreateSession` has created or recovered a session
(if the sync is running, it's launched again after it completes) and
regularly. Now the regular sync is launched once in `IdleSessionTimeout / 3`
(20 minutes by default). It should be launched more often after the change:
the copies of the shards are kept up to date only by the sync now.

The sync and the requests which go to all the shards don't overlap:

* The sync is not started while such a request is being processed. A
  `CreateSession` which changes the parameters of an existing session, a
  `ResetSession` or a `DestroySession` has to be completed first, including
  its requests to the shards.
* Such a request is rejected (`E_REJECTED`, the client retries it) until the
  sync is complete.

`CreateSession` without a shard and `CreateSession` for a shard are not
rejected during the sync: they don't go to all the shards.

The shards which work in adapter mode (fast shards) can't process the batched
requests: the sync manages their sessions by per-session requests, the way it
does now.
