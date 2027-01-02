// SPDX-License-Identifier: Apache-2.0
// core/client: the client's kernel side - frame codec, session state
// machine, and the command semantics, with **transport injected**.
//
// This lives in the kernel rather than in apps/ for one reason: the
// browser editor needs the same client logic the CLI uses, and a
// browser cannot open a TCP socket. Keeping it here means one
// implementation of the protocol runs over native TCP, over a
// WebSocket, and over a socketpair in tests (AGENTS §1 rule 2). It is
// pure computation - no IO, no clock, no platform dependency - so it
// compiles for every backend including wasm-gc.
//
// The transport contract is `Conn`: a bidirectional, ordered,
// reliable byte pipe. Whoever owns a socket provides one.

///|
pub const PROTOCOL_VERSION = 2

///|
pub const CMD_HELLO = 1

///|
pub const CMD_WELCOME = 2

///|
pub const CMD_PRODUCE = 3

///|
pub const CMD_FETCH = 4

///|
pub const CMD_OK = 5

///|
pub const CMD_ERR = 6

// Control-plane commands (P3). They ride the same framing so a node
// speaks one protocol whether it is serving data or cluster state;
// an old peer answers ERR(unknown-command) rather than dropping the
// connection, which is the whole point of having a version byte.

///|
/// A node announcing itself to the control plane: id, role, address.
pub const CMD_REGISTER = 7

///|
/// Liveness plus progress: the same node record, resent on a timer.
pub const CMD_HEARTBEAT = 8

///|
/// Reads the control plane's node table.
pub const CMD_NODES = 9

///|
/// Asks the control plane who leads a partition. Placement and
/// elections are the control plane's decisions; data nodes ask
/// rather than guess.
pub const CMD_LEADER = 10

///|
/// Follower-pull replication: "send me your log bytes from offset X".
/// The reply carries whole frames verbatim plus the leader's
/// watermarks, so the follower stores exactly what the leader stored.
pub const CMD_SYNC_FETCH = 11

///|
/// A follower telling its leader how far it has got. The leader
/// derives the high watermark from these reports (core/replica
/// owns the arithmetic; this command is only its transport).
pub const CMD_SYNC_ACK = 12

///|
/// A follower asking its leader for the leader's prefix digest chain at one
/// frame-end offset. Additive: an older leader rejects a command it does not
/// know (permitted table / dispatch), and the follower falls back to the
/// per-frame probe. It exists so divergence can be *localized* in O(log n)
/// probes instead of walking every frame (F4).
pub const CMD_SYNC_DIGEST = 43

///|
/// A follower asking its leader for the leader's compaction-aware,
/// record-level prefix proof at one offset (wave 2). An older leader refuses
/// the unknown command by name and the follower falls back to the frame-level
/// content probes. A node command in the closed permission table.
pub const CMD_SYNC_SURVIVOR = 45

///|
/// Reads a partition's watermark pair (HW/LEO) from its leader.
pub const CMD_OFFSET_INFO = 13

///|
/// Asks a partition leader how many replicas have durably reached a target
/// offset. Used by `produce --acks quorum`; a majority is enough even when a
/// minority replica is offline. Older servers reject the unknown command, so
/// the default leader-local ack and `--wait-committed` remain unchanged.
pub const CMD_ACK_INFO = 52

///|
/// C1 producer identity: allocate a new producer id (`-1` requested) or
/// bump the epoch of an existing one. The coordinator is `serve` (for
/// standalone brokers) or `sc` (for a cluster); a data node does not
/// allocate identities.
pub const CMD_INIT_PRODUCER = 53

///|
/// Read-only lookup used by a partition leader to learn the coordinator's
/// current epoch for a producer before accepting an MFB v2 batch. The
/// reply is `encode_producer_epoch`: a non-negative epoch, or -1 for an
/// unknown producer. A Node-role command (a tenant-bound Node credential
/// may not ask about another tenant's producer).
pub const CMD_PRODUCER_EPOCH = 54

///|
/// Additive HELLO/WELCOME capability: this host supports explicit MFB v2
/// idempotent batches and `CMD_INIT_PRODUCER`. A client requests the
/// capability and must not send v2 batches to a server that did not
/// advertise it. Old servers ignore the 4-byte tail; old clients send
/// none, which means "no capabilities".
pub const HELLO_CAP_IDEMPOTENT_PRODUCER : Int32 = 1

///|
/// Additive HELLO/WELCOME capability: this host speaks the C2 transaction
/// coordinator commands (begin/add-partitions/commit/abort/status, partition
/// markers, partition log state) and accepts transactional MFB v2 data frames.
/// Advertising it is not a claim of EOS: read_committed (C3), offsets in the
/// transaction (C4) and pipeline opt-in are separate slices.
pub const HELLO_CAP_TRANSACTIONS : Int32 = 2

///|
/// Additive HELLO/WELCOME capability: this host serves the opt-in
/// `read_committed` fetch commands (63/64) that return only records at or
/// below the last stable offset and skip open/aborted transactions. A client
/// requests this mode explicitly; old fetch commands keep the at-least-once
/// (uncommitted) and HW-bounded committed semantics unchanged. Advertising
/// the bit is not an EOS claim: offsets/state are not in the transaction yet
/// (C4).
pub const HELLO_CAP_READ_COMMITTED : Int32 = 4

///|
/// Additive HELLO/WELCOME capability: this coordinator serves the C4
/// transactional-pipeline extensions — transaction records with `owner`,
/// `group` and committed `offsets`, group-fenced commits, owner transaction
/// listing (recovery) and committed-offset lookup. A C4 pipeline needs a
/// coordinator advertising this bit; an old C2/C3 coordinator advertises only
/// bits 0–2 and rejects the new commands/fields by name.
pub const HELLO_CAP_TXN_PIPELINE : Int32 = 8

///|
/// A candidate telling the control plane it has taken a partition.
/// Authority still arrives only by nomination — the control plane
/// advertises the nomination in its leader reply (see `PartitionView`)
/// rather than calling out, because a control plane that dials data
/// nodes can be blocked by a busy one, and no node should be able to
/// hang the cluster's brain.
pub const CMD_CONFIRM = 14

///|
/// Metadata verbs: declare a topic, read back what has been declared,
/// undeclare one, and grow a declaration's partition count. Authors state
/// intent; the control plane turns it into placement on the next reconcile.
/// There is deliberately no "create one partition" command — partitions are
/// declared in the document, never created as events, and the design stays
/// level-triggered.
pub const CMD_TOPIC_CREATE = 15

///|
pub const CMD_TOPIC_LIST = 16

///|
pub const CMD_TOPIC_DELETE = 17

///|
/// Grows an existing topic declaration's partition count (additive: an old
/// control plane refuses the unknown command). Like `topic create` this only
/// writes a declaration — placement of the new partitions follows on the next
/// reconcile, which keeps the design level-triggered.
pub const CMD_TOPIC_ALTER = 46

///|
/// Controlled follower replica migration (wave 3): a learner node catches up
/// to a partition's leader before the control plane swaps it into the voting
/// replica set in place of another follower. The high watermark is never
/// allowed to move back: the learner is only promoted after reporting the
/// leader's LEO, and the leader seeds the new member at its old watermark.
pub const CMD_REPLICA_MIGRATE = 47

///|
/// Batch form of the controlled migration: bring one target node into the
/// replica set of every eligible partition by replacing a follower with it as
/// a learner (leader never moves; rf=1 partitions have no follower and are
/// skipped). Root-only; tenant-bound credentials are refused with the other
/// cluster infrastructure verbs.
pub const CMD_CLUSTER_REBALANCE = 48

///|
pub const REBALANCE_START : Int32 = 0

///|
pub const REBALANCE_STATUS : Int32 = 1

///|
pub const REBALANCE_CANCEL : Int32 = 2

///|
pub const REPLICA_MIGRATE_START : Int32 = 0

///|
pub const REPLICA_MIGRATE_STATUS : Int32 = 1

///|
pub const REPLICA_MIGRATE_CANCEL : Int32 = 2

///|
/// A read that stops at the high watermark: the same request shape as
/// FETCH, but the reply also carries the watermarks that bounded it.
/// Additive on purpose — `FETCH` keeps its exact reply shape, so this
/// closes the read-mode gap without a protocol version bump (the frame
/// version gates *incompatible* changes, and nobody's parser needed to
/// change to keep working).
pub const CMD_FETCH_COMMITTED = 18

///|
/// Partition-aware data commands. The original PRODUCE/FETCH keep
/// their exact payloads and mean partition 0 — every pre-P5 client and
/// every golden script relies on that — so partitioning lands as new
/// commands rather than new fields in old payloads (the same additive
/// rule the committed read followed).
pub const CMD_PRODUCE_PARTITION = 20

///|
pub const CMD_FETCH_PARTITION = 21

///|
/// Function-set assets (P6): the rule assets a pipeline's expression
/// transforms can reference. Same additive pattern as the topic verbs —
/// a control-plane asset with create/list/get/delete, carried as JSON
/// text so the asset document is the payload (nothing about the
/// document shape belongs in the frame layer).
pub const CMD_FUNCTION_SET_CREATE = 22

///|
pub const CMD_FUNCTION_SET_LIST = 23

///|
pub const CMD_FUNCTION_SET_GET = 24

///|
pub const CMD_FUNCTION_SET_DELETE = 25

///|
/// Storage introspection (P8): the segments a partition is made of.
/// Additive like every other read-only question — the answer is the
/// node's own view of its disk, asked of whoever holds the partition.
pub const CMD_SEGMENTS = 26

///|
/// Consumer groups (P9). Additive like the other control commands: the
/// coordinator is the control plane, membership reports are heartbeats,
/// and the assignment travels in the reply — the same shape as
/// placements and nominations, for the same reason (state on the reply
/// channel the member already polls).
pub const CMD_GROUP_JOIN = 27

///|
pub const CMD_GROUP_HEARTBEAT = 28

///|
pub const CMD_GROUP_LEAVE = 29

///|
pub const CMD_GROUP_COMMIT = 30

///|
pub const CMD_GROUP_DESCRIBE = 31

///|
/// A group-protocol refusal that is not a transport or payload problem:
/// a stale epoch, an unknown member, a partition the member does not
/// hold, or a regression. The message says which.
pub const ERR_GROUP = 8

///|
/// The server requires authentication and this connection has not
/// presented a credential (or presented a bad one). Distinct from
/// `ERR_FORBIDDEN`: one means "say who you are", the other means "not
/// you".
pub const ERR_AUTH_REQUIRED = 9

///|
/// Authenticated, and not allowed to do this.
pub const ERR_FORBIDDEN = 10

///|
/// The server is shedding load: the request rate limit was exceeded before
/// the command reached its handler. Retryable; distinct from auth/role errors.
pub const ERR_OVERLOADED = 11

///|
/// A replica reported a divergence inside the already-committed prefix.
/// Committed reads for the partition fail closed until an operator rebuilds
/// the replica from a verified source; automatic rollback would rewrite data
/// consumers may already have read.
pub const ERR_DIVERGED = 12

///|
/// Authentication (P12): the credential exchange that happens right
/// after HELLO/WELCOME, before any command is served. A command, not a
/// HELLO field: the handshake payload is a *version*, and overloading it
/// would make two concerns share one parse.
pub const CMD_AUTH = 35

///|
/// One member as it travels: who it is and where it can be reached.
#derive(Debug, Eq, Show)
pub(all) struct WireGroupMember {
  id : String
  address : String
}

///|
/// A join (or the initial declaration): the group, the member, and the
/// topics it wants to consume.
#derive(Debug, Eq, Show)
pub(all) struct GroupJoin {
  group : String
  member : WireGroupMember
  topics : Array[String]
}

///|
pub fn encode_group_join(join : GroupJoin) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  write_field(buf, join.group)
  write_field(buf, join.member.id)
  write_field(buf, join.member.address)
  buf.write_leb128(join.topics.length())
  for topic in join.topics {
    write_field(buf, topic)
  }
  buf.to_bytes()
}

///|
pub fn decode_group_join(payload : Bytes) -> Result[GroupJoin, String] {
  let reader = @codec.Reader::new(payload)
  let group = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if group.length() == 0 {
    return Err("group name must not be empty")
  }
  let id = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if id.length() == 0 {
    return Err("member id must not be empty")
  }
  let address = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let count = match reader.read_uleb128_len() {
    Ok(count) => count
    Err(_) => return Err("truncated topic count")
  }
  let topics : Array[String] = []
  for _i = 0; _i < count; _i = _i + 1 {
    let topic = match read_field(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    topics.push(topic)
  }
  Ok(GroupJoin::{ group, member: WireGroupMember::{ id, address, }, topics, })
}

///|
/// A heartbeat is the same report as a join, without the declaration:
/// the topics were settled at join, and repeating them would let a
/// silent member re-declare the world every tick.
#derive(Debug, Eq, Show)
pub(all) struct GroupHeartbeat {
  group : String
  member : WireGroupMember
}

///|
pub fn encode_group_heartbeat(beat : GroupHeartbeat) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  write_field(buf, beat.group)
  write_field(buf, beat.member.id)
  write_field(buf, beat.member.address)
  buf.to_bytes()
}

///|
pub fn decode_group_heartbeat(
  payload : Bytes,
) -> Result[GroupHeartbeat, String] {
  let reader = @codec.Reader::new(payload)
  let group = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let id = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let address = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  Ok(GroupHeartbeat::{ group, member: WireGroupMember::{ id, address, }, })
}

///|
/// A commit: the member, the epoch it believes in, and where it got to
/// on one partition. One partition per message keeps the fence
/// meaningful — a batch spanning partitions could half-apply.
#derive(Debug, Eq, Show)
pub(all) struct GroupCommit {
  group : String
  member : String
  epoch : Int64
  topic : String
  partition : Int32
  offset : Int64
}

///|
pub fn encode_group_commit(commit : GroupCommit) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  write_field(buf, commit.group)
  write_field(buf, commit.member)
  buf.write_leb128(commit.epoch)
  write_field(buf, commit.topic)
  buf.write_leb128(commit.partition)
  buf.write_leb128(commit.offset)
  buf.to_bytes()
}

///|
pub fn decode_group_commit(payload : Bytes) -> Result[GroupCommit, String] {
  let reader = @codec.Reader::new(payload)
  let group = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let member = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let epoch = match reader.read_uleb128() {
    Ok(v) => v.reinterpret_as_int64()
    Err(_) => return Err("truncated epoch")
  }
  let topic = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let partition = match reader.read_uleb128_len() {
    Ok(v) => v
    Err(_) => return Err("truncated partition")
  }
  let offset = match reader.read_uleb128() {
    Ok(v) => v.reinterpret_as_int64()
    Err(_) => return Err("truncated offset")
  }
  Ok(GroupCommit::{ group, member, epoch, topic, partition, offset, })
}

///|
/// What a member learns from its coordinator: the epoch it must commit
/// against, the partitions it holds, the coordinated liveness timeout
/// (so heartbeats are paced by the coordinator's clock, not the
/// member's guess), and how far each of its partitions got.
#derive(Debug, Eq, Show)
pub(all) struct GroupView {
  group : String
  epoch : Int64
  timeout_ms : Int64
  partitions : Array[WireGroupPartition]
  members : Int32
}

///|
#derive(Debug, Eq, Show)
pub(all) struct WireGroupPartition {
  topic : String
  partition : Int32
  /// the offset this member should resume from
  committed : Int64
}

///|
pub fn encode_group_view(view : GroupView) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  write_field(buf, view.group)
  buf.write_leb128(view.epoch)
  buf.write_leb128(view.timeout_ms)
  buf.write_leb128(view.members)
  buf.write_leb128(view.partitions.length())
  for p in view.partitions {
    write_field(buf, p.topic)
    buf.write_leb128(p.partition)
    buf.write_leb128(p.committed)
  }
  buf.to_bytes()
}

///|
pub fn decode_group_view(payload : Bytes) -> Result[GroupView, String] {
  let reader = @codec.Reader::new(payload)
  let group = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let epoch = match reader.read_uleb128() {
    Ok(v) => v.reinterpret_as_int64()
    Err(_) => return Err("truncated epoch")
  }
  let timeout_ms = match reader.read_uleb128() {
    Ok(v) => v.reinterpret_as_int64()
    Err(_) => return Err("truncated timeout")
  }
  let members = match reader.read_uleb128_len() {
    Ok(v) => v
    Err(_) => return Err("truncated member count")
  }
  let count = match reader.read_uleb128_len() {
    Ok(count) => count
    Err(_) => return Err("truncated partition count")
  }
  let partitions : Array[WireGroupPartition] = []
  for _i = 0; _i < count; _i = _i + 1 {
    let topic = match read_field(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let partition = match reader.read_uleb128_len() {
      Ok(v) => v
      Err(_) => return Err("truncated partition")
    }
    let committed = match reader.read_uleb128() {
      Ok(v) => v.reinterpret_as_int64()
      Err(_) => return Err("truncated committed offset")
    }
    partitions.push(WireGroupPartition::{ topic, partition, committed, })
  }
  Ok(GroupView::{ group, epoch, timeout_ms, partitions, members, })
}

///|
/// One group as an operator sees it: who is in it, and how far each
/// partition got. Deleted groups are reported by absence.
#derive(Debug, Eq, Show)
pub(all) struct GroupDescription {
  group : String
  epoch : Int64
  members : Array[WireGroupMember]
  commits : Array[WireGroupPartition]
}

///|
pub fn encode_group_description(desc : GroupDescription) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  write_field(buf, desc.group)
  buf.write_leb128(desc.epoch)
  buf.write_leb128(desc.members.length())
  for member in desc.members {
    write_field(buf, member.id)
    write_field(buf, member.address)
  }
  buf.write_leb128(desc.commits.length())
  for commit in desc.commits {
    write_field(buf, commit.topic)
    buf.write_leb128(commit.partition)
    buf.write_leb128(commit.committed)
  }
  buf.to_bytes()
}

///|
pub fn decode_group_description(
  payload : Bytes,
) -> Result[GroupDescription, String] {
  let reader = @codec.Reader::new(payload)
  let group = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let epoch = match reader.read_uleb128() {
    Ok(v) => v.reinterpret_as_int64()
    Err(_) => return Err("truncated epoch")
  }
  let member_count = match reader.read_uleb128_len() {
    Ok(count) => count
    Err(_) => return Err("truncated member count")
  }
  let members : Array[WireGroupMember] = []
  for _i = 0; _i < member_count; _i = _i + 1 {
    let id = match read_field(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let address = match read_field(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    members.push(WireGroupMember::{ id, address, })
  }
  let commit_count = match reader.read_uleb128_len() {
    Ok(count) => count
    Err(_) => return Err("truncated commit count")
  }
  let commits : Array[WireGroupPartition] = []
  for _i = 0; _i < commit_count; _i = _i + 1 {
    let topic = match read_field(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let partition = match reader.read_uleb128_len() {
      Ok(v) => v
      Err(_) => return Err("truncated partition")
    }
    let committed = match reader.read_uleb128() {
      Ok(v) => v.reinterpret_as_int64()
      Err(_) => return Err("truncated committed offset")
    }
    commits.push(WireGroupPartition::{ topic, partition, committed, })
  }
  Ok(GroupDescription::{ group, epoch, members, commits, })
}

///|
/// One segment as the wire reports it.
#derive(Debug, Eq, Show)
pub(all) struct WireSegment {
  base : Int64
  records : Int64
  bytes : Int32
}

///|
pub fn encode_wire_segments(segments : Array[WireSegment]) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  buf.write_leb128(segments.length())
  for seg in segments {
    buf.write_leb128(seg.base)
    buf.write_leb128(seg.records)
    buf.write_leb128(seg.bytes)
  }
  buf.to_bytes()
}

///|
pub fn decode_wire_segments(
  payload : Bytes,
) -> Result[Array[WireSegment], String] {
  let reader = @codec.Reader::new(payload)
  let count = match reader.read_uleb128_len() {
    Ok(count) => count
    Err(_) => return Err("truncated segment count")
  }
  let out : Array[WireSegment] = []
  for _i = 0; _i < count; _i = _i + 1 {
    let base = match reader.read_uleb128() {
      Ok(base) => base.reinterpret_as_int64()
      Err(_) => return Err("truncated segment base")
    }
    let records = match reader.read_uleb128() {
      Ok(records) => records.reinterpret_as_int64()
      Err(_) => return Err("truncated segment record count")
    }
    let bytes = match reader.read_uleb128_len() {
      Ok(bytes) => bytes
      Err(_) => return Err("truncated segment byte count")
    }
    out.push(WireSegment::{ base, records, bytes, })
  }
  Ok(out)
}

///|
/// One rewritten segment, as the wire carries it: the numbers an
/// operator reads to decide whether the pass was worth its IO.
#derive(Debug, Eq, Show)
pub(all) struct WireCompaction {
  base : Int64
  frames_before : Int32
  frames_after : Int32
  dropped_records : Int32
  bytes_before : Int32
  bytes_after : Int32
}

///|
pub fn encode_wire_compactions(entries : Array[WireCompaction]) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  buf.write_leb128(entries.length())
  for entry in entries {
    buf.write_leb128(entry.base)
    buf.write_leb128(entry.frames_before)
    buf.write_leb128(entry.frames_after)
    buf.write_leb128(entry.dropped_records)
    buf.write_leb128(entry.bytes_before)
    buf.write_leb128(entry.bytes_after)
  }
  buf.to_bytes()
}

///|
pub fn decode_wire_compactions(
  payload : Bytes,
) -> Result[Array[WireCompaction], String] {
  let reader = @codec.Reader::new(payload)
  let count = match reader.read_uleb128_len() {
    Ok(count) => count
    Err(_) => return Err("truncated compaction count")
  }
  let out : Array[WireCompaction] = []
  for _i = 0; _i < count; _i = _i + 1 {
    let base = match reader.read_uleb128() {
      Ok(base) => base.reinterpret_as_int64()
      Err(_) => return Err("truncated compaction base")
    }
    let frames_before = match reader.read_uleb128_len() {
      Ok(value) => value
      Err(_) => return Err("truncated compaction frame count")
    }
    let frames_after = match reader.read_uleb128_len() {
      Ok(value) => value
      Err(_) => return Err("truncated compaction frame count")
    }
    let dropped_records = match reader.read_uleb128_len() {
      Ok(value) => value
      Err(_) => return Err("truncated compaction drop count")
    }
    let bytes_before = match reader.read_uleb128_len() {
      Ok(value) => value
      Err(_) => return Err("truncated compaction byte count")
    }
    let bytes_after = match reader.read_uleb128_len() {
      Ok(value) => value
      Err(_) => return Err("truncated compaction byte count")
    }
    out.push(WireCompaction::{
      base,
      frames_before,
      frames_after,
      dropped_records,
      bytes_before,
      bytes_after,
    })
  }
  if reader.remaining() > 0 {
    return Err("trailing bytes after compactions")
  }
  Ok(out)
}

///|
/// Deploys a pipeline document to the broker: the same work
/// `pipeline apply` does locally (validate, compile, persist), so the
/// editor can close its loop - drag a pipeline, deploy it, produce,
/// consume - without shelling out. Validation and compilation stay in
/// the kernel; this command only carries the document.
pub const CMD_APPLY_PIPELINE = 19

///|
/// Keyed compaction (P14): drop the records below the committed floor
/// whose key occurs again below it, keeping every survivor's offset.
/// Asked of a node that **hosts** the partition: every replica compacts
/// its own copy, or a failover would resurrect deleted keys. The
/// permission table lists it as a write — it deletes records, so a
/// read-only identity must not be able to shrink a log.
pub const CMD_COMPACT = 36

// Stable error codes (client-visible contract).

///|
pub const ERR_UNSUPPORTED_VERSION = 1

///|
pub const ERR_UNKNOWN_COMMAND = 2

///|
pub const ERR_BAD_PAYLOAD = 3

///|
pub const ERR_STORAGE = 4

///|
pub const ERR_TRANSFORM = 5

///|
pub const ERR_SEQUENCE = 6

///|
/// The peer is registered but the request does not apply to its role
/// (e.g. a data command sent to the control plane's control port).
pub const ERR_WRONG_ROLE = 7

///|
pub const MAX_FRAME_PAYLOAD = 33554432

///|
/// How many bytes of records one produce request carries (P15).
///
/// Below every limit a transport or decoder enforces, on purpose: a
/// request is a *unit of progress*. A producer that puts a whole file
/// in one frame learns nothing until something refuses it — which is
/// what happened to the first 8.7 MiB produce this project ran
/// (silent connection reset, no server log). Chunking means bounded
/// memory on both sides, an answer per chunk, and failure that names
/// the chunk. The broker assigns offsets in arrival order, so the
/// chunks stay contiguous and a caller can report one range.
pub const PRODUCE_CHUNK_BYTES : Int32 = 4194304

///|
/// How much a fetch reply may carry: the protocol's own batch budget,
/// which is the largest frame a peer's decoder accepts. A reply built
/// to this is one the transport can always move; a reply that ignores
/// it is data loss with a successful-looking status (P15).
pub const FETCH_WINDOW_BYTES : Int32 = @protocol.MAX_BATCH_BYTES

///|
#derive(Debug, Eq, Show)
pub(all) struct Frame {
  cmd : Int32
  rid : Int32
  payload : Bytes
}

///|
/// Encodes one frame.
pub fn encode_frame(frame : Frame) -> Bytes {
  let out = @buffer.Buffer::Buffer()
  out.write_bytes(b"MFS"[0:3])
  out.write_byte(b'\x02')
  out.write_byte(frame.cmd.to_byte())
  out.write_uint_be(frame.rid.reinterpret_as_uint())
  out.write_uint_be(frame.payload.length().reinterpret_as_uint())
  out.write_bytes(frame.payload[0:frame.payload.length()])
  out.to_bytes()
}

///|
/// Encodes one fetch reply: the batches, then **how far the server's
/// scan advanced** (`scan_end` — the offset to ask from next).
///
/// The tail goes last and is read only when present, which is what
/// keeps the addition compatible in both directions (README 决策 29):
/// a client that predates it decodes the batches and ignores the rest,
/// and a current client talking to an older server falls back to "one
/// past the last record returned". It matters because a window is
/// byte-capped: without `scan_end` a consumer cannot tell "the log
/// ends here" from "this window was full, ask again", so it would
/// either stop early (losing data) or spin (P15).
pub fn encode_fetch_reply(batches : Array[Bytes], scan_end : Int64) -> Bytes {
  let out = @buffer.Buffer::Buffer()
  out.write_uint_be(batches.length().reinterpret_as_uint())
  for batch in batches {
    out.write_uint_be(batch.length().reinterpret_as_uint())
    out.write_bytes(batch[0:batch.length()])
  }
  out.write_int64_be(scan_end)
  out.to_bytes()
}

///|
/// The same fetch reply with an additive high-watermark tail after `scan_end`.
/// Older clients stop after `scan_end` and ignore the trailing bytes, so this
/// does not change the frame version. The watermark is the leader's log end at
/// the moment of the read; a pipeline uses it only for its backlog gauge, never
/// for delivery or committed reads.
pub fn encode_fetch_reply_with_watermark(
  batches : Array[Bytes],
  scan_end : Int64,
  high_watermark : Int64,
) -> Bytes {
  let base = encode_fetch_reply(batches, scan_end)
  let out = @buffer.Buffer::Buffer()
  out.write_bytes(base[0:base.length()])
  out.write_int64_be(high_watermark)
  out.to_bytes()
}

///|
/// Parses a frame header (13 bytes). The payload length is validated
/// against the frame limit but the payload bytes are NOT included.
pub fn decode_header(header : Bytes) -> Result[(Int32, Int32, Int32), String] {
  if header.length() != 13 {
    return Err("short frame header")
  }
  if header[0] != b'M' || header[1] != b'F' || header[2] != b'S' {
    return Err("bad frame magic")
  }
  let version = header[3].to_int()
  if version != PROTOCOL_VERSION {
    return Err("unsupported frame version \{version}")
  }
  let cmd = header[4].to_int()
  let reader = @codec.Reader::new(header)
  let _ = reader.read_bytes(5)
  let rid = match reader.read_u32_be() {
    Ok(rid) => rid.reinterpret_as_int()
    Err(_) => return Err("bad frame header")
  }
  let len = match reader.read_u32_be() {
    Ok(len) => len.reinterpret_as_int()
    Err(_) => return Err("bad frame header")
  }
  if len < 0 || len > MAX_FRAME_PAYLOAD {
    return Err("frame payload out of bounds")
  }
  Ok((cmd, rid, len))
}

///|
/// HELLO/WELCOME payload: major + minor version.
pub fn encode_hello(major : Int32, minor : Int32) -> Bytes {
  let out = @buffer.Buffer::Buffer()
  out.write_uint_be(major.reinterpret_as_uint())
  out.write_uint_be(minor.reinterpret_as_uint())
  out.to_bytes()
}

///|
pub fn decode_hello(payload : Bytes) -> Result[(Int32, Int32), String] {
  let reader = @codec.Reader::new(payload)
  let major = match reader.read_u32_be() {
    Ok(v) => v.reinterpret_as_int()
    Err(_) => return Err("bad hello payload")
  }
  let minor = match reader.read_u32_be() {
    Ok(v) => v.reinterpret_as_int()
    Err(_) => return Err("bad hello payload")
  }
  Ok((major, minor))
}

///|
/// HELLO/WELCOME with the additive capability tail. Old peers decode
/// only the first 8 bytes and ignore the tail; a new peer sees no tail
/// as "capabilities = 0" (the old peer supports none). The tail is a
/// big-endian u32 bitmask. Unknown bits are preserved for the caller to
/// ignore, so a future capability does not make this parser fail.
pub fn encode_hello_caps(major : Int32, minor : Int32, caps : Int32) -> Bytes {
  let out = @buffer.Buffer::Buffer()
  out.write_uint_be(major.reinterpret_as_uint())
  out.write_uint_be(minor.reinterpret_as_uint())
  out.write_uint_be(caps.reinterpret_as_uint())
  out.to_bytes()
}

///|
pub fn decode_hello_caps(
  payload : Bytes,
) -> Result[(Int32, Int32, Int32), String] {
  let reader = @codec.Reader::new(payload)
  let major = match reader.read_u32_be() {
    Ok(v) => v.reinterpret_as_int()
    Err(_) => return Err("bad hello payload")
  }
  let minor = match reader.read_u32_be() {
    Ok(v) => v.reinterpret_as_int()
    Err(_) => return Err("bad hello payload")
  }
  if reader.is_empty() {
    return Ok((major, minor, 0))
  }
  if reader.remaining() != 4 {
    return Err("malformed hello capability tail")
  }
  let caps = match reader.read_u32_be() {
    Ok(v) => v.reinterpret_as_int()
    Err(_) => return Err("malformed hello capability tail")
  }
  Ok((major, minor, caps))
}

///|
/// `CMD_INIT_PRODUCER` request: the producer id to re-initialize, or
/// `-1` to allocate a new one.
pub fn encode_init_producer(producer_id : Int64) -> Bytes {
  let out = @buffer.Buffer::Buffer()
  out.write_int64_be(producer_id)
  out.to_bytes()
}

///|
pub fn decode_init_producer(payload : Bytes) -> Result[Int64, String] {
  let reader = @codec.Reader::new(payload)
  let producer_id = match reader.read_i64_be() {
    Ok(value) => value
    Err(_) => return Err("bad init-producer payload")
  }
  if !reader.is_empty() {
    return Err("bad init-producer payload: trailing bytes")
  }
  Ok(producer_id)
}

///|
/// `CMD_INIT_PRODUCER` reply: the assigned producer id and epoch.
pub fn encode_producer_identity(
  producer_id : Int64,
  producer_epoch : Int32,
) -> Bytes {
  let out = @buffer.Buffer::Buffer()
  out.write_int64_be(producer_id)
  out.write_uint_be(producer_epoch.reinterpret_as_uint())
  out.to_bytes()
}

///|
pub fn decode_producer_identity(
  payload : Bytes,
) -> Result[(Int64, Int32), String] {
  let reader = @codec.Reader::new(payload)
  let producer_id = match reader.read_i64_be() {
    Ok(value) => value
    Err(_) => return Err("bad producer identity reply")
  }
  let producer_epoch = match reader.read_u32_be() {
    Ok(value) => value.reinterpret_as_int()
    Err(_) => return Err("bad producer identity reply")
  }
  if !reader.is_empty() {
    return Err("bad producer identity reply: trailing bytes")
  }
  Ok((producer_id, producer_epoch))
}

///|
/// `CMD_PRODUCER_EPOCH` reply: the coordinator's current epoch, or -1
/// when the producer id was never issued.
pub fn encode_producer_epoch(producer_epoch : Int32) -> Bytes {
  let out = @buffer.Buffer::Buffer()
  out.write_uint_be(producer_epoch.reinterpret_as_uint())
  out.to_bytes()
}

///|
/// `CMD_PRODUCER_EPOCH` request: the producer id whose coordinator epoch
/// the leader is validating. Same i64 wire shape as InitProducerId.
pub fn encode_producer_epoch_query(producer_id : Int64) -> Bytes {
  encode_init_producer(producer_id)
}

///|
pub fn decode_producer_epoch(payload : Bytes) -> Result[Int32, String] {
  let reader = @codec.Reader::new(payload)
  let epoch = match reader.read_u32_be() {
    Ok(value) => value.reinterpret_as_int()
    Err(_) => return Err("bad producer epoch reply")
  }
  if !reader.is_empty() {
    return Err("bad producer epoch reply: trailing bytes")
  }
  Ok(epoch)
}

///|
/// Error payload: u16 code + message.
pub fn encode_error(code : Int32, message : String) -> Bytes {
  let out = @buffer.Buffer::Buffer()
  out.write_uint_be(code.reinterpret_as_uint())
  let msg = @utf8.encode(message[0:message.length()])
  out.write_bytes(msg[0:msg.length()])
  out.to_bytes()
}

///|
pub fn decode_error(payload : Bytes) -> (Int32, String) {
  let reader = @codec.Reader::new(payload)
  let code = match reader.read_u32_be() {
    Ok(code) => code.reinterpret_as_int()
    Err(_) => return (-1, "malformed error payload")
  }
  let rest = match reader.read_bytes(reader.remaining()) {
    Ok(rest) => rest
    Err(_) => b""
  }
  (code, @utf8.decode_lossy(rest[0:rest.length()]))
}

// ---------------------------------------------------------------------
// Control-plane payloads (P3): a node's self-description and the
// progress it reports. Encoded as uleb128-length-prefixed UTF-8
// fields + a varint offset, matching the wire protocol's conventions
// (no JSON on the wire; the on-disk forms use JSON, the network does
// not, and a node's identity is data this project must be able to
// compare byte for byte in tests).

///|
/// The role a node plays in a cluster.
#derive(Debug, Eq, Show)
pub(all) enum NodeRole {
  /// Control plane: owns cluster metadata and elections.
  Sc
  /// Data plane: owns partition logs and serves produce/fetch.
  Spu
}

///|
/// Parses a role name; unknown names are rejected rather than
/// defaulted, so a typo cannot silently produce a data node.
pub fn parse_node_role(s : String) -> Result[NodeRole, String] {
  match s {
    "sc" => Ok(Sc)
    "spu" => Ok(Spu)
    _ => Err("unknown role '\{s}' (expected sc or spu)")
  }
}

///|
/// The wire spelling of a role.
pub fn role_name(role : NodeRole) -> String {
  match role {
    Sc => "sc"
    Spu => "spu"
  }
}

///|
/// What a node tells the control plane about itself. `leo` is the
/// node's own log end for the partition it is reporting on — empty
/// for a freshly started node or a control node, since progress is
/// per partition and this record is per node (§T21 scope: one
/// partition per topic, so a single LEO suffices and the per-partition
/// shape arrives with the placement work in T24).
#derive(Debug, Eq, Show)
pub(all) struct NodeRecord {
  id : String
  role : NodeRole
  address : String
  leo : Int64
}

///|
fn write_field(buf : @buffer.Buffer, s : String) -> Unit {
  let bytes = @utf8.encode(s[0:s.length()])
  buf.write_leb128(bytes.length())
  buf.write_bytes(bytes[0:bytes.length()])
}

///|
fn read_field(reader : @codec.Reader) -> Result[String, String] {
  let len = match reader.read_uleb128_len() {
    Ok(len) => len
    Err(_) => return Err("truncated string field")
  }
  match reader.read_bytes(len) {
    Ok(bytes) => Ok(@utf8.decode_lossy(bytes[0:bytes.length()]))
    Err(_) => Err("truncated string field")
  }
}

///|
/// Encodes a node record. Deterministic: same record, same bytes.
pub fn encode_node(record : NodeRecord) -> Bytes {
  // the sectionless form: what a node sends when it has no partition
  // reports to make (and what every pre-P7 caller expects)
  let buf : Array[PartitionReport] = []
  encode_node_full(record, buf)
}

///|
/// Decodes a node record; any malformed input is a structured error,
/// never a partially-filled record.
pub fn decode_node(payload : Bytes) -> Result[NodeRecord, String] {
  // the sectionless view of the same payload: callers that do not care
  // about per-partition reports keep this signature
  match decode_node_full(payload) {
    Ok((record, _reports)) => Ok(record)
    Err(e) => Err(e)
  }
}

///|
/// Encodes the node table reply: uleb128 count, then one node record
/// per entry (each length-prefixed).
pub fn encode_nodes(records : Array[NodeRecord]) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  buf.write_leb128(records.length())
  for record in records {
    let bytes = encode_node(record)
    buf.write_leb128(bytes.length())
    buf.write_bytes(bytes[0:bytes.length()])
  }
  buf.to_bytes()
}

///|
/// One RUN as the platform sees it (P37-2). A run is a process executing one
/// applied task: the platform does not start or stop it (that is the runner's
/// job), but it can know it exists, where it is, and how far it has come.
///
/// The design in docs/task-console.md named two verbs (register + heartbeat).
/// They are ONE verb here — the first report registers, every later one is a
/// heartbeat, and the last one carries `stopped` — because two verbs would mean
/// two permission checks and two state machines for one fact: "this run, now".
#derive(Debug, Eq, Show)
pub(all) struct RunRecord {
  id : String
  task : String
  /// The cluster revision the task came from (0 = locally applied).
  revision : Int64
  address : String
  pid : Int32
  data_dir : String
  /// The input offset this run has consumed, or -1 when its source has no
  /// offsets (a file source).
  ///
  /// On the WIRE it travels as `progress + 1`, because the codec's varints are
  /// unsigned while the writer emits signed LEB128: sending -1 verbatim came
  /// back as 127 (measured — the run listing said a file source had consumed
  /// offset 127). Reserving 0 for "no offsets" makes every value
  /// non-negative, and offset 0 still round-trips as 1.
  progress : Int64
  /// The runner's last word: false while it works, true when it stopped on
  /// purpose. SILENCE is neither — the platform derives "offline" from it,
  /// which is exactly how a killed run is told apart from a finished one.
  stopped : Bool
  /// The PLATFORM's word, not the runner's: "running", "stopped" or "offline",
  /// filled in by the table when it serves the list. A reporter leaves it
  /// empty — a run does not get to declare itself offline.
  state : String
}

///|

///|
/// Encodes one run record. Deterministic: same record, same bytes.
pub fn encode_run(record : RunRecord) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  write_field(buf, record.id)
  write_field(buf, record.task)
  buf.write_leb128(record.revision)
  write_field(buf, record.address)
  buf.write_leb128(record.pid)
  write_field(buf, record.data_dir)
  // see the field's comment: 0 on the wire means "the source has no offsets"
  let wire_progress = if record.progress < 0L {
    0L
  } else {
    record.progress + 1L
  }
  buf.write_leb128(wire_progress)
  buf.write_byte(if record.stopped { b'\x01' } else { b'\x00' })
  write_field(buf, record.state)
  buf.to_bytes()
}

///|
/// Decodes one run record; malformed input is a structured error, never a
/// partially-filled record.
pub fn decode_run(payload : Bytes) -> Result[RunRecord, String] {
  let reader = @codec.Reader::new(payload)
  let id = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if id.length() == 0 || id.length() > 200 {
    return Err("run id must be 1..200 chars")
  }
  let task = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if task.length() == 0 || task.length() > 128 {
    return Err("run task must be 1..128 chars")
  }
  let revision = match reader.read_uleb128() {
    Ok(v) => v.reinterpret_as_int64()
    Err(_) => return Err("truncated run revision")
  }
  let address = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let pid = match reader.read_uleb128() {
    Ok(v) => v.reinterpret_as_int64().to_int()
    Err(_) => return Err("truncated run pid")
  }
  let data_dir = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let progress = match reader.read_uleb128() {
    Ok(v) => {
      let wire = v.reinterpret_as_int64()
      if wire == 0L {
        -1L
      } else {
        wire - 1L
      }
    }
    Err(_) => return Err("truncated run progress")
  }
  let stopped = match reader.read_byte() {
    Ok(b) => b == b'\x01'
    Err(_) => return Err("truncated run state")
  }
  let state = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  Ok(RunRecord::{
    id,
    task,
    revision,
    address,
    pid,
    data_dir,
    progress,
    stopped,
    state,
  })
}

///|
/// Encodes a run table reply.
pub fn encode_runs(records : Array[RunRecord]) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  buf.write_leb128(records.length())
  for record in records {
    let bytes = encode_run(record)
    buf.write_leb128(bytes.length())
    buf.write_bytes(bytes[0:bytes.length()])
  }
  buf.to_bytes()
}

///|
/// Decodes a run table reply.
pub fn decode_runs(payload : Bytes) -> Result[Array[RunRecord], String] {
  let reader = @codec.Reader::new(payload)
  let count = match reader.read_uleb128() {
    Ok(count) => count.reinterpret_as_int64().to_int()
    Err(_) => return Err("truncated run count")
  }
  let out : Array[RunRecord] = []
  for i = 0; i < count; i = i + 1 {
    let _ = i
    let len = match reader.read_uleb128_len() {
      Ok(len) => len
      Err(_) => return Err("truncated run record length")
    }
    let bytes = match reader.read_bytes(len) {
      Ok(bytes) => bytes
      Err(_) => return Err("truncated run record")
    }
    match decode_run(bytes) {
      Ok(record) => out.push(record)
      Err(e) => return Err(e)
    }
  }
  Ok(out)
}

///|
/// Decodes the node table reply.
pub fn decode_nodes(payload : Bytes) -> Result[Array[NodeRecord], String] {
  let reader = @codec.Reader::new(payload)
  let count = match reader.read_uleb128_len() {
    Ok(count) => count
    Err(_) => return Err("truncated node table")
  }
  let out : Array[NodeRecord] = []
  for _ in 0..<count {
    let len = match reader.read_uleb128_len() {
      Ok(len) => len
      Err(_) => return Err("truncated node table entry")
    }
    let bytes = match reader.read_bytes(len) {
      Ok(bytes) => bytes
      Err(_) => return Err("truncated node table entry")
    }
    match decode_node(bytes) {
      Ok(record) => out.push(record)
      Err(e) => return Err("bad node record: \{e}")
    }
  }
  Ok(out)
}

// ---------------------------------------------------------------------
// Replication payloads (P3): what a follower asks for and what a
// leader answers with. Offsets travel as be64 (the wire protocol's
// convention for offsets), counts as uleb128.

///|
/// Which partition a replication request is about. One partition per
/// topic for now; the struct exists so the command does not have to
/// change shape when placement starts spreading partitions across
/// nodes (T24).
#derive(Debug, Eq, Show)
pub(all) struct PartitionRef {
  topic : String
  partition : Int32
}

///|
/// A SYNC_FETCH request: the partition and the offset to resume from.
#derive(Debug, Eq, Show)
pub(all) struct SyncRequest {
  partition : PartitionRef
  from : Int64
  max_records : Int32
  /// New followers append one byte advertising prefix-chain support. Old
  /// leaders ignore trailing bytes; an old follower sends no byte (false).
  supports_chain : Bool
}

///|
pub fn encode_sync_request(request : SyncRequest) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  write_field(buf, request.partition.topic)
  buf.write_leb128(request.partition.partition)
  buf.write_int64_be(request.from)
  buf.write_leb128(request.max_records)
  if request.supports_chain {
    buf.write_byte((1).to_byte())
  }
  buf.to_bytes()
}

///|
pub fn decode_sync_request(payload : Bytes) -> Result[SyncRequest, String] {
  let reader = @codec.Reader::new(payload)
  let topic = match read_field(reader) {
    Ok(topic) => topic
    Err(e) => return Err(e)
  }
  if !@spec.valid_topic_name(topic) {
    return Err("invalid topic name '\{topic}'")
  }
  let partition = match reader.read_uleb128_len() {
    Ok(partition) => partition
    Err(_) => return Err("truncated partition index")
  }
  let from = match reader.read_i64_be() {
    Ok(from) => from
    Err(_) => return Err("truncated offset")
  }
  let max_records = match reader.read_uleb128_len() {
    Ok(max_records) => max_records
    Err(_) => return Err("truncated record count")
  }
  if from < 0L || max_records <= 0 {
    return Err("negative offset or non-positive record count")
  }
  let mut supports_chain = false
  if !reader.is_empty() {
    let flag = match reader.read_byte() {
      Ok(byte) => byte.to_int()
      Err(_) => return Err("truncated sync request capability byte")
    }
    if flag != 1 || !reader.is_empty() {
      return Err("malformed sync request capability tail")
    }
    supports_chain = true
  }
  Ok(SyncRequest::{
    partition: PartitionRef::{ topic, partition, },
    from,
    max_records,
    supports_chain,
  })
}

///|
/// A leader's answer: raw frame bytes plus the watermarks that were
/// current when they were read. `base_offset` is where the bytes
/// start, so the follower can check it is not being handed a hole.
#derive(Debug, Eq, Show)
pub(all) struct SyncResponse {
  base_offset : Int64
  record_count : Int32
  high_watermark : Int64
  log_end_offset : Int64
  /// concatenated frames, byte-identical to the leader's segment
  frames : Bytes
  /// Additive tail (only sent when the request advertised chain support):
  /// the leader can compare prefix digest chains in SYNC_ACK.
  supports_chain : Bool
}

///|
pub fn encode_sync_response(response : SyncResponse) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  buf.write_int64_be(response.base_offset)
  buf.write_leb128(response.record_count)
  buf.write_int64_be(response.high_watermark)
  buf.write_int64_be(response.log_end_offset)
  buf.write_leb128(response.frames.length())
  buf.write_bytes(response.frames[0:response.frames.length()])
  if response.supports_chain {
    buf.write_byte((1).to_byte())
  }
  buf.to_bytes()
}

///|
pub fn decode_sync_response(payload : Bytes) -> Result[SyncResponse, String] {
  let reader = @codec.Reader::new(payload)
  let base_offset = match reader.read_i64_be() {
    Ok(v) => v
    Err(_) => return Err("truncated base offset")
  }
  let record_count = match reader.read_uleb128_len() {
    Ok(v) => v
    Err(_) => return Err("truncated record count")
  }
  let high_watermark = match reader.read_i64_be() {
    Ok(v) => v
    Err(_) => return Err("truncated high watermark")
  }
  let log_end_offset = match reader.read_i64_be() {
    Ok(v) => v
    Err(_) => return Err("truncated log end offset")
  }
  let len = match reader.read_uleb128_len() {
    Ok(v) => v
    Err(_) => return Err("truncated frame length")
  }
  let frames = match reader.read_bytes(len) {
    Ok(v) => v
    Err(_) => return Err("truncated frames")
  }
  let mut supports_chain = false
  if !reader.is_empty() {
    let flag = match reader.read_byte() {
      Ok(byte) => byte.to_int()
      Err(_) => return Err("truncated sync response capability byte")
    }
    if flag != 1 || !reader.is_empty() {
      return Err("malformed sync response capability tail")
    }
    supports_chain = true
  }
  Ok(SyncResponse::{
    base_offset,
    record_count,
    high_watermark,
    log_end_offset,
    frames,
    supports_chain,
  })
}

///|
/// A leader-side answer for one `CMD_SYNC_DIGEST` probe: the prefix digest
/// chain value at the requested frame end. `available` is false when the
/// leader cannot build the same chain (its readable first offset differs, or
/// compaction left holes / the offset is not one of its frame ends); the
/// follower then falls back to the record-level probe. It is deliberately NOT
/// an error: "I cannot answer this" is not "our prefixes differ".
#derive(Debug, Eq, Show)
pub(all) struct SyncDigestResponse {
  available : Bool
  digest : UInt32
}

///|
pub fn encode_sync_digest_request(
  partition : PartitionRef,
  first_offset : Int64,
  offset : Int64,
) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  write_field(buf, partition.topic)
  buf.write_leb128(partition.partition)
  buf.write_int64_be(first_offset)
  buf.write_int64_be(offset)
  buf.to_bytes()
}

///|
pub fn decode_sync_digest_request(
  payload : Bytes,
) -> Result[(PartitionRef, Int64, Int64), String] {
  let reader = @codec.Reader::new(payload)
  let topic = match read_field(reader) {
    Ok(topic) => topic
    Err(e) => return Err(e)
  }
  if !@spec.valid_topic_name(topic) {
    return Err("invalid topic name '\{topic}'")
  }
  let partition = match reader.read_uleb128_len() {
    Ok(partition) => partition
    Err(_) => return Err("truncated partition index")
  }
  let first_offset = match reader.read_i64_be() {
    Ok(first_offset) => first_offset
    Err(_) => return Err("truncated chain first offset")
  }
  let offset = match reader.read_i64_be() {
    Ok(offset) => offset
    Err(_) => return Err("truncated digest offset")
  }
  if first_offset < 0L || offset < first_offset {
    return Err("digest probe offsets must be ordered and non-negative")
  }
  // A probe is exactly these fields; trailing bytes would mean a sender and
  // a receiver disagree about the message, so refuse rather than ignore.
  if !reader.is_empty() {
    return Err("trailing bytes after sync digest request")
  }
  Ok((PartitionRef::{ topic, partition, }, first_offset, offset))
}

///|
pub fn encode_sync_digest_response(response : SyncDigestResponse) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  if response.available {
    buf.write_byte((1).to_byte())
    buf.write_uint_be(response.digest)
  } else {
    buf.write_byte((0).to_byte())
  }
  buf.to_bytes()
}

///|
pub fn decode_sync_digest_response(
  payload : Bytes,
) -> Result[SyncDigestResponse, String] {
  let reader = @codec.Reader::new(payload)
  let flag = match reader.read_byte() {
    Ok(byte) => byte.to_int()
    Err(_) => return Err("truncated digest response flag")
  }
  if flag == 0 {
    if !reader.is_empty() {
      return Err("trailing bytes after an unavailable digest response")
    }
    return Ok(SyncDigestResponse::{ available: false, digest: 0U, })
  }
  if flag != 1 {
    return Err("malformed digest response flag")
  }
  let digest = match reader.read_u32_be() {
    Ok(digest) => digest
    Err(_) => return Err("truncated digest value")
  }
  if !reader.is_empty() {
    return Err("trailing bytes after sync digest response")
  }
  Ok(SyncDigestResponse::{ available: true, digest, })
}

///|
/// A compaction-aware record-level prefix proof at one offset: the readable
/// first offset, how many records survive below the offset, a digest of those
/// offsets, and a digest of their offsets plus canonical record bodies. Two
/// sides compare all four: different survivor sets are a legitimate compaction
/// difference (`NotComparable`); equal sets with different content are
/// `Diverged`.
#derive(Debug, Eq, Show)
pub(all) struct SurvivorProof {
  first_offset : Int64
  count : Int64
  offsets_digest : UInt32
  content_digest : UInt32
}

///|
/// The result of comparing two survivor proofs. `NotComparable` is not
/// evidence of anything: the two logs simply kept different record sets after
/// compaction, so the caller must fall back instead of claiming a divergence.
#derive(Debug, Eq, Show)
pub(all) enum SurvivorVerdict {
  NotComparable
  Proven
  Diverged
}

///|
pub fn survivor_proof_empty() -> SurvivorProof {
  SurvivorProof::{
    first_offset: 0L,
    count: 0L,
    offsets_digest: 0U,
    content_digest: 0U,
  }
}

///|
pub fn compare_survivor_proofs(
  mine : SurvivorProof,
  theirs : SurvivorProof,
) -> SurvivorVerdict {
  if mine.first_offset != theirs.first_offset ||
    mine.count != theirs.count ||
    mine.offsets_digest != theirs.offsets_digest {
    NotComparable
  } else if mine.content_digest == theirs.content_digest {
    Proven
  } else {
    Diverged
  }
}

///|
fn write_survivor_proof(buf : @buffer.Buffer, proof : SurvivorProof) -> Unit {
  buf.write_int64_be(proof.first_offset)
  buf.write_leb128(proof.count)
  buf.write_uint_be(proof.offsets_digest)
  buf.write_uint_be(proof.content_digest)
}

///|
fn read_survivor_proof(reader : @codec.Reader) -> Result[SurvivorProof, String] {
  let first_offset = match reader.read_i64_be() {
    Ok(value) => value
    Err(_) => return Err("truncated survivor first offset")
  }
  let count = match reader.read_uleb128_len() {
    Ok(value) => value.to_int64()
    Err(_) => return Err("truncated survivor record count")
  }
  let offsets_digest = match reader.read_u32_be() {
    Ok(value) => value
    Err(_) => return Err("truncated survivor offsets digest")
  }
  let content_digest = match reader.read_u32_be() {
    Ok(value) => value
    Err(_) => return Err("truncated survivor content digest")
  }
  if first_offset < 0L || count < 0L {
    return Err("malformed survivor proof")
  }
  Ok(SurvivorProof::{ first_offset, count, offsets_digest, content_digest, })
}

///|
pub fn encode_sync_survivor_request(
  partition : PartitionRef,
  offset : Int64,
) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  write_field(buf, partition.topic)
  buf.write_leb128(partition.partition)
  buf.write_int64_be(offset)
  buf.to_bytes()
}

///|
pub fn decode_sync_survivor_request(
  payload : Bytes,
) -> Result[(PartitionRef, Int64), String] {
  let reader = @codec.Reader::new(payload)
  let topic = match read_field(reader) {
    Ok(topic) => topic
    Err(e) => return Err(e)
  }
  if !@spec.valid_topic_name(topic) {
    return Err("invalid topic name '\{topic}'")
  }
  let partition = match reader.read_uleb128_len() {
    Ok(partition) => partition
    Err(_) => return Err("truncated partition index")
  }
  let offset = match reader.read_i64_be() {
    Ok(offset) => offset
    Err(_) => return Err("truncated survivor offset")
  }
  if offset < 0L {
    return Err("survivor offset must be non-negative")
  }
  if !reader.is_empty() {
    return Err("trailing bytes after sync survivor request")
  }
  Ok((PartitionRef::{ topic, partition, }, offset))
}

///|
/// One leader's answer to a survivor probe: whether it could build a proof at
/// the requested offset, and its proof. `available:false` means "I cannot
/// answer this" (the offset is past this leader's end, or the log has no frame
/// at/below it), never "we differ".
#derive(Debug, Eq, Show)
pub(all) struct SyncSurvivorResponse {
  available : Bool
  proof : SurvivorProof
}

///|
pub fn encode_sync_survivor_response(response : SyncSurvivorResponse) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  if response.available {
    buf.write_byte((1).to_byte())
    write_survivor_proof(buf, response.proof)
  } else {
    buf.write_byte((0).to_byte())
  }
  buf.to_bytes()
}

///|
pub fn decode_sync_survivor_response(
  payload : Bytes,
) -> Result[SyncSurvivorResponse, String] {
  let reader = @codec.Reader::new(payload)
  let flag = match reader.read_byte() {
    Ok(byte) => byte.to_int()
    Err(_) => return Err("truncated survivor response flag")
  }
  if flag == 0 {
    if !reader.is_empty() {
      return Err("trailing bytes after an unavailable survivor response")
    }
    return Ok(SyncSurvivorResponse::{
      available: false,
      proof: survivor_proof_empty(),
    })
  }
  if flag != 1 {
    return Err("malformed survivor response flag")
  }
  let proof = match read_survivor_proof(reader) {
    Ok(proof) => proof
    Err(e) => return Err(e)
  }
  if !reader.is_empty() {
    return Err("trailing bytes after sync survivor response")
  }
  Ok(SyncSurvivorResponse::{ available: true, proof, })
}

///|
/// A SYNC_ACK: how far the follower has durably stored. The sender
/// identifies itself by address because that is how the leader keys
/// its progress ledger — the node's own view of who its replicas are
/// comes from the control plane, and a report must be attributable to
/// one of them (`ProgressLedger::observe` refuses strangers).
#derive(Debug, Eq, Show)
pub(all) struct SyncAck {
  partition : PartitionRef
  from : String
  leo : Int64
  /// Optional additive tail: identity of this replica's last frame ending at
  /// `leo` (base offset, record count, frame CRC). A leader that receives it
  /// counts `leo` toward the high watermark only if its own frame at that
  /// base has the same identity. Absent means an older sender (fall back to
  /// the numeric ack).
  has_anchor : Bool
  anchor_base : Int64
  anchor_records : Int64
  anchor_crc : UInt32
  /// Optional second additive tail (after the anchor): the follower's whole
  /// prefix digest chain at `leo`, starting from `chain_first_offset`. An
  /// older sender that only wrote the anchor decodes with has_chain=false.
  has_chain : Bool
  chain_first_offset : Int64
  chain_digest : UInt32
  /// Optional byte after the chain tail: this replica detected a divergence
  /// at or below the committed prefix and has stopped automatic repair.
  committed_divergence : Bool
  /// Optional third additive section (after the chain/divergence, or right
  /// after the anchor when no chain was built): the follower's compaction-aware
  /// record-level prefix proof at `leo`, introduced by the 8-byte magic
  /// `MSURVIV1`. Only a follower that learned its leader answers
  /// CMD_SYNC_SURVIVOR sends it, so an older leader never receives this
  /// magic (its frame-byte chain tail stays length-compatible).
  has_survivor : Bool
  survivor : SurvivorProof
}

///|
pub fn encode_sync_ack(ack : SyncAck) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  write_field(buf, ack.partition.topic)
  buf.write_leb128(ack.partition.partition)
  write_field(buf, ack.from)
  buf.write_int64_be(ack.leo)
  if ack.has_anchor {
    buf.write_int64_be(ack.anchor_base)
    buf.write_leb128(ack.anchor_records)
    buf.write_uint_be(ack.anchor_crc)
    if ack.has_chain {
      buf.write_int64_be(ack.chain_first_offset)
      buf.write_uint_be(ack.chain_digest)
      buf.write_byte((if ack.committed_divergence { 1 } else { 0 }).to_byte())
    }
    if ack.has_survivor {
      buf.write_bytes(b"MSURVIV1"[0:8])
      write_survivor_proof(buf, ack.survivor)
    }
  }
  buf.to_bytes()
}

///|
pub fn decode_sync_ack(payload : Bytes) -> Result[SyncAck, String] {
  let reader = @codec.Reader::new(payload)
  let topic = match read_field(reader) {
    Ok(topic) => topic
    Err(e) => return Err(e)
  }
  let partition = match reader.read_uleb128_len() {
    Ok(partition) => partition
    Err(_) => return Err("truncated partition index")
  }
  let from = match read_field(reader) {
    Ok(from) => from
    Err(e) => return Err(e)
  }
  if from.length() == 0 {
    return Err("an ack must say who sent it")
  }
  let leo = match reader.read_i64_be() {
    Ok(leo) => leo
    Err(_) => return Err("truncated leo")
  }
  if leo < 0L {
    return Err("negative leo")
  }
  // optional tail: old senders stop after `leo`
  if reader.is_empty() {
    return Ok(SyncAck::{
      partition: PartitionRef::{ topic, partition, },
      from,
      leo,
      has_anchor: false,
      anchor_base: 0L,
      anchor_records: 0L,
      anchor_crc: 0U,
      has_chain: false,
      chain_first_offset: 0L,
      chain_digest: 0U,
      committed_divergence: false,
      has_survivor: false,
      survivor: survivor_proof_empty(),
    })
  }
  let anchor_base = match reader.read_i64_be() {
    Ok(v) => v
    Err(_) => return Err("truncated content anchor base")
  }
  let anchor_records = match reader.read_uleb128_len() {
    Ok(v) => v.to_int64()
    Err(_) => return Err("truncated content anchor count")
  }
  let anchor_crc = match reader.read_u32_be() {
    Ok(v) => v
    Err(_) => return Err("truncated content anchor crc")
  }
  if anchor_base < 0L || anchor_records <= 0L {
    return Err("malformed content anchor")
  }
  if reader.is_empty() {
    return Ok(SyncAck::{
      partition: PartitionRef::{ topic, partition, },
      from,
      leo,
      has_anchor: true,
      anchor_base,
      anchor_records,
      anchor_crc,
      has_chain: false,
      chain_first_offset: 0L,
      chain_digest: 0U,
      committed_divergence: false,
      has_survivor: false,
      survivor: survivor_proof_empty(),
    })
  }
  let mut chain_first_offset = 0L
  let mut chain_digest = 0U
  let mut committed_divergence = false
  let mut has_chain = false
  let mut has_survivor = false
  let mut survivor = survivor_proof_empty()
  // The next 8 bytes are either a content chain's `chain_first_offset`
  // (non-negative, so it does not start with the magic) or the survivor
  // magic when the follower built a record-level proof but no frame chain.
  let head = match reader.read_bytes(8) {
    Ok(head) => head
    Err(_) => return Err("truncated content chain first offset")
  }
  if head == b"MSURVIV1" {
    survivor = match read_survivor_proof(reader) {
      Ok(proof) => proof
      Err(e) => return Err(e)
    }
    has_survivor = true
    if !reader.is_empty() {
      return Err("trailing bytes after survivor proof")
    }
  } else {
    let word_reader = @codec.Reader::new(head)
    chain_first_offset = match word_reader.read_i64_be() {
      Ok(v) => v
      Err(_) => return Err("truncated content chain first offset")
    }
    if chain_first_offset < 0L {
      return Err("malformed content chain")
    }
    chain_digest = match reader.read_u32_be() {
      Ok(v) => v
      Err(_) => return Err("truncated content chain digest")
    }
    has_chain = true
    if !reader.is_empty() {
      let flag = match reader.read_byte() {
        Ok(byte) => byte.to_int()
        Err(_) => return Err("truncated committed divergence flag")
      }
      if flag != 0 && flag != 1 {
        return Err("malformed committed divergence flag")
      }
      committed_divergence = flag == 1
      if !reader.is_empty() {
        let magic = match reader.read_bytes(8) {
          Ok(bytes) => bytes
          Err(_) => return Err("truncated survivor proof magic")
        }
        if magic != b"MSURVIV1" {
          return Err("malformed content chain tail")
        }
        survivor = match read_survivor_proof(reader) {
          Ok(proof) => proof
          Err(e) => return Err(e)
        }
        has_survivor = true
        if !reader.is_empty() {
          return Err("trailing bytes after survivor proof")
        }
      }
    }
  }
  Ok(SyncAck::{
    partition: PartitionRef::{ topic, partition, },
    from,
    leo,
    has_anchor: true,
    anchor_base,
    anchor_records,
    anchor_crc,
    has_chain,
    chain_first_offset,
    chain_digest,
    committed_divergence,
    has_survivor,
    survivor,
  })
}

///|
/// One entry of a data node's assignment list: which partition this
/// node holds, and the control plane's current view of it.
///
/// The list travels in the *heartbeat reply* (P7): placement is state
/// the control plane owns — a node must not invent it — and the reply
/// is the channel a node already polls, exactly like the nomination
/// travels in the leader reply (README 决策 20).
#derive(Debug, Eq, Show)
pub(all) struct AssignmentView {
  topic : String
  partition : Int32
  leader : String
  replicas : Array[String]
  nominated : String
}

///|
pub fn encode_assignments(assignments : Array[AssignmentView]) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  buf.write_leb128(assignments.length())
  for a in assignments {
    write_field(buf, a.topic)
    buf.write_leb128(a.partition)
    write_field(buf, a.leader)
    buf.write_leb128(a.replicas.length())
    for replica in a.replicas {
      write_field(buf, replica)
    }
    write_field(buf, a.nominated)
  }
  buf.to_bytes()
}

///|
pub fn decode_assignments(
  payload : Bytes,
) -> Result[Array[AssignmentView], String] {
  if payload.length() == 0 {
    // an empty reply means "nothing assigned", which is what a
    // control plane with no placements says
    return Ok([])
  }
  let reader = @codec.Reader::new(payload)
  let count = match reader.read_uleb128_len() {
    Ok(count) => count
    Err(_) => return Err("truncated assignment count")
  }
  let out : Array[AssignmentView] = []
  for _ in 0..<count {
    let topic = match read_field(reader) {
      Ok(topic) => topic
      Err(e) => return Err(e)
    }
    let partition = match reader.read_uleb128_len() {
      Ok(partition) => partition
      Err(_) => return Err("truncated assignment partition")
    }
    let leader = match read_field(reader) {
      Ok(leader) => leader
      Err(e) => return Err(e)
    }
    let replica_count = match reader.read_uleb128_len() {
      Ok(count) => count
      Err(_) => return Err("truncated assignment replica count")
    }
    let replicas : Array[String] = []
    for _ in 0..<replica_count {
      match read_field(reader) {
        Ok(replica) => replicas.push(replica)
        Err(e) => return Err(e)
      }
    }
    let nominated = match read_field(reader) {
      Ok(nominated) => nominated
      Err(e) => return Err(e)
    }
    out.push(AssignmentView::{ topic, partition, leader, replicas, nominated, })
  }
  Ok(out)
}

///|
/// The cluster's applied pipeline (P11). Distinct from
/// `CMD_APPLY_PIPELINE` (19) on purpose: that one deploys to **one**
/// broker, which is the single-process shape and stays that way; these
/// speak to the cluster, where the control plane is the authority for
/// what every data node should be running, and nodes pull.
pub const CMD_CLUSTER_PIPELINE_APPLY = 32

///|
/// Ask the control plane for the cluster's current pipeline: an empty
/// payload asks for the revision alone, a non-empty one fetches the
/// document. Two questions in one command because the heartbeat already
/// carries the revision — a node only fetches when it differs, and a
/// several-kilobyte document should not ride every heartbeat.
/// Removes one task from the cluster's task set (P37). Like APPLY it is
/// Root-only: the role table in `core/auth` lists data reads, group-member
/// commands and node commands, and everything else falls through to
/// "Root only" — which is where changing a cluster's desired state belongs.
pub const CMD_CLUSTER_PIPELINE_DELETE = 37

///|
/// A runner reporting itself (P37-2). A NODE command in the role table: a
/// forged run report is a claimed liveness, and the platform's answer to
/// "what is running" must not be writable by a read-only client.
pub const CMD_RUN_REPORT = 38

///|
/// The run table (P37-2). A data READ in the role table: an operator watching
/// what runs is not a change to the cluster's state.
pub const CMD_RUN_LIST = 39

///|
/// The control plane's task-set document (a node pulls it when the revision
/// moves; the payload is empty to ask for the revision alone).
pub const CMD_CLUSTER_PIPELINE_FETCH = 33

///|
/// A runner announcing itself as a worker (P37-5b). Distinct from
/// `CMD_RUN_REPORT`: a run says "this task's process is alive", while this
/// says "this worker exists and is available" — a worker with nothing
/// assigned to it is still a worker, and the scheduler cannot place anything
/// on a worker it has never heard from. The REPLY is this worker's placement
/// (which task names it should run), so placement rides a channel the worker
/// already polls — the same shape partition placement uses (决策 20/29).
/// A NODE command in the role table: a forged beat is a claimed capacity.
pub const CMD_WORKER_HEARTBEAT = 40

///|
/// The scheduling table (P37-5b): desired (the cluster's task set) against
/// actual (the run table), one row per task. A data READ — watching the
/// reconciliation is not a change to the cluster's state.
pub const CMD_SCHEDULE_LIST = 41

///|
/// `task start/stop --remote` (P37-5b): flips one task's `enabled` bit in the
/// CLUSTER's task set — the same write the local `task stop` does to a data
/// dir, one level up. The scheduler picks the flip up on its next tick and
/// the owning worker stops (or starts) the child; nobody is dialed (决策 20).
/// Root-only by omission from both closed tables (`auth.permit` denies any
/// command it does not list for everyone but Root) — changing what runs on
/// every worker is an operator's action, the same class as publishing the
/// task set itself.
pub const CMD_TASK_ENABLED = 42

///|
/// Planned leadership handoff (online drain). Root-only by omission from the
/// non-root tables: an operator action, like task enable. The data node is
/// never dialed — the control plane withdraws its leader view first and only
/// nominates a replacement after the node has confirmed the step-down through
/// a later heartbeat.
pub const CMD_NODE_DRAIN = 44

///|
/// Fetch one function set by name (P11/T54). The control plane holds
/// the authoritative copy; a node that needs one pulls it and validates
/// it locally, so the publish-time check runs where the asset runs.
pub const CMD_FUNCTION_SET_FETCH = 34

///|
/// Ask the control plane for a dry-run plan of a task-set change: the same
/// three shapes as CMD_CLUSTER_PIPELINE_APPLY, but read-only. The reply is a
/// ClusterPlan (base revision, plan_id and rendered diff). Root-only by
/// omission from the non-root tables: the cluster task set is an operator
/// surface, like apply/delete, and a plan must not widen who can see it.
pub const CMD_CLUSTER_PIPELINE_PLAN = 55

///|
/// C2 transaction coordinator commands (JSON payloads; the coordinator is
/// `serve` standalone or `sc` in a cluster). BEGIN persists a new open
/// transaction, ADD_PARTITIONS registers participant topic/partitions, COMMIT
/// and ABORT persist the decision before any partition marker is written.
/// STATUS may observe and persist a timeout abort. BEGIN/ADD/COMMIT/ABORT are
/// producer write capabilities (ReadWrite); STATUS is the data-node/operator
/// lookup (Node/Root) a leader uses to validate transactional batches and
/// markers.
pub const CMD_TXN_BEGIN = 56

///|
pub const CMD_TXN_ADD_PARTITIONS = 57

///|
pub const CMD_TXN_COMMIT = 58

///|
pub const CMD_TXN_ABORT = 59

///|
pub const CMD_TXN_STATUS = 60

///|
/// Writes a commit or abort marker to one participant partition log, through
/// that partition's leader. A leader accepts a marker only when the
/// coordinator's durable decision matches it, the transaction lists the
/// partition, and the transaction is not open. Markers are zero-record frames:
/// they consume no offset and never appear as user records.
pub const CMD_TXN_MARKER = 61

///|
/// Reads the C2 transaction view of one partition log: log end, last stable
/// offset (first open transaction's first offset, or LEO when none is open),
/// markers in log order, and open transactions. It is a read of the partition
/// and never changes the log; C3's read_committed filter builds on the same
/// scan.
pub const CMD_TXN_LOG_STATE = 62

///|
/// C3 opt-in read mode: the same payload/reply shapes as `CMD_FETCH` and
/// `CMD_FETCH_PARTITION`, but the leader filters by transaction visibility:
/// only records below the last stable offset (LSO) are eligible, open and
/// aborted transactions are skipped, committed transactions and
/// non-transactional records are returned, and markers are never records.
/// New commands (not a trailing flag on the old ones) keep every old fetch
/// frame's semantics byte-identical; an old node refuses these by unknown
/// command.
pub const CMD_FETCH_READ_COMMITTED = 63

///|
pub const CMD_FETCH_PARTITION_READ_COMMITTED = 64

///|
/// C4 recovery/inspection: list one owner's transactions (`{owner, state?}`),
/// returning full transaction records. Used by a transactional pipeline at
/// startup to finish marker writes for committed/aborted decisions and abort
/// open ones left by a crashed run. ReadWrite/Root; not tenant-scoped in the
/// C4 first slice (documented boundary).
pub const CMD_TXN_LIST = 65

///|
/// C4 T1 committed-offset lookup: `{group}` returns the maximum committed
/// next-offset per topic/partition over the group's committed transactions.
/// Used by a transactional group source at startup/rebalance instead of
/// reading `groups.json`.
pub const CMD_TXN_OFFSET_FETCH = 66

///|
/// The control plane's dry-run plan reply: the revision the plan was computed
/// against, a content plan_id that `apply --remote --plan-id` can require,
/// and the rendered plan text (same task/graph diff vocabulary as local plan).
#derive(Debug, Eq, Show)
pub(all) struct ClusterPlan {
  revision : Int64
  plan_id : String
  text : String
}

///|
pub fn encode_cluster_plan(plan : ClusterPlan) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  buf.write_leb128(plan.revision)
  write_field(buf, plan.plan_id)
  write_field(buf, plan.text)
  buf.to_bytes()
}

///|
pub fn decode_cluster_plan(payload : Bytes) -> Result[ClusterPlan, String] {
  let reader = @codec.Reader::new(payload)
  let revision = match reader.read_uleb128() {
    Ok(revision) => revision.reinterpret_as_int64()
    Err(_) => return Err("truncated plan revision")
  }
  let plan_id = match read_field(reader) {
    Ok(value) => value
    Err(e) => return Err(e)
  }
  let text = match read_field(reader) {
    Ok(value) => value
    Err(e) => return Err(e)
  }
  Ok(ClusterPlan::{ revision, plan_id, text, })
}

///|
/// The cluster pipeline as it travels: a monotonic revision and, when
/// asked for, the document itself.
#derive(Debug, Eq, Show)
pub(all) struct ClusterPipeline {
  revision : Int64
  /// The cluster's TASK-SET document (P37), or empty when the control plane
  /// has nothing applied. It was one spec before the set existed; the wire
  /// shape (a revision and one string) is unchanged, and an older reader
  /// refuses a set document it cannot parse as a spec rather than misreading
  /// it — noisy, never silent.
  document : String
}

///|
pub fn encode_cluster_pipeline(pipeline : ClusterPipeline) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  buf.write_leb128(pipeline.revision)
  write_field(buf, pipeline.document)
  buf.to_bytes()
}

///|
pub fn decode_cluster_pipeline(
  payload : Bytes,
) -> Result[ClusterPipeline, String] {
  let reader = @codec.Reader::new(payload)
  let revision = match reader.read_uleb128() {
    Ok(revision) => revision.reinterpret_as_int64()
    Err(_) => return Err("truncated pipeline revision")
  }
  let document = match read_field(reader) {
    Ok(document) => document
    Err(e) => return Err(e)
  }
  Ok(ClusterPipeline::{ revision, document, })
}

///|
/// How far consumers have committed on one partition, as the control
/// plane tells the node that holds it (P9/T50). The holder needs this
/// to answer one question honestly: what may retention delete? The
/// committed prefix bounds it from one side, the slowest consumer from
/// the other, and only the coordinator knows the second.
#derive(Debug, Eq, Show)
pub(all) struct GroupFloor {
  topic : String
  partition : Int32
  /// the oldest offset any group still needs. Deliberately *not*
  /// "absent means zero": absence means no group is consuming this
  /// partition, which is a different fact from "a group is at zero".
  floor : Int64
}

///|
/// The assignments payload with the consumer floors appended as an
/// optional section — the same additive shape the node record uses, so
/// a reader that predates floors reads the assignments and ignores the
/// tail.
pub fn encode_assignments_full(
  assignments : Array[AssignmentView],
  floors : Array[GroupFloor],
  pipeline_revision : Int64,
) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  let head = encode_assignments(assignments)
  buf.write_bytes(head[0:head.length()])
  buf.write_leb128(floors.length())
  for floor in floors {
    write_field(buf, floor.topic)
    buf.write_leb128(floor.partition)
    buf.write_leb128(floor.floor)
  }
  // the cluster's pipeline revision (P11): the node compares it with
  // what it runs and pulls the document only when it differs
  buf.write_leb128(pipeline_revision)
  buf.to_bytes()
}

///|
/// Decodes assignments and, when present, the floors that follow them.
pub fn decode_assignments_full(
  payload : Bytes,
) -> Result[(Array[AssignmentView], Array[GroupFloor], Int64), String] {
  let assignments = match decode_assignments(payload) {
    Ok(assignments) => assignments
    Err(e) => return Err(e)
  }
  let floors : Array[GroupFloor] = []
  if payload.length() == 0 {
    return Ok((assignments, floors, 0L))
  }
  // walk the same bytes the assignments decoder walked, then read on
  let reader = @codec.Reader::new(payload)
  let count = match reader.read_uleb128_len() {
    Ok(count) => count
    Err(_) => return Err("truncated assignment count")
  }
  for _i = 0; _i < count; _i = _i + 1 {
    let _ = match read_field(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let _ = match reader.read_uleb128_len() {
      Ok(v) => v
      Err(_) => return Err("truncated assignment partition")
    }
    let _ = match read_field(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let replicas = match reader.read_uleb128_len() {
      Ok(count) => count
      Err(_) => return Err("truncated assignment replica count")
    }
    for _j = 0; _j < replicas; _j = _j + 1 {
      let _ = match read_field(reader) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
    }
    let _ = match read_field(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
  }
  // the optional tails: absent when the peer predates them
  match reader.read_uleb128_len() {
    Err(_) => Ok((assignments, floors, 0L))
    Ok(floor_count) => {
      for _i = 0; _i < floor_count; _i = _i + 1 {
        let topic = match read_field(reader) {
          Ok(v) => v
          Err(e) => return Err(e)
        }
        let partition = match reader.read_uleb128_len() {
          Ok(v) => v
          Err(_) => return Err("truncated floor partition")
        }
        let floor = match reader.read_uleb128() {
          Ok(v) => v.reinterpret_as_int64()
          Err(_) => return Err("truncated floor offset")
        }
        floors.push(GroupFloor::{ topic, partition, floor, })
      }
      // and the pipeline revision after them, if this peer sends one
      let revision = match reader.read_uleb128() {
        Ok(revision) => revision.reinterpret_as_int64()
        Err(_) => 0L
      }
      Ok((assignments, floors, revision))
    }
  }
}

///|
/// One partition's progress as a node reports it: enough for the
/// control plane to weigh candidates per partition instead of trusting
/// one node-level number (P7).
#derive(Debug, Eq, Show)
pub(all) struct PartitionReport {
  topic : String
  partition : Int32
  leo : Int64
}

///|
/// The node report with its per-partition section. The section is
/// **appended** and optional: `decode_node` (no section expected) has
/// never checked that the reader was drained, so an older decoder
/// reads the record and ignores the tail, and this decoder treats a
/// missing tail as "no reports" — the extension is compatible in both
/// directions, which is the bar for not bumping the frame version.
pub fn encode_node_full(
  record : NodeRecord,
  reports : Array[PartitionReport],
) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  write_field(buf, record.id)
  write_field(buf, role_name(record.role))
  write_field(buf, record.address)
  buf.write_leb128(record.leo)
  buf.write_leb128(reports.length())
  for report in reports {
    write_field(buf, report.topic)
    buf.write_leb128(report.partition)
    buf.write_leb128(report.leo)
  }
  buf.to_bytes()
}

///|
pub fn decode_node_full(
  payload : Bytes,
) -> Result[(NodeRecord, Array[PartitionReport]), String] {
  let reader = @codec.Reader::new(payload)
  let id = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if id.length() == 0 || id.length() > 128 {
    return Err("node id must be 1..128 chars")
  }
  let role = match read_field(reader) {
    Ok(v) =>
      match parse_node_role(v) {
        Ok(role) => role
        Err(e) => return Err(e)
      }
    Err(e) => return Err(e)
  }
  let address = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if address.length() == 0 {
    return Err("node address must not be empty")
  }
  let leo = match reader.read_uleb128() {
    Ok(leo) => leo.reinterpret_as_int64()
    Err(_) => return Err("truncated leo field")
  }
  let reports : Array[PartitionReport] = []
  // optional tail: absent when the peer predates per-partition reports
  match reader.read_uleb128_len() {
    Err(_) => ()
    Ok(count) =>
      for _ in 0..<count {
        let topic = match read_field(reader) {
          Ok(topic) => topic
          Err(e) => return Err(e)
        }
        let partition = match reader.read_uleb128_len() {
          Ok(partition) => partition
          Err(_) => return Err("truncated partition report")
        }
        let leo = match reader.read_uleb128() {
          Ok(leo) => leo.reinterpret_as_int64()
          Err(_) => return Err("truncated partition report leo")
        }
        reports.push(PartitionReport::{ topic, partition, leo, })
      }
  }
  Ok((NodeRecord::{ id, role, address, leo, }, reports))
}

///|
/// A CMD_LEADER request: which partition the caller is asking about.
pub fn encode_partition_ref(ref : PartitionRef) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  write_field(buf, ref.topic)
  buf.write_leb128(ref.partition)
  buf.to_bytes()
}

///|
pub fn decode_partition_ref(payload : Bytes) -> Result[PartitionRef, String] {
  let reader = @codec.Reader::new(payload)
  let topic = match read_field(reader) {
    Ok(topic) => topic
    Err(e) => return Err(e)
  }
  let partition = match reader.read_uleb128_len() {
    Ok(partition) => partition
    Err(_) => return Err("truncated partition index")
  }
  Ok(PartitionRef::{ topic, partition, })
}

///|
/// The CMD_LEADER answer: who leads a partition and who else holds
/// it. An empty leader means the control plane has no assignment —
/// a legitimate answer, not an error: a partition without a live
/// leader is a state the caller waits out rather than a fault to
/// retry. The replica list is what lets the leader build its
/// progress ledger without inventing members.
#derive(Debug, Eq, Show)
pub(all) struct PartitionView {
  leader : String
  /// addresses of every replica, leader included when assigned
  replicas : Array[String]
  /// the replica the control plane is offering this partition to, or
  /// "" when no election is pending. A node that finds itself here
  /// promotes itself and confirms.
  nominated : String
}

///|
pub fn encode_partition_view(view : PartitionView) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  write_field(buf, view.leader)
  buf.write_leb128(view.replicas.length())
  for replica in view.replicas {
    write_field(buf, replica)
  }
  write_field(buf, view.nominated)
  buf.to_bytes()
}

///|
pub fn decode_partition_view(payload : Bytes) -> Result[PartitionView, String] {
  let reader = @codec.Reader::new(payload)
  let leader = match read_field(reader) {
    Ok(leader) => leader
    Err(e) => return Err(e)
  }
  let count = match reader.read_uleb128_len() {
    Ok(count) => count
    Err(_) => return Err("truncated replica count")
  }
  let replicas : Array[String] = []
  for _ in 0..<count {
    match read_field(reader) {
      Ok(replica) => replicas.push(replica)
      Err(e) => return Err(e)
    }
  }
  let nominated = match read_field(reader) {
    Ok(nominated) => nominated
    Err(e) => return Err(e)
  }
  if !reader.is_empty() {
    return Err("trailing bytes after partition view")
  }
  Ok(PartitionView::{ leader, replicas, nominated, })
}

///|
/// The CMD_OFFSET_INFO answer: a partition's watermarks.
pub fn encode_offset_info(
  high_watermark : Int64,
  log_end_offset : Int64,
) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  buf.write_int64_be(high_watermark)
  buf.write_int64_be(log_end_offset)
  buf.to_bytes()
}

///|
pub fn decode_offset_info(payload : Bytes) -> Result[(Int64, Int64), String] {
  let reader = @codec.Reader::new(payload)
  let hw = match reader.read_i64_be() {
    Ok(hw) => hw
    Err(_) => return Err("truncated high watermark")
  }
  let leo = match reader.read_i64_be() {
    Ok(leo) => leo
    Err(_) => return Err("truncated log end offset")
  }
  Ok((hw, leo))
}

///|
/// A quorum-ack query: which partition and the exclusive end offset the batch
/// must be durable through.
#derive(Debug, Eq, Show)
pub(all) struct AckQuery {
  topic : String
  partition : Int32
  target : Int64
}

///|
pub fn encode_ack_query(query : AckQuery) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  write_field(buf, query.topic)
  buf.write_leb128(query.partition)
  buf.write_int64_be(query.target)
  buf.to_bytes()
}

///|
pub fn decode_ack_query(payload : Bytes) -> Result[AckQuery, String] {
  let reader = @codec.Reader::new(payload)
  let topic = match read_field(reader) {
    Ok(topic) => topic
    Err(e) => return Err(e)
  }
  let partition = match reader.read_uleb128_len() {
    Ok(partition) => partition
    Err(_) => return Err("truncated ack query partition")
  }
  let target = match reader.read_i64_be() {
    Ok(target) => target
    Err(_) => return Err("truncated ack target")
  }
  if target < 0L {
    return Err("ack target must not be negative")
  }
  Ok(AckQuery::{ topic, partition, target, })
}

///|
/// A leader's answer to a quorum-ack query. `acked` counts replica-set members
/// whose known durable LEO is at least the queried target; the leader itself
/// is one of them. The caller compares it with `quorum = replicas / 2 + 1`.
#derive(Debug, Eq, Show)
pub(all) struct AckInfo {
  leader_leo : Int64
  acked : Int64
  quorum : Int64
  replicas : Int64
}

///|
pub fn encode_ack_info(info : AckInfo) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  buf.write_int64_be(info.leader_leo)
  buf.write_int64_be(info.acked)
  buf.write_int64_be(info.quorum)
  buf.write_int64_be(info.replicas)
  buf.to_bytes()
}

///|
pub fn decode_ack_info(payload : Bytes) -> Result[AckInfo, String] {
  let reader = @codec.Reader::new(payload)
  let leader_leo = match reader.read_i64_be() {
    Ok(v) => v
    Err(_) => return Err("truncated ack leader leo")
  }
  let acked = match reader.read_i64_be() {
    Ok(v) => v
    Err(_) => return Err("truncated ack count")
  }
  let quorum = match reader.read_i64_be() {
    Ok(v) => v
    Err(_) => return Err("truncated ack quorum")
  }
  let replicas = match reader.read_i64_be() {
    Ok(v) => v
    Err(_) => return Err("truncated ack replica count")
  }
  Ok(AckInfo::{ leader_leo, acked, quorum, replicas, })
}

///|
/// A confirmation: which partition, and who took it. The control
/// plane accepts it only from the node it offered the partition to,
/// so a confirmation cannot create leadership — only report the one
/// it authorized.
#derive(Debug, Eq, Show)
pub(all) struct Confirmation {
  partition : PartitionRef
  candidate : String
}

///|
pub fn encode_confirmation(confirmation : Confirmation) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  write_field(buf, confirmation.partition.topic)
  buf.write_leb128(confirmation.partition.partition)
  write_field(buf, confirmation.candidate)
  buf.to_bytes()
}

///|
pub fn decode_confirmation(payload : Bytes) -> Result[Confirmation, String] {
  let reader = @codec.Reader::new(payload)
  let topic = match read_field(reader) {
    Ok(topic) => topic
    Err(e) => return Err(e)
  }
  let partition = match reader.read_uleb128_len() {
    Ok(partition) => partition
    Err(_) => return Err("truncated partition index")
  }
  let candidate = match read_field(reader) {
    Ok(candidate) => candidate
    Err(e) => return Err(e)
  }
  if candidate.length() == 0 {
    return Err("a confirmation needs a candidate")
  }
  if !reader.is_empty() {
    return Err("trailing bytes after confirmation")
  }
  Ok(Confirmation::{
    partition: PartitionRef::{ topic, partition, },
    candidate,
  })
}

///|
/// A topic declaration as it travels: the same fields as the metadata
/// store's, encoded with the protocol's conventions.
#derive(Debug, Eq, Show)
pub(all) struct WireTopic {
  name : String
  partitions : Int32
  replication_factor : Int32
}

///|
pub fn encode_wire_topic(topic : WireTopic) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  write_field(buf, topic.name)
  buf.write_leb128(topic.partitions)
  buf.write_leb128(topic.replication_factor)
  buf.to_bytes()
}

///|
pub fn decode_wire_topic(payload : Bytes) -> Result[WireTopic, String] {
  let reader = @codec.Reader::new(payload)
  let name = match read_field(reader) {
    Ok(name) => name
    Err(e) => return Err(e)
  }
  let partitions = match reader.read_uleb128_len() {
    Ok(partitions) => partitions
    Err(_) => return Err("truncated partition count")
  }
  let replication_factor = match reader.read_uleb128_len() {
    Ok(rf) => rf
    Err(_) => return Err("truncated replication factor")
  }
  if !reader.is_empty() {
    return Err("trailing bytes after topic declaration")
  }
  Ok(WireTopic::{ name, partitions, replication_factor, })
}

///|
/// The topic list reply: uleb128 count, then one declaration each.
pub fn encode_wire_topics(topics : Array[WireTopic]) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  buf.write_leb128(topics.length())
  for topic in topics {
    let bytes = encode_wire_topic(topic)
    buf.write_leb128(bytes.length())
    buf.write_bytes(bytes[0:bytes.length()])
  }
  buf.to_bytes()
}

///|
pub fn decode_wire_topics(payload : Bytes) -> Result[Array[WireTopic], String] {
  let reader = @codec.Reader::new(payload)
  let count = match reader.read_uleb128_len() {
    Ok(count) => count
    Err(_) => return Err("truncated topic list")
  }
  let out : Array[WireTopic] = []
  for _ in 0..<count {
    let len = match reader.read_uleb128_len() {
      Ok(len) => len
      Err(_) => return Err("truncated topic list entry")
    }
    let bytes = match reader.read_bytes(len) {
      Ok(bytes) => bytes
      Err(_) => return Err("truncated topic list entry")
    }
    match decode_wire_topic(bytes) {
      Ok(topic) => out.push(topic)
      Err(e) => return Err("bad topic declaration: \{e}")
    }
  }
  Ok(out)
}

///|
/// A partitioned produce: topic + partition + one batch frame.
pub fn encode_partitioned_produce(
  topic : String,
  partition : Int32,
  batch : Bytes,
) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  write_field(buf, topic)
  buf.write_leb128(partition)
  buf.write_bytes(batch[0:batch.length()])
  buf.to_bytes()
}

///|
/// Decodes the partitioned produce request (topic, partition, frame).
pub fn decode_partitioned_produce(
  payload : Bytes,
) -> Result[(String, Int32, Bytes), String] {
  let reader = @codec.Reader::new(payload)
  let topic = match read_field(reader) {
    Ok(topic) => topic
    Err(e) => return Err(e)
  }
  if !@spec.valid_topic_name(topic) {
    return Err("invalid topic name '\{topic}'")
  }
  let partition = match reader.read_uleb128_len() {
    Ok(partition) => partition
    Err(_) => return Err("truncated partition index")
  }
  if partition < 0 {
    return Err("negative partition index")
  }
  let frame = match reader.read_bytes(reader.remaining()) {
    Ok(frame) => frame
    Err(_) => return Err("truncated batch frame")
  }
  Ok((topic, partition, frame))
}

///|
/// A partitioned fetch: topic + partition + from + max.
pub fn encode_partitioned_fetch(
  topic : String,
  partition : Int32,
  from : Int64,
  max : Int32,
) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  write_field(buf, topic)
  buf.write_leb128(partition)
  buf.write_int64_be(from)
  buf.write_uint_be(max.reinterpret_as_uint())
  buf.to_bytes()
}

///|
pub fn decode_partitioned_fetch(
  payload : Bytes,
) -> Result[(String, Int32, Int64, Int32), String] {
  let reader = @codec.Reader::new(payload)
  let topic = match read_field(reader) {
    Ok(topic) => topic
    Err(e) => return Err(e)
  }
  if !@spec.valid_topic_name(topic) {
    return Err("invalid topic name '\{topic}'")
  }
  let partition = match reader.read_uleb128_len() {
    Ok(partition) => partition
    Err(_) => return Err("truncated partition index")
  }
  let from = match reader.read_i64_be() {
    Ok(from) => from
    Err(_) => return Err("truncated offset")
  }
  // max is u32 BE, matching the unpartitioned FETCH payload exactly
  let max = match reader.read_u32_be() {
    Ok(max) => max.reinterpret_as_int()
    Err(_) => return Err("truncated record count")
  }
  if from < 0L || max <= 0 {
    return Err("negative offset or non-positive record count")
  }
  Ok((topic, partition, from, max))
}

///|
/// Decodes an optional partition reference: an empty payload means
/// "partition 0" (the pre-P5 clients' shape, which must keep working),
/// anything else is `encode_partition_ref`'s output.
pub fn decode_partition_ref_opt(
  payload : Bytes,
) -> Result[PartitionRef, String] {
  if payload.length() == 0 {
    return Ok(PartitionRef::{ topic: "", partition: 0, })
  }
  decode_partition_ref(payload)
}

// ---------------------------------------------------------------------
// Worker scheduling (P37-5b): a runner's availability claim, and the
// placement the control plane answers it with.

///|
/// One worker's beat: who it is and where it lives. There is no "state"
/// field — a beat IS the claim "I am here and I am available", and silence
/// is the only way to say otherwise (the control plane derives absence by
/// sweeping, exactly as it does for nodes and runs).
#derive(Debug, Eq, Show)
pub(all) struct WorkerBeat {
  /// The worker id this runner was started with (`--worker`), which is the
  /// name a task's `target` is matched against.
  worker : String
  address : String
  data_dir : String
  /// Optional trailing field: how many tasks this worker is willing to run at
  /// once (0 = unlimited, the pre-capacity behaviour). Written only when
  /// non-zero, so a control plane that predates it reads the same bytes.
  max_tasks : Int32
}

///|
pub fn encode_worker_beat(beat : WorkerBeat) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  write_field(buf, beat.worker)
  write_field(buf, beat.address)
  write_field(buf, beat.data_dir)
  if beat.max_tasks > 0 {
    buf.write_leb128(beat.max_tasks)
  }
  buf.to_bytes()
}

///|
pub fn decode_worker_beat(payload : Bytes) -> Result[WorkerBeat, String] {
  let reader = @codec.Reader::new(payload)
  let worker = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if worker.length() == 0 || worker.length() > 64 {
    return Err("worker id must be 1..64 chars")
  }
  let address = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let data_dir = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let mut max_tasks = 0
  if !reader.is_empty() {
    max_tasks = match reader.read_uleb128_len() {
      Ok(v) => v
      Err(_) => return Err("truncated worker task capacity")
    }
  }
  Ok(WorkerBeat::{ worker, address, data_dir, max_tasks, })
}

///|
/// What a worker is told to run, in the reply to its beat.
///
/// `has_set` is the whole reason this is a struct and not a bare list: a
/// control plane with no task set has nothing to reconcile, and an empty
/// task list in that case means "I have no opinion", not "run nothing".
/// A worker that cannot tell those apart would stop running a locally
/// applied set the moment it was pointed at a fresh control plane.
#derive(Debug, Eq, Show)
pub(all) struct WorkerPlacement {
  has_set : Bool
  revision : Int64
  tasks : Array[String]
}

///|
pub fn encode_worker_placement(placement : WorkerPlacement) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  buf.write_byte(if placement.has_set { b'\x01' } else { b'\x00' })
  buf.write_leb128(placement.revision)
  buf.write_leb128(placement.tasks.length())
  for task in placement.tasks {
    write_field(buf, task)
  }
  buf.to_bytes()
}

///|
pub fn decode_worker_placement(
  payload : Bytes,
) -> Result[WorkerPlacement, String] {
  let reader = @codec.Reader::new(payload)
  let has_set = match reader.read_byte() {
    Ok(b) => b == b'\x01'
    Err(_) => return Err("truncated placement flag")
  }
  let revision = match reader.read_uleb128() {
    Ok(v) => v.reinterpret_as_int64()
    Err(_) => return Err("truncated placement revision")
  }
  let count = match reader.read_uleb128_len() {
    Ok(count) => count
    Err(_) => return Err("truncated placement task count")
  }
  let tasks : Array[String] = []
  for _ in 0..<count {
    match read_field(reader) {
      Ok(name) => tasks.push(name)
      Err(e) => return Err(e)
    }
  }
  Ok(WorkerPlacement::{ has_set, revision, tasks, })
}

///|
/// One row of the scheduling table: a task, where it declared it wants to
/// run, who the control plane gave it to, and what is actually happening.
#derive(Debug, Eq, Show)
pub(all) struct ScheduleRow {
  task : String
  /// Where the task declared it wants to run: a node id, or "any".
  target : String
  /// The worker the control plane assigned it to, or "" when nothing could
  /// take it.
  owner : String
  /// `pending` (no live worker can take it), `assigned` (given to a worker,
  /// no run reporting yet) or `running` (a run is reporting).
  state : String
  /// Why a row is not running. Empty when it is — a reason that has to be
  /// filled in is a reason that gets written.
  reason : String
}

///|
pub fn encode_schedule_rows(rows : Array[ScheduleRow]) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  buf.write_leb128(rows.length())
  for row in rows {
    write_field(buf, row.task)
    write_field(buf, row.target)
    write_field(buf, row.owner)
    write_field(buf, row.state)
    write_field(buf, row.reason)
  }
  buf.to_bytes()
}

///|
pub fn decode_schedule_rows(
  payload : Bytes,
) -> Result[Array[ScheduleRow], String] {
  let reader = @codec.Reader::new(payload)
  let count = match reader.read_uleb128_len() {
    Ok(count) => count
    Err(_) => return Err("truncated schedule row count")
  }
  let out : Array[ScheduleRow] = []
  for _ in 0..<count {
    let task = match read_field(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let target = match read_field(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let owner = match read_field(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let state = match read_field(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let reason = match read_field(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    out.push(ScheduleRow::{ task, target, owner, state, reason, })
  }
  Ok(out)
}

///|
/// `task start/stop --remote`: which task, and what it should become. One
/// field plus one byte — a flip is not a document, and shipping the whole
/// set back would let a stale client overwrite its neighbours' tasks.
pub fn encode_task_enabled(name : String, enabled : Bool) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  write_field(buf, name)
  buf.write_byte(if enabled { b'\x01' } else { b'\x00' })
  buf.to_bytes()
}

///|
pub fn decode_task_enabled(payload : Bytes) -> Result[(String, Bool), String] {
  let reader = @codec.Reader::new(payload)
  let name = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if name.length() == 0 {
    return Err("task name must not be empty")
  }
  let byte = match reader.read_byte() {
    Ok(b) => b
    Err(_) => return Err("truncated enabled flag")
  }
  match byte {
    0 => Ok((name, false))
    1 => Ok((name, true))
    _ => Err("enabled flag must be 0 or 1")
  }
}

///|
/// `cluster drain`: ask the control plane for the current state of a node's
/// drain, start one, or cancel one.
pub const NODE_DRAIN_STATUS : Int32 = 0

///|
pub const NODE_DRAIN_START : Int32 = 1

///|
pub const NODE_DRAIN_CANCEL : Int32 = 2

///|
/// A node's drain state as the control plane sees it. `led` is the number
/// of partitions whose leader is still this node (the handoff has not
/// completed); `pending` is how many of those already have an unconfirmed
/// nomination. Waiting for both to reach zero is what makes `--wait` mean
/// "safe to stop this node now".
#derive(Debug, Eq, Show)
pub(all) struct NodeDrainStatus {
  active : Bool
  led : Int32
  pending : Int32
}

///|
pub fn encode_node_drain_request(address : String, op : Int32) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  write_field(buf, address)
  buf.write_byte(op.to_byte())
  buf.to_bytes()
}

///|
pub fn decode_node_drain_request(
  payload : Bytes,
) -> Result[(String, Int32), String] {
  let reader = @codec.Reader::new(payload)
  let address = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if address.length() == 0 {
    return Err("drain node address must not be empty")
  }
  let op = match reader.read_byte() {
    Ok(b) => b.to_int()
    Err(_) => return Err("truncated drain operation")
  }
  if op < 0 || op > 2 {
    return Err("drain operation must be 0 (status), 1 (start) or 2 (cancel)")
  }
  if !reader.is_empty() {
    return Err("trailing bytes after drain request")
  }
  Ok((address, op))
}

///|
pub fn encode_node_drain_status(status : NodeDrainStatus) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  buf.write_byte(if status.active { b'\x01' } else { b'\x00' })
  buf.write_leb128(status.led)
  buf.write_leb128(status.pending)
  buf.to_bytes()
}

///|
pub fn decode_node_drain_status(
  payload : Bytes,
) -> Result[NodeDrainStatus, String] {
  let reader = @codec.Reader::new(payload)
  let flag = match reader.read_byte() {
    Ok(b) => b
    Err(_) => return Err("truncated drain active flag")
  }
  let active = match flag {
    0 => false
    1 => true
    _ => return Err("drain active flag must be 0 or 1")
  }
  let led = match reader.read_uleb128_len() {
    Ok(n) => n
    Err(_) => return Err("truncated drain led count")
  }
  let pending = match reader.read_uleb128_len() {
    Ok(n) => n
    Err(_) => return Err("truncated drain pending count")
  }
  if !reader.is_empty() {
    return Err("trailing bytes after drain status")
  }
  Ok(NodeDrainStatus::{ active, led, pending, })
}

///|
/// Root-only node retirement: evacuate every leader (through the existing
/// drain) and every follower slot (through learner migrations) from one data
/// node, then mark it retired so it receives no new partitions. Distinct from
/// a drain, which only moves leadership and keeps the node's copies.
pub const CMD_NODE_RETIRE = 50

///|
pub const NODE_RETIRE_STATUS : Int32 = 0

///|
pub const NODE_RETIRE_START : Int32 = 1

///|
pub const NODE_RETIRE_CANCEL : Int32 = 2

///|
pub fn encode_node_retire_request(address : String, op : Int32) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  write_field(buf, address)
  buf.write_byte(op.to_byte())
  buf.to_bytes()
}

///|
pub fn decode_node_retire_request(
  payload : Bytes,
) -> Result[(String, Int32), String] {
  let reader = @codec.Reader::new(payload)
  let address = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if address.length() == 0 {
    return Err("retire node address must not be empty")
  }
  let op = match reader.read_byte() {
    Ok(b) => b.to_int()
    Err(_) => return Err("truncated retire operation")
  }
  if op < NODE_RETIRE_STATUS || op > NODE_RETIRE_CANCEL {
    return Err("retire operation must be 0 (status), 1 (start) or 2 (cancel)")
  }
  if !reader.is_empty() {
    return Err("trailing bytes after retire request")
  }
  Ok((address, op))
}

///|
/// A node's retirement state. `active` means evacuation is in progress;
/// `retired` means no partition references the node any more and it is
/// excluded from placement. `replicas` is how many replica slots it still
/// holds, `led` how many of those it leads, and `pending` how many
/// retirement-owned learner migrations are still running.
#derive(Debug, Eq, Show)
pub(all) struct NodeRetireStatus {
  active : Bool
  retired : Bool
  replicas : Int32
  led : Int32
  pending : Int32
}

///|
pub fn encode_node_retire_status(status : NodeRetireStatus) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  buf.write_byte(if status.active { b'\x01' } else { b'\x00' })
  buf.write_byte(if status.retired { b'\x01' } else { b'\x00' })
  buf.write_leb128(status.replicas)
  buf.write_leb128(status.led)
  buf.write_leb128(status.pending)
  buf.to_bytes()
}

///|
pub fn decode_node_retire_status(
  payload : Bytes,
) -> Result[NodeRetireStatus, String] {
  let reader = @codec.Reader::new(payload)
  let active_flag = match reader.read_byte() {
    Ok(b) => b
    Err(_) => return Err("truncated retire active flag")
  }
  let active = match active_flag {
    0 => false
    1 => true
    _ => return Err("retire active flag must be 0 or 1")
  }
  let retired_flag = match reader.read_byte() {
    Ok(b) => b
    Err(_) => return Err("truncated retire retired flag")
  }
  let retired = match retired_flag {
    0 => false
    1 => true
    _ => return Err("retire retired flag must be 0 or 1")
  }
  let replicas = match reader.read_uleb128_len() {
    Ok(n) => n
    Err(_) => return Err("truncated retire replica count")
  }
  let led = match reader.read_uleb128_len() {
    Ok(n) => n
    Err(_) => return Err("truncated retire led count")
  }
  let pending = match reader.read_uleb128_len() {
    Ok(n) => n
    Err(_) => return Err("truncated retire pending count")
  }
  if !reader.is_empty() {
    return Err("trailing bytes after retire status")
  }
  Ok(NodeRetireStatus::{ active, retired, replicas, led, pending, })
}

///|
/// Root-only controlled leader move: hand leadership of one partition from its
/// current leader to a named, caught-up replica. The old leader is first
/// withdrawn from the view (like a one-partition drain), then the target is
/// nominated once the old leader has acknowledged the step-down. Distinct from
/// node drain (all leaders of a node) and from follower migration.
pub const CMD_MOVE_LEADER = 51

///|
pub const LEADER_MOVE_START : Int32 = 0

///|
pub const LEADER_MOVE_STATUS : Int32 = 1

///|
pub const LEADER_MOVE_CANCEL : Int32 = 2

///|
/// One leader-move control request. Status/cancel carry an empty target.
#derive(Debug, Eq, Show)
pub(all) struct MoveLeaderRequest {
  op : Int32
  topic : String
  partition : Int32
  target : String
}

///|
pub fn encode_move_leader_request(request : MoveLeaderRequest) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  buf.write_byte(request.op.to_byte())
  write_field(buf, request.topic)
  buf.write_leb128(request.partition)
  write_field(buf, request.target)
  buf.to_bytes()
}

///|
pub fn decode_move_leader_request(
  payload : Bytes,
) -> Result[MoveLeaderRequest, String] {
  let reader = @codec.Reader::new(payload)
  let op = match reader.read_byte() {
    Ok(b) => b.to_int()
    Err(_) => return Err("truncated leader move operation")
  }
  if op < LEADER_MOVE_START || op > LEADER_MOVE_CANCEL {
    return Err(
      "leader move operation must be 0 (start), 1 (status) or 2 (cancel)",
    )
  }
  let topic = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if !@spec.valid_topic_name(topic) {
    return Err("invalid topic name '\{topic}'")
  }
  let partition = match reader.read_uleb128_len() {
    Ok(v) => v
    Err(_) => return Err("truncated leader move partition")
  }
  if partition < 0 {
    return Err("leader move partition must not be negative")
  }
  let target = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if op == LEADER_MOVE_START && target.length() == 0 {
    return Err("a leader move needs a target node address")
  }
  if !reader.is_empty() {
    return Err("trailing bytes after leader move request")
  }
  Ok(MoveLeaderRequest::{ op, topic, partition, target, })
}

///|
/// A partition's leader-move state: whether a move is active, who leads it
/// now, and the target of the active move (empty when none).
#derive(Debug, Eq, Show)
pub(all) struct LeaderMoveStatus {
  active : Bool
  leader : String
  target : String
}

///|
pub fn encode_leader_move_status(status : LeaderMoveStatus) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  buf.write_byte(if status.active { b'\x01' } else { b'\x00' })
  write_field(buf, status.leader)
  write_field(buf, status.target)
  buf.to_bytes()
}

///|
pub fn decode_leader_move_status(
  payload : Bytes,
) -> Result[LeaderMoveStatus, String] {
  let reader = @codec.Reader::new(payload)
  let flag = match reader.read_byte() {
    Ok(b) => b
    Err(_) => return Err("truncated leader move active flag")
  }
  let active = match flag {
    0 => false
    1 => true
    _ => return Err("leader move active flag must be 0 or 1")
  }
  let leader = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let target = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if !reader.is_empty() {
    return Err("trailing bytes after leader move status")
  }
  Ok(LeaderMoveStatus::{ active, leader, target, })
}

///|
/// One replica-migration control request. `from` is a current follower of the
/// partition (never its leader) and `to` is the learner that will replace it
/// after catching up. Status/cancel only need the topic and partition.
#derive(Debug, Eq, Show)
pub(all) struct ReplicaMigrateRequest {
  op : Int32
  topic : String
  partition : Int32
  from : String
  to : String
}

///|
pub fn encode_replica_migrate_request(request : ReplicaMigrateRequest) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  buf.write_byte(request.op.to_byte())
  write_field(buf, request.topic)
  buf.write_leb128(request.partition)
  write_field(buf, request.from)
  write_field(buf, request.to)
  buf.to_bytes()
}

///|
pub fn decode_replica_migrate_request(
  payload : Bytes,
) -> Result[ReplicaMigrateRequest, String] {
  let reader = @codec.Reader::new(payload)
  let op = match reader.read_byte() {
    Ok(b) => b.to_int()
    Err(_) => return Err("truncated replica migration operation")
  }
  if op < REPLICA_MIGRATE_START || op > REPLICA_MIGRATE_CANCEL {
    return Err(
      "replica migration operation must be 0 (start), 1 (status) or 2 (cancel)",
    )
  }
  let topic = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if !@spec.valid_topic_name(topic) {
    return Err("invalid topic name '\{topic}'")
  }
  let partition = match reader.read_uleb128_len() {
    Ok(v) => v
    Err(_) => return Err("truncated replica migration partition")
  }
  let from = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let to = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if op == REPLICA_MIGRATE_START {
    if from.length() == 0 || to.length() == 0 {
      return Err("a replica migration needs both --from and --to addresses")
    }
    if from == to {
      return Err("replica migration --from and --to must differ")
    }
  }
  if !reader.is_empty() {
    return Err("trailing bytes after replica migration request")
  }
  Ok(ReplicaMigrateRequest::{ op, topic, partition, from, to, })
}

///|
/// The current view of one partition around a migration: whether a migration
/// is still catching up, who leads it and which nodes currently form the
/// voting replica set. A migrating learner is not in `replicas` until the
/// switch completes.
#derive(Debug, Eq, Show)
pub(all) struct ReplicaMigrateStatus {
  pending : Bool
  leader : String
  replicas : Array[String]
}

///|
pub fn encode_replica_migrate_status(status : ReplicaMigrateStatus) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  buf.write_byte(if status.pending { b'\x01' } else { b'\x00' })
  write_field(buf, status.leader)
  buf.write_leb128(status.replicas.length())
  for replica in status.replicas {
    write_field(buf, replica)
  }
  buf.to_bytes()
}

///|
pub fn decode_replica_migrate_status(
  payload : Bytes,
) -> Result[ReplicaMigrateStatus, String] {
  let reader = @codec.Reader::new(payload)
  let flag = match reader.read_byte() {
    Ok(b) => b
    Err(_) => return Err("truncated replica migration pending flag")
  }
  let pending = match flag {
    0 => false
    1 => true
    _ => return Err("replica migration pending flag must be 0 or 1")
  }
  let leader = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let count = match reader.read_uleb128_len() {
    Ok(v) => v
    Err(_) => return Err("truncated replica count")
  }
  let replicas : Array[String] = []
  for _ in 0..<count {
    match read_field(reader) {
      Ok(v) => replicas.push(v)
      Err(e) => return Err(e)
    }
  }
  if !reader.is_empty() {
    return Err("trailing bytes after replica migration status")
  }
  Ok(ReplicaMigrateStatus::{ pending, leader, replicas, })
}

///|
/// One rebalance control request: start learner migrations towards `target`
/// for every eligible partition (optionally only for one topic), or report /
/// cancel the target's pending migrations.
#derive(Debug, Eq, Show)
pub(all) struct RebalanceRequest {
  op : Int32
  target : String
  topic : String
}

///|
pub fn encode_rebalance_request(request : RebalanceRequest) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  buf.write_byte(request.op.to_byte())
  write_field(buf, request.target)
  write_field(buf, request.topic)
  buf.to_bytes()
}

///|
pub fn decode_rebalance_request(
  payload : Bytes,
) -> Result[RebalanceRequest, String] {
  let reader = @codec.Reader::new(payload)
  let op = match reader.read_byte() {
    Ok(b) => b.to_int()
    Err(_) => return Err("truncated rebalance operation")
  }
  if op < REBALANCE_START || op > REBALANCE_CANCEL {
    return Err(
      "rebalance operation must be 0 (start), 1 (status) or 2 (cancel)",
    )
  }
  let target = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if target.length() == 0 {
    return Err("a rebalance needs a target node address")
  }
  let topic = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if topic.length() > 0 && !@spec.valid_topic_name(topic) {
    return Err("invalid topic name '\{topic}'")
  }
  if !reader.is_empty() {
    return Err("trailing bytes after rebalance request")
  }
  Ok(RebalanceRequest::{ op, target, topic, })
}

///|
/// Root-only automatic balance: choose follower migrations by replica load
/// across all online spus. Distinct from CMD_CLUSTER_REBALANCE, which moves
/// eligible slots onto one explicitly named target; this command plans and
/// starts at most `max_moves` moves across nodes and marks the migrations it
/// owns so status/cancel only see those.
pub const CMD_CLUSTER_BALANCE = 49

///|
pub const BALANCE_PLAN : Int32 = 0

///|
pub const BALANCE_START : Int32 = 1

///|
pub const BALANCE_STATUS : Int32 = 2

///|
pub const BALANCE_CANCEL : Int32 = 3

///|
/// Automatic leader balance uses the same CMD_CLUSTER_BALANCE and request
/// shape, with separate operations so follower migrations and leader moves
/// keep separate pending sets/cancel semantics.
pub const BALANCE_LEADER_PLAN : Int32 = 4

///|
pub const BALANCE_LEADER_START : Int32 = 5

///|
pub const BALANCE_LEADER_STATUS : Int32 = 6

///|
pub const BALANCE_LEADER_CANCEL : Int32 = 7

///|
/// Offline-replica repair uses the same balance request with ops 8..11: plan
/// and start replace an offline replica with a learner on a healthy node; the
/// repair-owned migrations are separate from automatic follower balance.
pub const BALANCE_REPAIR_PLAN : Int32 = 8

///|
pub const BALANCE_REPAIR_START : Int32 = 9

///|
pub const BALANCE_REPAIR_STATUS : Int32 = 10

///|
pub const BALANCE_REPAIR_CANCEL : Int32 = 11

///|
/// One automatic-balance control request. `topic` optionally narrows which
/// partitions may move (load is still counted across the whole cluster).
/// `max_moves` bounds how many migrations this request may add; plan/start
/// require 1..1024, status/cancel carry 0.
#derive(Debug, Eq, Show)
pub(all) struct BalanceRequest {
  op : Int32
  topic : String
  max_moves : Int32
}

///|
pub fn encode_balance_request(request : BalanceRequest) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  buf.write_byte(request.op.to_byte())
  write_field(buf, request.topic)
  buf.write_leb128(request.max_moves)
  buf.to_bytes()
}

///|
pub fn decode_balance_request(
  payload : Bytes,
) -> Result[BalanceRequest, String] {
  let reader = @codec.Reader::new(payload)
  let op = match reader.read_byte() {
    Ok(b) => b.to_int()
    Err(_) => return Err("truncated balance operation")
  }
  if op < BALANCE_PLAN || op > BALANCE_REPAIR_CANCEL {
    return Err(
      "balance operation must be 0..3 (follower balance), 4..7 (leader balance) or 8..11 (offline-replica repair), each plan/start/status/cancel",
    )
  }
  let topic = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if topic.length() > 0 && !@spec.valid_topic_name(topic) {
    return Err("invalid topic name '\{topic}'")
  }
  let max_moves = match reader.read_uleb128_len() {
    Ok(v) => v
    Err(_) => return Err("truncated balance max_moves")
  }
  if max_moves < 0 || max_moves > 1024 {
    return Err("balance max_moves must be 0..1024")
  }
  if (
      op == BALANCE_PLAN ||
      op == BALANCE_START ||
      op == BALANCE_LEADER_PLAN ||
      op == BALANCE_LEADER_START ||
      op == BALANCE_REPAIR_PLAN ||
      op == BALANCE_REPAIR_START
    ) &&
    max_moves == 0 {
    return Err("a balance plan or start needs max_moves in 1..1024")
  }
  if !reader.is_empty() {
    return Err("trailing bytes after balance request")
  }
  Ok(BalanceRequest::{ op, topic, max_moves, })
}

///|
/// Result of a balance call. `started` is the number of planned/started/
/// withdrawn moves for plan/start/cancel (0 for status); `pending` counts
/// pending migrations owned by automatic balance; `plan` is the move list
/// ("topic[partition] from -> to", one per line) for plan and start.
#derive(Debug, Eq, Show)
pub(all) struct BalanceReply {
  started : Int32
  pending : Int32
  plan : String
}

///|
pub fn encode_balance_reply(reply : BalanceReply) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  buf.write_leb128(reply.started)
  buf.write_leb128(reply.pending)
  write_field(buf, reply.plan)
  buf.to_bytes()
}

///|
pub fn decode_balance_reply(payload : Bytes) -> Result[BalanceReply, String] {
  let reader = @codec.Reader::new(payload)
  let started = match reader.read_uleb128_len() {
    Ok(v) => v
    Err(_) => return Err("truncated balance started count")
  }
  let pending = match reader.read_uleb128_len() {
    Ok(v) => v
    Err(_) => return Err("truncated balance pending count")
  }
  let plan = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if !reader.is_empty() {
    return Err("trailing bytes after balance reply")
  }
  Ok(BalanceReply::{ started, pending, plan, })
}

///|
/// A rebalance target's current state: how many learner migrations towards it
/// are still pending (the CLI --wait poll and --status read this).
#derive(Debug, Eq, Show)
pub(all) struct RebalanceStatus {
  pending : Int32
  target : String
}

///|
pub fn encode_rebalance_status(status : RebalanceStatus) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  buf.write_leb128(status.pending)
  write_field(buf, status.target)
  buf.to_bytes()
}

///|
pub fn decode_rebalance_status(
  payload : Bytes,
) -> Result[RebalanceStatus, String] {
  let reader = @codec.Reader::new(payload)
  let pending = match reader.read_uleb128_len() {
    Ok(v) => v
    Err(_) => return Err("truncated rebalance pending count")
  }
  let target = match read_field(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if !reader.is_empty() {
    return Err("trailing bytes after rebalance status")
  }
  Ok(RebalanceStatus::{ pending, target, })
}
