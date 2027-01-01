// Compiled transform chain: mbel expression rules (per record) and
// wasm operator modules (per batch), hot-reloaded when topology.json
// changes. "Rules take effect in seconds": apply rewrites the file,
// the next request picks up the new chain — no server restart. A
// reload that fails validation keeps the previous rules and warns
// (never silent, never empty).

///|
/// One compiled transform node.
priv enum CompiledNode {
  Mbel(@transform.Transform)
  Wasm(@operator.OperatorInstance)
  /// A v2 scalar binding (P26): the resolved function name, the live
  /// module instance, and the per-batch call ceiling from the registry.
  Scalar(String, @operator.OperatorInstance, Int32)
  /// A compiled pattern from the kernel's own engine (P30/T111) and
  /// whether the filter keeps the records that do *not* match. The
  /// program is compiled at apply time, so an unsupported construct
  /// never reaches a stream.
  Regex(@regex.Regex, Bool)
  /// A wasm operator that keeps keyed state (ABI v3, P30/T114). It is a
  /// distinct node because it needs something the others do not: a state
  /// view, and therefore a pipeline that declared where state lives.
  Stateful(@operator.OperatorInstance)
  /// A host-side HTTP callout (P30/T115): the one transform that leaves the
  /// process on purpose. Its determinism is a spec-level choice (live,
  /// record or replay), never an accident.
  Callout(Callout)
  /// A record-level mbel node (mbel-record): filter/project/unnest/key.
  Record(@transform.RecordTransform)
  /// A windowed two-input join (M2): right source name, transform, state.
  Join(String, @transform.JoinTransform, @transform.JoinState)
  /// A two-input as-of stream-table lookup: table source + transform + state.
  AsOf(@transform.AsofTransform, @transform.AsofState)
  /// A Result Event v1 envelope builder (Result Bus): wraps each business
  /// result record into the canonical event before it reaches the result
  /// log. Pure apart from the host emission timestamp (which is excluded
  /// from the deterministic event_id); see docs/result-bus.md.
  ResultEvent(@result.ResultEventConfig)
  /// A trusted operator compiled into this binary (the native runtime).
  /// Unlike Wasm/Stateful there is no guest instance, no artifact path and
  /// no fuel meter; `has_state` decides whether it takes the stateful path.
  Builtin(@native_op.NativeOperator)
}

///|
struct RuleState {
  /// The transform chain of each applied task, keyed by the task's DATA TOPIC.
  /// A topic belongs to exactly one task (enforced at apply time, see
  /// `validate_tasks`), which is what makes this lookup unambiguous: the read
  /// path knows the topic it is reading and nothing else.
  mut chains : Map[String, Array[CompiledNode]]
  /// The applied tasks' names, for the "rules active" line (name order).
  mut pipelines : Array[String]
  mut stamp : Int64
}

///|
fn RuleState::new() -> RuleState {
  RuleState::{ chains: {}, pipelines: [], stamp: -1L, }
}

///|
/// The chain to apply to records read from `topic`: empty when no task claims
/// that topic (the read path then passes records through untouched, which is
/// what it did before any pipeline was applied).
fn RuleState::chain_for_topic(
  self : RuleState,
  topic : String,
) -> Array[CompiledNode] {
  match self.chains.get(topic) {
    Some(chain) => chain
    None => []
  }
}

///|
/// Resolves the function sets a spec's expression transforms
/// reference, in name order: `(name, revision)` pairs, which is what
/// the applied topology records so an operator can see which revision
/// a running pipeline was compiled against.
/// A reference that does not resolve fails the apply — publish time,
/// never mid-stream.
fn resolved_function_sets(
  spec : @spec.PipelineSpec,
  store : MetadataStore,
) -> Result[Array[(String, Int64)], String] {
  let names : Array[String] = []
  for t in spec.transforms {
    let name = match t {
      @spec.ExprTransform(_expr, functions) => functions
      @spec.WasmTransform(_module_id, _config) => ""
      // a builtin operator is compiled in and reads no function set
      @spec.BuiltinTransform(_operator, _config) => ""
      // a scalar transform references a name in the node's scalar
      // registry, not a function set (P26): nothing to collect here
      @spec.ScalarTransform(_function) => ""
      // a regex transform carries its pattern, not a function set
      @spec.RegexTransform(_pattern, _invert) => ""
      // a callout is host-side IO: it references no function set
      @spec.CalloutTransform(_callout) => ""
      @spec.RecordTransform(spec) => spec.functions
      @spec.JoinTransform(spec) => spec.functions
      @spec.AsOfTransform(spec) => spec.functions
      @spec.ResultEventTransform(_cfg) => ""
    }
    if name != "" {
      let mut seen = false
      for other in names {
        if other == name {
          seen = true
        }
      }
      if !seen {
        names.push(name)
      }
    }
  }
  names.sort_by(fn(a, b) { a.compare(b) })
  let out : Array[(String, Int64)] = []
  for name in names {
    match get_function_set(store, name) {
      Ok(set) => out.push((name, set.revision))
      Err(e) => return Err("function set \{name}: \{e}")
    }
  }
  Ok(out)
}

///|
/// Compiles one spec transform node into a runnable node. An
/// expression node that references a function set resolves it from the
/// local metadata store first: the set's functions are registered
/// before the publish-time static check, so a reference to a name the
/// set does not define is rejected at apply (README 决策 30).
fn resolve_rule_functions(
  store : MetadataStore,
  set_name : String,
) -> Result[Array[@transform.RuleFunction], String] {
  let functions : Array[@transform.RuleFunction] = []
  if set_name != "" {
    let set = match get_function_set(store, set_name) {
      Ok(set) => set
      Err(e) => return Err("function set \{set_name}: \{e}")
    }
    for f in set.functions {
      functions.push(@transform.RuleFunction::{
        name: f.name,
        params: f.params,
        body: f.body,
      })
    }
  }
  Ok(functions)
}

///|
/// The function-set binding recorded in an as-of state signature. Applying a
/// changed function set re-binds the expression at publish time; including
/// the revision here makes old state refuse rather than reinterpret.
fn resolve_rule_binding(
  store : MetadataStore,
  set_name : String,
) -> Result[String, String] {
  if set_name == "" {
    return Ok("")
  }
  match get_function_set(store, set_name) {
    Ok(set) => Ok("\{set_name}@\{set.revision}")
    Err(e) => Err("function set \{set_name}: \{e}")
  }
}

///|
fn compile_node(
  store : MetadataStore,
  data_dir : String,
  t : @spec.TransformSpec,
) -> Result[CompiledNode, String] {
  match t {
    ExprTransform(expr, set_name) => {
      let functions = match resolve_rule_functions(store, set_name) {
        Ok(functions) => functions
        Err(e) => return Err(e)
      }
      match @transform.compile_with(expr, functions) {
        Ok(compiled) => Ok(Mbel(compiled))
        Err(e) => Err("transform \"\{expr}': \{e}")
      }
    }
    RecordTransform(spec) => {
      let functions = match resolve_rule_functions(store, spec.functions) {
        Ok(functions) => functions
        Err(e) => return Err(e)
      }
      match
        @transform.compile_record_with_error(
          spec.filter,
          spec.project,
          spec.unnest,
          spec.key,
          functions,
          spec.on_error,
        ) {
        Ok(compiled) => Ok(Record(compiled))
        Err(e) => Err("mbel-record: \{e}")
      }
    }
    JoinTransform(spec) => {
      let functions = match resolve_rule_functions(store, spec.functions) {
        Ok(functions) => functions
        Err(e) => return Err(e)
      }
      match
        @transform.compile_join(
          spec.right,
          spec.how,
          spec.on,
          spec.window_ms,
          spec.left_key,
          spec.right_key,
          spec.left_time_field,
          spec.right_time_field,
          spec.time_format,
          functions,
        ) {
        Ok(joined) => Ok(Join(spec.right, joined, @transform.new_join_state()))
        Err(e) => Err("join: \{e}")
      }
    }
    AsOfTransform(spec) => {
      let functions = match resolve_rule_functions(store, spec.functions) {
        Ok(functions) => functions
        Err(e) => return Err(e)
      }
      let binding = match resolve_rule_binding(store, spec.functions) {
        Ok(binding) => binding
        Err(e) => return Err(e)
      }
      match
        @transform.compile_asof(
          spec.id,
          spec.table,
          spec.probe_key,
          spec.table_key,
          spec.probe_time_field,
          spec.table_time_field,
          spec.time_format,
          spec.max_versions,
          functions,
          binding,
        ) {
        Ok(compiled) => Ok(AsOf(compiled, @transform.new_asof_state()))
        Err(e) => Err("as-of: \{e}")
      }
    }
    ResultEventTransform(cfg) => Ok(ResultEvent(cfg))
    CalloutTransform(c) =>
      // the callout is compiled here (validation happened in the spec
      // parser; the environment expansion happens now, because a spec that
      // names ${VAR} is asking this node for a value only the node has)
      match compile_callout(c) {
        Ok(callout) => Ok(Callout(callout))
        Err(e) => Err(e)
      }
    WasmTransform(module_id, config) => {
      let engine = @wasmtime.operator_engine(fn(path) {
        match @fs.read_file(path) {
          Ok(bytes) => Ok(bytes)
          Err(e) => Err("\{e}")
        }
      })
      match
        (engine.instantiate)(@operator.OperatorSpec::{
          name: module_id,
          module_path: module_id,
          budget: Internal,
          config,
        }) {
        Ok(instance) =>
          // a module that exports the v3 pair is stateful, and the fact
          // comes from the module rather than from the spec: the spec
          // says *where* state lives, the guest says whether it has any
          if instance.has_state {
            Ok(Stateful(instance))
          } else {
            Ok(Wasm(instance))
          }
        Err(e) => Err("wasm operator \"\{module_id}\": \{e}")
      }
    }
    BuiltinTransform(operator, config) => {
      // Two gates, both at apply time: the id must be in the embedded
      // catalog, and it must be compiled into this binary as a native
      // operator. The catalog's runtime field may say `native`/`both`;
      // a stale catalog without the field falls back to the compiled-in
      // registry, which is the authoritative fact.
      let entry = match operator_catalog_find(operator) {
        Ok(entry) => entry
        Err(e) => return Err(e)
      }
      if !operator_native_available(entry) {
        return Err(
          "operator '\{operator}' is not available as a builtin in this binary (it is a wasm-catalog operator); use a wasm transform or FlowSpec",
        )
      }
      match
        @native_op.native_operator_create(
          operator_catalog_string(entry, "id"),
          operator_catalog_string(entry, "version"),
          config,
        ) {
        Ok(op) => Ok(Builtin(op))
        Err(e) => Err("builtin operator '\{operator}': \{e}")
      }
    }
    RegexTransform(pattern, invert) =>
      match @regex.compile(pattern) {
        Ok(compiled) => Ok(Regex(compiled, invert))
        Err(e) => Err("regex pattern \"\{pattern}\": \{e}")
      }
    ScalarTransform(function_name) => {
      // the binding happens HERE, at compile/apply time: the name must
      // resolve in the node's scalar registry, and the module must
      // actually offer the v2 scalar exports — a v1-only module is a
      // refusal with a reason, not a runtime surprise (P26)
      let registry = match load_scalar_registry(data_dir) {
        Ok(registry) => registry
        Err(e) => return Err(e)
      }
      let binding = match registry.lookup(function_name) {
        Some(binding) => binding
        None =>
          return Err(
            "scalar function \"\{function_name}\" is not registered in \{scalar_registry_path(data_dir)}",
          )
      }
      let engine = @wasmtime.operator_engine(fn(path) {
        match @fs.read_file(path) {
          Ok(bytes) => Ok(bytes)
          Err(e) => Err("\{e}")
        }
      })
      match
        (engine.instantiate)(@operator.OperatorSpec::{
          name: function_name,
          module_path: binding.module_path,
          budget: binding.tier,
          config: "{}",
        }) {
        Ok(instance) =>
          match instance.scalar_eval {
            Some(_) =>
              Ok(Scalar(function_name, instance, binding.max_calls_per_batch))
            None => {
              (instance.close)()
              Err(
                "scalar function \"\{function_name}\": module \{binding.module_path} is ABI v1-only (no mf_op_eval export)",
              )
            }
          }
        Err(e) => Err("scalar function \"\{function_name}\": \{e}")
      }
    }
  }
}

///|
/// Applies a compiled chain over a batch. mbel nodes run per record,
/// wasm nodes run per batch (their ABI v1 envelope IS a batch).

///|
/// How many records one operator call may carry. Fuel is a PER-CALL budget
/// (decision 33: it is the enforced meter, and a clock is not), so the host
/// must not hand a guest an unbounded batch. Measured while porting the
/// Unreal Engine counter: a JSON-reading operator cost ~312k instructions
/// per record at the time, i.e. ~160 records reached the internal tier's
/// 50M. The 128-record cap made that case pass, but the same example's
/// tumble operator (it reads a JSON `time_field` per record) still hit the
/// 50M budget at 128 records on 2026-12-29; 96 and 64 both complete. The
/// default is therefore 64, leaving headroom for the heavier field scan.
///
/// This is a policy knob, not a semantic claim. Operators must never assume
/// a whole pull arrives in one call: a file read already arrives as one
/// batch and an HTTP poll as smaller ones, so a batch boundary inside a pull
/// is the same kind of boundary the platform has everywhere else.
fn op_batch_records() -> Int32 {
  match @env.get_env_var("MOONFLUX_OP_BATCH_RECORDS") {
    Some(text) =>
      match
        (Ok(@string.parse_int(text[0:text.length()])) catch { e => Err(e) }) {
        Ok(n) => if n > 0 { n } else { DEFAULT_OP_BATCH_RECORDS }
        Err(_) => DEFAULT_OP_BATCH_RECORDS
      }
    None => DEFAULT_OP_BATCH_RECORDS
  }
}

///|
/// Splits a batch into call-sized pieces (at least one, so an empty batch
/// still makes exactly one call — "no records" is a valid batch).
fn op_batches(
  records : Array[@protocol.Record],
) -> Array[Array[@protocol.Record]] {
  let cap = op_batch_records()
  let out : Array[Array[@protocol.Record]] = []
  if records.length() == 0 {
    out.push([])
    return out
  }
  let mut i = 0
  while i < records.length() {
    let end = if i + cap > records.length() {
      records.length()
    } else {
      i + cap
    }
    let piece : Array[@protocol.Record] = []
    for k in i..<end {
      piece.push(records[k])
    }
    out.push(piece)
    i = end
  }
  out
}

///|
const DEFAULT_OP_BATCH_RECORDS : Int32 = 64

///|
/// The result of applying a chain to one batch before the sink flush: the
/// records to emit and the state updates to commit only after that flush
/// succeeds (sink-first, at-least-once).
priv struct AppliedBatch {
  records : Array[@protocol.Record]
  staged : Array[@operator.StateEntry]
  dead_letters : Array[@protocol.Record]
  /// Per-node apply time in milliseconds, in chain order (report-only; empty
  /// unless the caller asked for timing). One entry per node that completed;
  /// a node that failed the batch returns before pushing.
  node_ms : Array[Int64]
}

///|
fn apply_nodes(
  nodes : Array[CompiledNode],
  records : Array[@protocol.Record],
  state : StateContext?,
  join_rights : Map[String, Array[@protocol.Record]]?,
  finish_joins : Bool,
  pipeline_name : String,
  state_scope : String,
) -> Result[AppliedBatch, String] {
  apply_nodes_watermark(
    nodes,
    records,
    state,
    join_rights,
    finish_joins,
    pipeline_name,
    state_scope,
    None,
    false,
    false,
  )
}

///|
/// Same as apply_nodes, plus the explicit watermark / end-of-input channel.
/// `watermark` is an epoch-ms watermark injected after each stateful node's
/// normal records; `finish_windows` asks watermark-capable stateful nodes to
/// close every open time window. Guests without the capability never see the
/// control record.
fn apply_nodes_watermark(
  nodes : Array[CompiledNode],
  records : Array[@protocol.Record],
  state : StateContext?,
  join_rights : Map[String, Array[@protocol.Record]]?,
  finish_joins : Bool,
  pipeline_name : String,
  state_scope : String,
  watermark : Int64?,
  finish_windows : Bool,
  timed : Bool,
) -> Result[AppliedBatch, String] {
  // The watermark control record is host-injected only. A pipeline record with
  // its reserved key must not be able to spoof a watermark.
  for r in records {
    if @utf8.decode_lossy(r.key[0:r.key.length()]) == @operator.WATERMARK_KEY {
      return Err(
        "record key '\{@operator.WATERMARK_KEY}' is reserved for the watermark channel",
      )
    }
  }
  // every stateful node's writes for this batch, committed in ONE append at
  // the end (P36): two appends would mean a crash could leave half a batch's
  // state written, and "one batch is one transaction" (decision 60) would be
  // a claim the code does not keep
  let staged : Array[@operator.StateEntry] = []
  let dead_letters : Array[@protocol.Record] = []
  let node_ms : Array[Int64] = []
  let mut current = records
  for idx, node in nodes {
    let started = if timed { @env.now().reinterpret_as_int64() } else { 0L }
    match node {
      Mbel(t) => {
        let out : Array[@protocol.Record] = []
        for r in current {
          match @transform.apply(t, r) {
            Ok(next) => out.push(next)
            Err(e) => return Err("mbel: \{e}")
          }
        }
        current = out
      }
      Record(rt) => {
        let out : Array[@protocol.Record] = []
        for r in current {
          match @transform.apply_record(rt, r) {
            Ok(rows) =>
              for row in rows {
                out.push(row)
              }
            Err(e) =>
              if @transform.record_on_error(rt) == "dead_letter" {
                dead_letters.push(
                  @transform.dead_letter_record(pipeline_name, idx, e, r),
                )
              } else {
                return Err("mbel-record: \{e}")
              }
          }
        }
        current = out
      }
      ResultEvent(cfg) => {
        let out : Array[@protocol.Record] = []
        // One host emission time per batch; emitted_at is excluded from
        // event_id, so retries/replays keep the same identity.
        let emitted_at = @env.now().reinterpret_as_int64()
        for r in current {
          match apply_result_event_transform(cfg, r, emitted_at) {
            Ok(next) => out.push(next)
            Err(e) => return Err("result-event: \{e}")
          }
        }
        current = out
      }
      Join(right, jt, js) => {
        match join_rights {
          None =>
            return Err(
              "a join node needs pipeline run with its right source: the fetch path has no second input",
            )
          Some(rights) =>
            if finish_joins {
              // Flush outer-unmatched buffers; any records produced by an
              // earlier join's finish still pass through this join as left.
              let left_out = match
                @transform.join_ingest_left(jt, js, current) {
                Ok(out) => out
                Err(e) => return Err("join: \{e}")
              }
              let tail = match @transform.join_finish(jt, js) {
                Ok(out) => out
                Err(e) => return Err("join: \{e}")
              }
              current = left_out + tail
            } else {
              let input = match rights.get(right) {
                Some(input) => input
                None => []
              }
              // Both sides of the round are merged by event time, so a
              // right batch with later timestamps does not make the round's
              // left rows look late (deterministic left-before-right ties).
              let out = match
                @transform.join_ingest_both(jt, js, current, input) {
                Ok(out) => out
                Err(e) => return Err("join: \{e}")
              }
              current = out
            }
        }
        // Durable join state: serialize this node's dirty host-reserved keys;
        // they join the batch's staged entries and are committed only after
        // the sink flush succeeds (sink-first, at-least-once).
        match @transform.join_collect_updates(jt, js, pipeline_name, idx) {
          Ok(updates) =>
            for pair in updates {
              let (key, value) = pair
              staged.push(@operator.StateEntry::{
                key: @utf8.encode(key),
                value,
              })
            }
          Err(e) => return Err("join state: \{e}")
        }
      }
      AsOf(at, ast) => {
        let rights = match join_rights {
          Some(rights) => rights
          None =>
            return Err(
              "an as-of node needs pipeline run with its table source: the fetch path has no second input",
            )
        }
        let ctx = match state {
          Some(ctx) => ctx
          None =>
            return Err(
              "an as-of node needs a state topic: add \"state\": {\"topic\": \"...\"} to the spec (a fetch path has nowhere to keep state)",
            )
        }
        let table_records = match rights.get(at.table) {
          Some(records) => records
          None => []
        }
        // Table updates first, probes second: a row in this round is visible
        // to this round's probes regardless of which feed was pulled first.
        match @transform.asof_ingest_table(at, ast, table_records) {
          Ok(_) => ()
          Err(e) => return Err("as-of: \{e}")
        }
        let out = match @transform.asof_lookup_probes(at, ast, current) {
          Ok(out) => out
          Err(e) => return Err("as-of: \{e}")
        }
        current = out
        let updates = match
          @transform.asof_collect_updates(at, ast, pipeline_name) {
          Ok(updates) => updates
          Err(e) => return Err("as-of state: \{e}")
        }
        let mut new_rows = 0
        for pair in updates {
          let (key, _) = pair
          if !ctx.view.contains(key) {
            new_rows = new_rows + 1
          }
        }
        if ctx.view.length() + new_rows > state_view_cap() {
          return Err(
            "state view is full (\{ctx.view.length() + new_rows} keys would exceed \{state_view_cap()}; raise MOONFLUX_STATE_KEYS or rethink the key space) — no state was written",
          )
        }
        for pair in updates {
          let (key, value) = pair
          // Mirror the guest-state staging contract: a later node in this
          // batch (and the next batch) sees the rows, and the cap counts them.
          ctx.view[key] = value
          staged.push(@operator.StateEntry::{ key: @utf8.encode(key), value, })
        }
      }
      Stateful(instance) => {
        let ctx = match state {
          Some(ctx) => ctx
          None =>
            return Err(
              "a stateful operator needs a state topic: add \"state\": {\"topic\": \"...\"} to the spec (a fetch path has nowhere to keep state)",
            )
        }
        let mut collected : Array[@protocol.Record] = []
        // per-node state namespace: pipeline name by default; an explicit
        // spec.state.scope opts two pipelines into the same key space
        let ns = op_state_prefix(state_scope, idx)
        for piece in op_batches(current) {
          let keys = match state_batch_keys(piece) {
            Ok(keys) => keys
            Err(e) => return Err(e)
          }
          // one piece is one transaction: state in, records and state out
          let payload = @operator.encode_state_payload(
            ctx.entries_for_scoped(keys, ns),
            piece,
          )
          match (instance.process_state)(payload) {
            Ok((updates, out)) => {
              let entries = match ctx.stage_scoped(updates, ns) {
                Ok(entries) => entries
                Err(e) => return Err(e)
              }
              for e in entries {
                staged.push(e)
              }
              collected = collected + out
            }
            Err(e) => return Err("wasm: \{e}")
          }
        }
        if instance.has_watermark && (watermark is Some(_) || finish_windows) {
          let wm_text = if finish_windows {
            "{\"finish\":true}"
          } else {
            match watermark {
              Some(ts) => "{\"watermark\":" + ts.to_string() + "}"
              None => ""
            }
          }
          if wm_text.length() > 0 {
            let wm_rec = @protocol.Record::{
              timestamp: 0L,
              key: @utf8.encode(@operator.WATERMARK_KEY),
              value: @utf8.encode(wm_text),
              headers: [],
            }
            let payload = @operator.encode_state_payload(
              ctx.watermark_entries_scoped(ns),
              [wm_rec],
            )
            match (instance.process_state)(payload) {
              Ok((updates, out)) => {
                let entries = match ctx.stage_scoped(updates, ns) {
                  Ok(entries) => entries
                  Err(e) => return Err(e)
                }
                for e in entries {
                  staged.push(e)
                }
                collected = collected + out
              }
              Err(e) => return Err("wasm: \{e}")
            }
          }
        }
        current = collected
      }
      Builtin(op) =>
        if op.has_state {
          // Same shape as the wasm stateful arm: per node namespace, one
          // transaction per call-sized piece, updates staged and committed
          // only after the sink flush succeeds.
          let ctx = match state {
            Some(ctx) => ctx
            None =>
              return Err(
                "a stateful builtin operator needs a state topic: add \"state\": {\"topic\": \"...\"} to the spec (a fetch path has nowhere to keep state)",
              )
          }
          let mut collected : Array[@protocol.Record] = []
          let ns = op_state_prefix(state_scope, idx)
          for piece in op_batches(current) {
            let keys = match state_batch_keys(piece) {
              Ok(keys) => keys
              Err(e) => return Err(e)
            }
            match (op.process)(ctx.entries_for_scoped(keys, ns), piece) {
              Ok((updates, out)) => {
                let entries = match ctx.stage_scoped(updates, ns) {
                  Ok(entries) => entries
                  Err(e) => return Err(e)
                }
                for e in entries {
                  staged.push(e)
                }
                collected = collected + out
              }
              Err(e) => return Err("builtin \{op.id}: \{e}")
            }
          }
          // Watermark-capable native operators receive the same reserved
          // control record the wasm host injects (aggregate closes windows
          // on it). The record is host-created; the process handles it
          // inside the operator's own state transaction.
          if op.has_watermark && (watermark is Some(_) || finish_windows) {
            let wm_text = if finish_windows {
              "{\"finish\":true}"
            } else {
              match watermark {
                Some(ts) => "{\"watermark\":" + ts.to_string() + "}"
                None => ""
              }
            }
            if wm_text.length() > 0 {
              let wm_rec = @protocol.Record::{
                timestamp: 0L,
                key: @utf8.encode(@operator.WATERMARK_KEY),
                value: @utf8.encode(wm_text),
                headers: [],
              }
              match (op.process)(ctx.watermark_entries_scoped(ns), [wm_rec]) {
                Ok((updates, out)) => {
                  let entries = match ctx.stage_scoped(updates, ns) {
                    Ok(entries) => entries
                    Err(e) => return Err(e)
                  }
                  for e in entries {
                    staged.push(e)
                  }
                  collected = collected + out
                }
                Err(e) => return Err("builtin \{op.id}: \{e}")
              }
            }
          }
          current = collected
        } else {
          let mut collected : Array[@protocol.Record] = []
          for piece in op_batches(current) {
            match (op.process)([], piece) {
              Ok((_updates, out)) => collected = collected + out
              Err(e) => return Err("builtin \{op.id}: \{e}")
            }
          }
          current = collected
        }
      Callout(callout) =>
        // the one arm that leaves the process: its determinism is the
        // spec's explicit choice (live / record / replay), and a replay
        // miss is a named refusal rather than an empty answer
        match callout.apply(current) {
          Ok(out) => current = out
          Err(e) => return Err("callout: \{e}")
        }
      Regex(re, invert) => {
        // a filter is a shorter batch (the same shape the sandbox
        // operators use): the record passes when its value matches
        let out : Array[@protocol.Record] = []
        for r in current {
          let text = @utf8.decode_lossy(r.value[0:r.value.length()])
          if @regex.is_match(re, text) != invert {
            out.push(r)
          }
        }
        current = out
      }
      Wasm(instance) => {
        // fuel is a per-call budget, so the host bounds the call: one pull
        // may be several calls (README 决策 63)
        let mut collected : Array[@protocol.Record] = []
        for piece in op_batches(current) {
          match (instance.process)(piece) {
            Ok(out) => collected = collected + out
            Err(e) => return Err("wasm: \{e}")
          }
        }
        current = collected
        // the wall clock is reported, not enforced (README 决策 33): a
        // call over its tier's hint is worth saying out loud, and killing
        // it would make the same batch pass or fail by machine load
        match (instance.last_call_ms)() {
          Some(elapsed) =>
            if @operator.over_time_hint(Internal, elapsed) {
              note(
                "warning: operator call took \{elapsed}ms (internal hint \{@operator.call_timeout_hint_ms(Internal)}ms); fuel is the enforced budget",
              )
            }
          None => ()
        }
      }
      Scalar(name, instance, max_calls) => {
        // v2 (P26): one evaluation per record — the record's value
        // crosses as a string (the design's record-mapping boundary;
        // richer mappings await a use case), and the guest's declared
        // parameter kinds judge whether that is acceptable. Failure is
        // fail-closed: the record does not pass, and neither does the
        // batch behind it.
        if current.length() > max_calls {
          return Err(
            "scalar \{name}: batch of \{current.length()} records exceeds its registered ceiling of \{max_calls} calls per batch",
          )
        }
        let eval = match instance.scalar_eval {
          Some(eval) => eval
          None =>
            return Err("scalar \{name}: the instance lost its scalar binding")
        }
        let out : Array[@protocol.Record] = []
        for r in current {
          let value = @utf8.decode_lossy(r.value[0:r.value.length()])
          match eval(name, [@operator.SStr(value)]) {
            Ok(@operator.SStr(transformed)) =>
              out.push(@protocol.Record::{
                timestamp: r.timestamp,
                key: r.key,
                value: @utf8.encode(transformed[0:transformed.length()]),
                headers: r.headers,
              })
            Ok(_) =>
              return Err(
                "scalar \{name}: returned a non-string for a record value (a scalar transform maps values to values)",
              )
            Err(e) => return Err("scalar \{name}: \{e}")
          }
        }
        current = out
      }
    }
    if timed {
      node_ms.push(@env.now().reinterpret_as_int64() - started)
    }
  }
  if state is None && staged.length() > 0 {
    return Err(
      "state was staged without a state topic; this is a host bug, not a spec error",
    )
  }
  // The caller commits these entries only after the sink flush succeeded
  // (sink-first, at-least-once): a crash before the commit replays the batch
  // and may duplicate output, but does not lose an output whose state advanced.
  Ok(AppliedBatch::{ records: current, staged, dead_letters, node_ms, })
}

///|
/// Re-reads the applied topology when its mtime moved. Called before
/// request dispatch; a stat per request is the whole cost.
fn RuleState::sync(self : RuleState, data_dir : String) -> Unit {
  let path = topology_path(data_dir)
  let stamp = match @fs.mtime(path) {
    Ok(stamp) => stamp
    Err(_) => return // nothing applied; keep current (empty) chains
  }
  if stamp == self.stamp {
    return
  }
  match load_chains_from_topology(data_dir) {
    Ok((pipelines, chains)) => {
      self.chains = chains
      self.pipelines = pipelines
      self.stamp = stamp
      let mut transforms = 0
      for _topic, chain in chains {
        transforms = transforms + chain.length()
      }
      if pipelines.length() > 0 {
        // stderr, not stdout: this is a lifecycle diagnostic (P16's rule), and
        // a redirected stdout is block buffered — the line simply does not
        // appear until the buffer fills, which made the P37 gate wait for a
        // message the server had already "printed"
        warn(
          "rules active: \{pipelines.length()} task(s) (\{pipelines.join(", ")}), \{transforms} transform(s) (version \{stamp})\n",
        )
      }
    }
    Err(e) => {
      // keep previous rules; stamp anyway so a fixed spec (new mtime
      // from the next apply) triggers exactly one fresh attempt
      self.stamp = stamp
      warn("warning: rule reload rejected, keeping previous rules: \{e}\n")
    }
  }
}

///|
/// Compiles the applied spec's transform chain (compile-once assets).
fn load_chains_from_topology(
  data_dir : String,
) -> Result[(Array[String], Map[String, Array[CompiledNode]]), String] {
  let set = match try_load_task_set(data_dir) {
    Ok(set) => set
    Err(e) => return Err(e)
  }
  let store = file_metadata_store(data_dir)
  let chains : Map[String, Array[CompiledNode]] = {}
  let names : Array[String] = []
  for task in set.tasks {
    let chain : Array[CompiledNode] = []
    for t in task.spec.transforms {
      match compile_node(store, data_dir, t) {
        Ok(node) => chain.push(node)
        Err(e) => return Err("task \{task.name}: \{e}")
      }
    }
    chains[task.spec.topic.name] = chain
    names.push(task.name)
  }
  Ok((names, chains))
}
