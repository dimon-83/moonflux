#!/bin/bash
# All moonflux gates, in dependency order — the one command that answers
# "is the current milestone still green?".
#
# Each gate is independently runnable and self-describing; this script
# only sequences them and reports a summary, so a failure points at the
# gate to open, not at this file.
#
# Usage:
#   scripts/gates.sh              # everything
#   scripts/gates.sh fast         # skip the E2E gates (still builds + tests)
#
# OUTPUT BUDGET (decision 99). This suite is run many times a day, and every
# run's output is rendered again wherever it is watched: a terminal, a CI log
# view, an agent's transcript. Measured on the way in: a full run printed ~770
# lines to the console, and the same 770 lines were re-rendered on every rerun —
# that repeated rendering, not any single file, is what exhausted a client's
# renderer. So the default is a SUMMARY: each step writes its full output to a
# log file, the console gets one line per step, and a failing step gets a
# bounded tail plus the path to its full log. Nothing is lost — it is on disk.
#
#   MOONFLUX_GATES_VERBOSE=1   stream every step's output (the old behaviour)
#   MOONFLUX_GATES_TAIL=N      lines of a failing step's log to show (default 25)
#   MOONFLUX_GATES_LOGDIR=D    where the per-step logs go
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

MODE="${1:-full}"
FAILED=()
PASSED=()
VERBOSE="${MOONFLUX_GATES_VERBOSE:-0}"
TAIL_LINES="${MOONFLUX_GATES_TAIL:-25}"
LOGDIR="${MOONFLUX_GATES_LOGDIR:-}"
if [ -z "$LOGDIR" ]; then
  LOGDIR="$(mktemp -d /tmp/moonflux-gates.XXXXXX)"
fi
mkdir -p "$LOGDIR"

# Report-only per-step resource accounting (off by default). `time -l` on
# macOS/BSD, `time -v` on GNU: each step's resource record goes beside its log
# (the gate's own log stays clean) and one RES line is printed after PASS/FAIL.
RESOURCE="${MOONFLUX_GATES_RESOURCE:-0}"
RESOURCE_FLAG=""
if [ "$RESOURCE" = "1" ] && [ -x /usr/bin/time ]; then
  if [ "$(uname -s)" = "Darwin" ]; then
    RESOURCE_FLAG="-l"
  else
    RESOURCE_FLAG="-v"
  fi
fi

# Keep the last N gate log dirs (default 20) so repeated local/CI runs do not
# grow /tmp forever. The current run's dir is never removed.
KEEP_LOGS="${MOONFLUX_GATES_KEEP_LOGS:-20}"
case "$KEEP_LOGS" in
  ''|*[!0-9]*) KEEP_LOGS=20 ;;
esac
if [ "$KEEP_LOGS" -gt 0 ]; then
  kept=0
  for old_dir in $(ls -dt /tmp/moonflux-gates.* 2>/dev/null); do
    kept=$((kept + 1))
    if [ "$kept" -gt "$KEEP_LOGS" ] && [ "$old_dir" != "$LOGDIR" ]; then
      rm -rf -- "$old_dir"
    fi
  done
fi

report_resources() { # $1 = log path, $2 = label, $3 = elapsed seconds
  local logfile="$1" label="$2" elapsed="$3" rss_mb=""
  [ -n "$RESOURCE_FLAG" ] || return 0
  [ -f "$logfile.time" ] || return 0
  if [ "$RESOURCE_FLAG" = "-l" ]; then
    rss_mb="$(awk '/maximum resident set size/ {printf "%.0f", $1 / 1048576}' \
      "$logfile.time" | tail -1)"
  else
    rss_mb="$(awk -F: '/Maximum resident set size/ {printf "%.0f", $2 / 1024}' \
      "$logfile.time" | tail -1)"
  fi
  [ -n "$rss_mb" ] &&
    printf 'RES   %-40s %4ss  peak_rss=%sMB (report-only)\n' \
      "$label" "$elapsed" "$rss_mb"
}

# A foreground terminal is how a caller gets exposed to every pipe a leaked gate
# spawns (AGENT.md rule 1): the caller waits for a pipe held by a daemon it never
# started. CI has no TTY and must keep working, so this is a nudge, not a
# refusal — the same reason the hygiene audit is static rather than a runtime
# check.
if [ -t 1 ] && [ "${MOONFLUX_GATES_FOREGROUND_OK:-0}" != "1" ]; then
  printf 'note: this is a foreground terminal. Heavy runs belong in scripts/gates-bg.sh\n' >&2
  printf '      (detached: nothing a gate spawns can hold this terminal open).\n' >&2
  printf '      set MOONFLUX_GATES_FOREGROUND_OK=1 to silence this.\n' >&2
fi

step() { # $1 = label, rest = command
  local label="$1"
  shift
  local slug log start elapsed
  slug="$(printf '%s' "$label" | tr -c 'A-Za-z0-9._-' '_' | cut -c1-60)"
  log="$LOGDIR/$slug.log"
  # Optional resource cap for heavy E2E gates on Linux (RLIMIT_AS is not
  # reliably enforceable on macOS): ulimit -v in KB before exec. Opt-in via
  # MOONFLUX_GATES_HEAVY_MEM_MB (heavy gates) or MOONFLUX_GATES_STEP_MEM_MB
  # (all steps); no limit when unset.
  local mem_mb="" mem_kb=""
  case "$label" in
    *p15-bulk* | *p17-bench* | *p29-examples* | *p42-docker* | *p49-docker-cluster*)
      mem_mb="${MOONFLUX_GATES_HEAVY_MEM_MB:-${MOONFLUX_GATES_STEP_MEM_MB:-}}"
      ;;
    *)
      mem_mb="${MOONFLUX_GATES_STEP_MEM_MB:-}"
      ;;
  esac
  case "$mem_mb" in
    ''|*[!0-9]*) mem_mb="" ;;
  esac
  if [ -n "$mem_mb" ] && [ "$(uname -s)" = "Linux" ]; then
    mem_kb=$((mem_mb * 1024))
  fi
  local limit="${MOONFLUX_GATES_STEP_TIMEOUT:-900}"
  case "$label" in
    *p15-bulk* | *p17-bench* | *p29-examples* | *p42-docker* | *p49-docker-cluster*)
      limit="${MOONFLUX_GATES_HEAVY_TIMEOUT:-600}"
      ;;
  esac
  local -a run_cmd
  if [ -n "$RESOURCE_FLAG" ]; then
    run_cmd=(/usr/bin/time "$RESOURCE_FLAG" -o "$log.time")
  fi
  run_cmd+=("$@")
  if [ "$VERBOSE" = "1" ]; then
    printf '\n=== %s ===\n' "$label"
    # pipefail (set above) makes the pipeline carry the STEP's status, not tee's
    if ( if [ -n "$mem_kb" ]; then ulimit -v "$mem_kb" 2>/dev/null || true; fi; exec "${run_cmd[@]}" ) 2>&1 | tee "$log"; then
      PASSED+=("$label")
    else
      FAILED+=("$label")
    fi
    return
  fi
  start="$(date +%s)"
  # Two things this shape buys, and both are about a step not taking its caller
  # down with it:
  #
  #   * `</dev/null` + `> log`: nothing a gate spawns inherits THIS script's
  #     stdin/stdout. That inheritance is how a suite run becomes a hung terminal
  #     or a crashed client — the caller waits for a pipe that a daemon it never
  #     started still holds open.
  #   * `set -m` in the PARENT around the background launch + a watchdog: bash
  #     puts a background job into its own process group only when job control
  #     is already enabled at launch. `( set -m; exec ... ) &` is too late —
  #     measured: the child's pgid stayed the shell's pgid and `kill -TERM -$pid`
  #     failed, leaving grandchildren alive on timeout. Enabling it here (then
  #     disabling it right after the fork to suppress job-status chatter) makes
  #     the step's pgid == its pid, so the watchdog reaps the whole tree.
  # fd 3 is the CONSOLE, deliberately opened before stdout is sent to the log file
  # (`3>&1` must come first, or 3 would point into the log too). A gate may write a
  # BOUNDED progress line to >&3 — one per leg — and it reaches the CI job log as it
  # happens. Measured need (decision 130): when a job is killed from outside, the
  # step's log file dies with the VM, `if: always()` never runs, and the artifact
  # upload cannot save the evidence; three runs of the full suite died inside p48
  # leaving nothing behind. Bounded by construction: a heartbeat per leg, not a
  # transcript.
  set -m
  ( if [ -n "$mem_kb" ]; then ulimit -v "$mem_kb" 2>/dev/null || true; fi; exec "${run_cmd[@]}" ) \
    3>&1 </dev/null > "$log" 2>&1 &
  local pid=$!
  set +m
  local waited=0 status=0
  while kill -0 "$pid" 2>/dev/null; do
    if [ "$waited" -ge "$limit" ]; then
      elapsed="$(( $(date +%s) - start ))"
      FAILED+=("$label (timeout)")
      printf 'FAIL  %-40s %4ss  TIMEOUT after %ss, killing its process group  %s\n' \
        "$label" "$elapsed" "$limit" "$log"
      tail -n "$TAIL_LINES" "$log" | sed 's/^/      | /'
      kill -TERM -"$pid" 2>/dev/null || kill -TERM "$pid" 2>/dev/null
      sleep 2
      kill -9 -"$pid" 2>/dev/null || kill -9 "$pid" 2>/dev/null
      wait "$pid" 2>/dev/null
      [ -n "$RESOURCE_FLAG" ] && report_resources "$log" "$label" "$elapsed"
      return
    fi
    sleep 1
    waited=$((waited + 1))
  done
  wait "$pid"
  status=$?
  elapsed="$(( $(date +%s) - start ))"
  if [ "$status" -eq 0 ]; then
    PASSED+=("$label")
    # the preview prefers the gate's own verdict over whatever line happens to
    # be last (a shell job-control notice like "Killed: 9" is not a verdict)
    local preview
    preview="$(grep -E 'PASS:|FAIL:|all green|passed, [0-9]+ failed|Total tests' "$log" |
      tail -n 1 | tr -d '\r' | cut -c1-58)"
    [ -n "$preview" ] || preview="$(tail -n 1 "$log" | tr -d '\r' | cut -c1-58)"
    printf 'PASS  %-40s %4ss  %s\n' "$label" "$elapsed" "$preview"
    report_resources "$log" "$label" "$elapsed"
  else
    FAILED+=("$label")
    printf 'FAIL  %-40s %4ss  %s\n' "$label" "$elapsed" "$log"
    tail -n "$TAIL_LINES" "$log" | sed 's/^/      | /'
    report_resources "$log" "$label" "$elapsed"
  fi
}

# 1. static: formatting, generated artifacts, four-backend matrix
step "moon fmt --check" moon fmt --check

# A gate must not feed a spec through /dev/stdin (P34, decision 75).
#
# Why this is a static check rather than a comment: bash implements
# here-documents differently per platform — macOS's bash 3.2 materialises them
# as temp files, bash 5.1+ (Linux CI) uses a pipe — and `read_file` sizes the
# file before reading it, so on Linux the spec arrives as "0 bytes" and the
# apply fails. Eleven gates died silently that way on the Linux full run (the
# failure was invisible because stdout was redirected and `set -e` exited).
# A platform-dependent death that says nothing is worth a five-line guard.
step "audit-flags.py" scripts/audit-flags.py
step "audit-shell-vars.py" python3 scripts/audit-shell-vars.py scripts
# static, instant, and it runs NO gate: whether the gates themselves can hang
# the caller or leak a process is exactly what cannot be answered by running
# them (decision 102)
step "audit-gate-hygiene.py" python3 scripts/audit-gate-hygiene.py
# the suite's own mechanisms are checked the same way: deleting the watchdog,
# the detached launch or the watcher would silently return the repository to a
# state where a gate run can take its caller down (AGENT.md rule 1)
step "audit-gate-hygiene.py --suite" python3 scripts/audit-gate-hygiene.py --suite .
step "audit-verbs.py" scripts/audit-verbs.py
step "no gate routes data through the stdin device" bash -c '
  # COMMENT LINES ARE NOT USAGES. The first version of this guard matched the
  # explanation in e2e-p7-partitions.sh and failed on its own documentation —
  # a guard that trips over its own reason is a guard people delete reasons to
  # satisfy. So: match the path anywhere, ignore matches on comment lines.
  hits=$(grep -n "/dev/stdin" scripts/e2e-*.sh 2>/dev/null |
    grep -vE "^[^:]+:[0-9]+:[[:space:]]*#")
  if [ -n "$hits" ]; then
    echo "$hits"
    echo "these gates route data through the stdin device; write it to a file:" >&2
    echo "bash materialises heredocs/here-strings as pipes on Linux, and a" >&2
    echo "sized-then-pread reader fails on a pipe (see scripts/gates.sh)." >&2
    exit 1
  fi'

step "generated artifacts are current" bash -c '
  python3 tools/gen_spec_corpus.py --check &&
  python3 tools/gen_protocol_vectors.py --check &&
  python3 tools/gen_operator_golden.py --check &&
  python3 tools/gen_operator_catalog.py --check &&
  python3 tools/gen_skill_catalog.py --check &&
  python3 tools/gen_agent_docs.py --check'

# interfaces must be regenerated with the code that changed them: a
# stale pkg.generated.mbti is how P15 shipped a whole round without
# filing its new public surface (caught in review, not by this gate —
# which is why this step exists).
#
# moon info failing is NOT "no interfaces changed": on CI's first run a
# broken dependency graph (a fresh checkout without `moon update`) made
# this step report PASS while every other moon command failed. Same hole
# as the build matrix below — a tool that could not run is not a tool
# that found nothing.
step "moon info: interfaces are current" bash -c '
  if ! out=$(moon info 2>&1); then
    echo "moon info failed — the interface freshness check could not run:" >&2
    printf "%s\n" "$out" >&2
    exit 1
  fi
  stale=$(git status --porcelain -- "*pkg.generated.mbti")
  if [ -n "$stale" ]; then
    echo "pkg.generated.mbti is stale — run moon info and commit the diff:" >&2
    echo "$stale" >&2
    exit 1
  fi'

for target in wasm wasm-gc js native; do
  # A missing toolchain must not read as a passing build. Matching the
  # output for '^Error' alone silently passed whenever moon failed some
  # other way (no PATH entry, bad flag, killed by the OS) — the compile
  # matrix is the one leg whose whole job is "did this backend build",
  # so the exit status is the answer and the output is printed, not
  # swallowed.
  step "moon build --target $target" bash -c "
    if ! out=\$(moon build --target $target 2>&1); then
      printf '%s\n' \"\$out\" >&2
      exit 1
    fi
    printf '%s\n' \"\$out\" | grep -E '^Error' && exit 1
    exit 0"
done

# Operator artifacts are sanitized (import-free guest) before native tests:
# under newer toolchains a whole-module wasm build links the WASI print helper
# into operator executables, and the wasmtime whitebox test loads those
# artifacts. Building them here keeps the "guest has no imports" contract true
# for the test matrix; E2E uses the same artifacts afterwards.
step "build-operators.sh" scripts/build-operators.sh

# 2. tests: the kernel must pass on at least two backends (AGENTS §6)
step "moon test --target native" moon test --target native
step "moon test --target wasm-gc" moon test --target wasm-gc

# The console's kernel (apps/editor-kernel) is the page's ONLY protocol speaker
# and parser (P4), and it runs on the JS target - which this suite was not
# testing at all. The target the page actually runs on was the one target nobody
# tested; the management UI's new verbs are gated by exactly these tests.
step "moon test --target js apps/editor-kernel" moon test --target js apps/editor-kernel

# The E2E gates below must test *this* build. They default to the debug
# binary for the same reason, and exporting it here makes that explicit
# rather than incidental.
export MOONFLUX_EXE="$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe"

# 4. gates
#
# Not in this list: scripts/e2e-p4-editor.sh and
# scripts/e2e-p27-editor-functions.sh. Their first halves are
# mechanical (build, start the broker, assert on data), but the
# milestone's gate is "a browser composes a pipeline and consumes
# data" (and, for p27, "a browser authors a rule asset and rebinds
# it"), and no shell script can press a button. Run them as:
#   scripts/e2e-p4-editor.sh setup    # prints the editor URL
#   … drive the page (agent or human) …
#   scripts/e2e-p4-editor.sh verify
# and, for the function-set UI (two drive rounds, one per revision):
#   scripts/e2e-p27-editor-functions.sh setup
#   … drive round 1 …  bump … drive round 2 …
#   scripts/e2e-p27-editor-functions.sh verify
step "crosscheck-protocol.sh" scripts/crosscheck-protocol.sh
if [ "$MODE" != "fast" ]; then
  step "e2e-p0.sh" scripts/e2e-p0.sh
  step "e2e-p0p.sh" scripts/e2e-p0p.sh
  step "e2e-p1-connectors.sh" scripts/e2e-p1-connectors.sh
  step "e2e-p1-rules.sh" scripts/e2e-p1-rules.sh
  step "e2e-p3-nodes.sh" scripts/e2e-p3-nodes.sh
  step "e2e-p3-replication.sh" scripts/e2e-p3-replication.sh
  step "e2e-p3-failover.sh" scripts/e2e-p3-failover.sh
  step "e2e-p3-metadata.sh" scripts/e2e-p3-metadata.sh
  step "e2e-p4-readmodes.sh" scripts/e2e-p4-readmodes.sh
  step "e2e-p4-ws.sh" scripts/e2e-p4-ws.sh
  step "e2e-p5-concurrency.sh" scripts/e2e-p5-concurrency.sh
  step "e2e-p5-partitions.sh" scripts/e2e-p5-partitions.sh
  step "e2e-p5-operator.sh" scripts/e2e-p5-operator.sh
  step "e2e-p6-functions.sh" scripts/e2e-p6-functions.sh
  step "e2e-p7-partitions.sh" scripts/e2e-p7-partitions.sh
  step "e2e-p8-storage.sh" scripts/e2e-p8-storage.sh
  step "e2e-p9-groups.sh" scripts/e2e-p9-groups.sh
  step "e2e-p11-assets.sh" scripts/e2e-p11-assets.sh
  step "e2e-p12-security.sh" scripts/e2e-p12-security.sh
  step "e2e-p13-control-plane.sh" scripts/e2e-p13-control-plane.sh
  step "e2e-p14-compaction.sh" scripts/e2e-p14-compaction.sh
  step "e2e-p15-bulk.sh" scripts/e2e-p15-bulk.sh
  step "e2e-p16-logcache.sh" scripts/e2e-p16-logcache.sh
  step "e2e-p17-bench.sh" scripts/e2e-p17-bench.sh
  step "e2e-p19-mqtt.sh" scripts/e2e-p19-mqtt.sh
  step "e2e-p20-kafka.sh" scripts/e2e-p20-kafka.sh
  step "e2e-p22-serve-groups.sh" scripts/e2e-p22-serve-groups.sh
  step "e2e-p23-cli.sh" scripts/e2e-p23-cli.sh
  step "e2e-p24-rotation.sh" scripts/e2e-p24-rotation.sh
  step "e2e-p25-compression.sh" scripts/e2e-p25-compression.sh
  step "e2e-p26-scalar.sh" scripts/e2e-p26-scalar.sh
  step "e2e-p28-maintenance.sh" scripts/e2e-p28-maintenance.sh
  step "e2e-p29-examples.sh" scripts/e2e-p29-examples.sh
  step "e2e-p30-connector-examples.sh" scripts/e2e-p30-connector-examples.sh
  step "e2e-p31-state.sh" scripts/e2e-p31-state.sh
  step "e2e-p32-callout.sh" scripts/e2e-p32-callout.sh
  step "e2e-p33-topic-relay.sh" scripts/e2e-p33-topic-relay.sh
  step "e2e-p34-sc-ha.sh" scripts/e2e-p34-sc-ha.sh
  step "e2e-p35-metrics.sh" scripts/e2e-p35-metrics.sh
  step "e2e-p36-state-migration.sh" scripts/e2e-p36-state-migration.sh
  step "e2e-p37-multi-task.sh" scripts/e2e-p37-multi-task.sh
  step "e2e-p37b-cluster-tasks.sh" scripts/e2e-p37b-cluster-tasks.sh
  step "e2e-p38-run-registration.sh" scripts/e2e-p38-run-registration.sh
  step "e2e-p39-console.sh" scripts/e2e-p39-console.sh
  # the editor renders opt-in spec.graph DAGs too: kernel view == CLI view for
  # graph docs (routing/on_no_match/partitioning, merge details, route when),
  # validate reports general-dag nodes/edges, the page's own renderer draws all
  # nodes/edges (executed with a DOM stub), and the load-spec/render-only path
  # plus ABI 6 are wired
  step "e2e-p228-editor-graph-render.sh" scripts/e2e-p228-editor-graph-render.sh
  step "e2e-p40-panels.sh" scripts/e2e-p40-panels.sh
  # the management panel (P37-5c): the scheduler's table and the lifecycle verbs,
  # driven through the page's own kernel artifact against a real control plane
  step "e2e-p53-management-panel.sh" scripts/e2e-p53-management-panel.sh
  # the deployment plane (P0-2): one runner over a whole task set, and the
  # restart that must not repeat a side effect
  step "e2e-p54-deployment-plane.sh" scripts/e2e-p54-deployment-plane.sh
  # a task that cannot stay up must be a FACT in the table, not a log line
  step "e2e-p55-crash-loop.sh" scripts/e2e-p55-crash-loop.sh
  # one template plus a fleet of points becomes a task set, with the refusals that
  # keep a typo out of the cluster
  step "e2e-p56-points.sh" scripts/e2e-p56-points.sh
  # the run log lives in the cluster: task logs --remote reads it from the data
  # node that hosts it, even after the task's own node is gone
  step "e2e-p57-cluster-runlog.sh" scripts/e2e-p57-cluster-runlog.sh
  # the sink side of the cluster data path: a task publishes into the topics the
  # data plane hosts, and the unimplemented half refuses by name
  step "e2e-p58-cluster-data.sh" scripts/e2e-p58-cluster-data.sh
  # a task that lives entirely on cluster topics: source and sink both hosted by
  # the data plane, with the end-of-topic semantics a restart depends on
  step "e2e-p59-cluster-pipeline.sh" scripts/e2e-p59-cluster-pipeline.sh
  # durable progress: a group member that survives a restart without losing what
  # arrived while it was down and without replaying what it already delivered
  step "e2e-p60-group-source.sh" scripts/e2e-p60-group-source.sh
  # FlowSpec v1 (M1): COD consecutive alert from rule -> catalog operators -> result log -> webhook
  step "e2e-p61-flow-cod.sh" scripts/e2e-p61-flow-cod.sh
  # std.aggregate: event-time tumbling window aggregates + HAVING (eKuiper shape)
  step "e2e-p62-aggregate.sh" scripts/e2e-p62-aggregate.sh
  # std.analytic: cross-event lag/latest/changed/had_changed/acc_* over keyed state
  step "e2e-p63-analytic.sh" scripts/e2e-p63-analytic.sh
  # std.aggregate window family: hopping, session and count windows
  step "e2e-p64-windows.sh" scripts/e2e-p64-windows.sh
  # mbel 0.6.0 eKuiper-compatible pure builtins via expr transforms (+ date probe)
  step "e2e-p65-mbel-builtins.sh" scripts/e2e-p65-mbel-builtins.sh
  # mbel-record: record-level filter/project/unnest/key expressions
  step "e2e-p66-record.sh" scripts/e2e-p66-record.sh
  # join: multi-source windowed two-input join (inner/left/right/full/cross)
  step "e2e-p67-join.sh" scripts/e2e-p67-join.sh
  # FlowSpec M3: multi-source + join/mbel-record pre-transforms -> consecutive rule
  step "e2e-p68-flow-multi.sh" scripts/e2e-p68-flow-multi.sh
  # sink-first commit order: state is not committed when the sink flush fails
  step "e2e-p69-commit-order.sh" scripts/e2e-p69-commit-order.sh
  # durable join state: join buffers survive a pipeline run boundary via the state topic
  step "e2e-p70-join-state.sh" scripts/e2e-p70-join-state.sh
  # topic primary + topic extra source join with durable cursor/state across runs
  step "e2e-p71-topic-join.sh" scripts/e2e-p71-topic-join.sh
  # mbel-record runtime error policy: dead-letter envelope vs default fail-closed
  step "e2e-p72-dead-letter.sh" scripts/e2e-p72-dead-letter.sh
  # FlowSpec multi-rule/multi-result orchestration (one task per result)
  step "e2e-p73-flow-orchestration.sh" scripts/e2e-p73-flow-orchestration.sh
  # FlowSpec rule chaining through a result topic as the next rule's topic source
  step "e2e-p74-flow-chain.sh" scripts/e2e-p74-flow-chain.sh
  # FlowSpec dead_letter + pre-transform mbel-record on_error=dead_letter
  step "e2e-p75-flow-dead-letter.sh" scripts/e2e-p75-flow-dead-letter.sh
  # FlowSpec join with a platform topic as the extra (right) source
  step "e2e-p76-flow-topic-join.sh" scripts/e2e-p76-flow-topic-join.sh
  # FlowSpec aggregate rule: windowed aggregate + optional HAVING
  step "e2e-p77-flow-aggregate.sh" scripts/e2e-p77-flow-aggregate.sh
  # group extra source (join right input) with coordinator and committed offsets
  step "e2e-p83-group-extra-join.sh" scripts/e2e-p83-group-extra-join.sh
  # cluster topic/group primary join with remote state on the cluster
  step "e2e-p84-cluster-primary-join.sh" scripts/e2e-p84-cluster-primary-join.sh
  # cluster topic extra feed (leader fetch, state cursor) and cluster DLQ
  step "e2e-p85-cluster-topic-extra-dlq.sh" scripts/e2e-p85-cluster-topic-extra-dlq.sh
  # cluster topic extra feed reconnects after a leader failover
  step "e2e-p86-cluster-topic-extra-failover.sh" scripts/e2e-p86-cluster-topic-extra-failover.sh
  # fanout retry only re-flushes failed sinks per batch
  step "e2e-p87-fanout-retry.sh" scripts/e2e-p87-fanout-retry.sh
  # FlowSpec group connector with flow run --control
  step "e2e-p88-flow-group-source.sh" scripts/e2e-p88-flow-group-source.sh
  # aggregate sliding window + collect/stddev + FlowSpec mapping
  step "e2e-p89-aggregate-sliding-ops.sh" scripts/e2e-p89-aggregate-sliding-ops.sh
  # explicit watermark channel: EOF flush and host idle watermark
  step "e2e-p90-watermark-close.sh" scripts/e2e-p90-watermark-close.sh
  # per-sink outbox: idempotency key and crash resume
  step "e2e-p91-outbox-idempotency.sh" scripts/e2e-p91-outbox-idempotency.sh
  # late-record downgrade: drop + count (aggregate/threshold-run, FlowSpec)
  step "e2e-p92-late-drop.sh" scripts/e2e-p92-late-drop.sh
  # default produce ack is announced as leader-local fsync at server startup
  step "e2e-p93-ack-contract.sh" scripts/e2e-p93-ack-contract.sh
  # spu /metrics + pipeline structured batch telemetry
  step "e2e-p94-observability.sh" scripts/e2e-p94-observability.sh
  # control-plane metadata backup/restore drill with a live data plane
  step "e2e-p95-sc-dr-drill.sh" scripts/e2e-p95-sc-dr-drill.sh
  # leader lease self-fencing: stale leader refuses writes after control-plane loss
  step "e2e-p96-leader-lease.sh" scripts/e2e-p96-leader-lease.sh
  # content-anchored SYNC_ACK: divergent tail LEO does not advance HW
  step "e2e-p97-content-anchor.sh" scripts/e2e-p97-content-anchor.sh
  # versioned release archive: install, upgrade, rollback, checksum
  step "e2e-p98-release-install.sh" scripts/e2e-p98-release-install.sh
  # per-operator state namespaces (shared state topic isolation)
  step "e2e-p99-state-namespace.sh" scripts/e2e-p99-state-namespace.sh
  # hub admission cap: refuse connections over --max-connections
  step "e2e-p100-max-connections.sh" scripts/e2e-p100-max-connections.sh
  # rolling restart of RF=2 data nodes (same binary version)
  step "e2e-p101-rolling-restart.sh" scripts/e2e-p101-rolling-restart.sh
  # control-plane endpoint list failover (client-side VIP substitute)
  step "e2e-p102-sc-endpoint-failover.sh" scripts/e2e-p102-sc-endpoint-failover.sh
  # hub-level request rate limit (structured ERR_OVERLOADED shedding)
  step "e2e-p103-request-rate-limit.sh" scripts/e2e-p103-request-rate-limit.sh
  # per-credential request quota (auth.json max_rps)
  step "e2e-p104-credential-quota.sh" scripts/e2e-p104-credential-quota.sh
  # prefix digest chain: matching tail anchor + wrong chain is rejected
  step "e2e-p105-prefix-chain.sh" scripts/e2e-p105-prefix-chain.sh
  # per-credential concurrent connection cap (auth.json max_connections)
  step "e2e-p106-credential-connections.sh" scripts/e2e-p106-credential-connections.sh
  # tenant grouping: shared request/connection quotas via auth.json tenants
  step "e2e-p107-tenant-quota.sh" scripts/e2e-p107-tenant-quota.sh
  # runner child process limits (RLIMIT_CPU / NOFILE / best-effort memory)
  step "e2e-p108-runner-limits.sh" scripts/e2e-p108-runner-limits.sh
  # scheduled batch tasks: task-document cron + source cursors (HTTP field, file offset, group drain)
  step "e2e-p109-cron-batch.sh" scripts/e2e-p109-cron-batch.sh
  # high-priority credentials keep a reserved slice of the process-wide rate bucket
  step "e2e-p110-priority-shedding.sh" scripts/e2e-p110-priority-shedding.sh
  # a slow/failing sink is backpressure, not death: the run and group membership stay alive while retrying
  step "e2e-p111-backpressure-liveness.sh" scripts/e2e-p111-backpressure-liveness.sh
  # the runner's own /metrics + /healthz surface (live gauges, un-tainted labels, real health reads)
  step "e2e-p112-runner-metrics.sh" scripts/e2e-p112-runner-metrics.sh
  # release artifact signing (detached signature) and verified installs
  step "e2e-p113-release-signing.sh" scripts/e2e-p113-release-signing.sh
  # F4: prefix-digest probe + O(log n) binary localization of a divergent prefix
  step "e2e-p114-prefix-binary-localize.sh" scripts/e2e-p114-prefix-binary-localize.sh
  # tenant topic-prefix data isolation (data plane + topic declarations/list)
  step "e2e-p115-tenant-topic-prefix.sh" scripts/e2e-p115-tenant-topic-prefix.sh
  # per-batch operator telemetry: node timings, state size, watermark gauge
  step "e2e-p116-operator-telemetry.sh" scripts/e2e-p116-operator-telemetry.sh
  # pipeline run's own scrapeable /metrics + /healthz surface
  step "e2e-p117-pipeline-metrics.sh" scripts/e2e-p117-pipeline-metrics.sh
  # online leadership drain: planned handoff without stopping the data node
  step "e2e-p118-online-drain.sh" scripts/e2e-p118-online-drain.sh
  # pipeline run threshold alerts: firing/resolved JSON on stderr + /metrics counters
  step "e2e-p119-alerts.sh" scripts/e2e-p119-alerts.sh
  # tenant consumer-group isolation (join/list/describe/commit on serve and SC)
  step "e2e-p120-tenant-group-prefix.sh" scripts/e2e-p120-tenant-group-prefix.sh
  # W3C trace context: produce -> record headers -> callout/HTTP-sink egress
  step "e2e-p121-trace-context.sh" scripts/e2e-p121-trace-context.sh
  # HTTP sink circuit breaker: open after consecutive failures, half-open probe
  step "e2e-p122-http-sink-breaker.sh" scripts/e2e-p122-http-sink-breaker.sh
  # tenant run-prefix isolation (run registration + run list on serve/SC)
  step "e2e-p123-tenant-run-prefix.sh" scripts/e2e-p123-tenant-run-prefix.sh
  # tenant task namespace: schedule list filtering + task start/stop boundary
  step "e2e-p124-tenant-schedule-prefix.sh" scripts/e2e-p124-tenant-schedule-prefix.sh
  # global cluster task set is not tenant-scoped: tenant-bound apply/delete/fetch denied
  step "e2e-p125-global-task-set-scope.sh" scripts/e2e-p125-global-task-set-scope.sh
  # global function-set assets: tenant-bound create/list/get/delete/fetch denied
  step "e2e-p126-global-function-set-scope.sh" scripts/e2e-p126-global-function-set-scope.sh
  # global cluster node view and node drain: tenant-bound credentials denied
  step "e2e-p127-cluster-view-scope.sh" scripts/e2e-p127-cluster-view-scope.sh
  # pipeline span generation + sampling + OTLP/HTTP JSON export
  step "e2e-p128-otlp-export.sh" scripts/e2e-p128-otlp-export.sh
  # run table host placement fields: blanked for tenant-bound readers
  step "e2e-p129-run-fields-isolation.sh" scripts/e2e-p129-run-fields-isolation.sh
  # coordinator metrics: total committed consumer-group backlog (serve and SC)
  step "e2e-p130-group-lag-metric.sh" scripts/e2e-p130-group-lag-metric.sh
  # pipeline run metrics: known unread records for a topic source
  step "e2e-p131-pipeline-topic-backlog.sh" scripts/e2e-p131-pipeline-topic-backlog.sh
  # compaction-aware record-level content proof (survivor digest, new node command)
  step "e2e-p132-survivor-proof.sh" scripts/e2e-p132-survivor-proof.sh
  # centralized diagnostics: opt-in OTLP/HTTP JSON log export
  step "e2e-p133-otlp-log-export.sh" scripts/e2e-p133-otlp-log-export.sh
  # topic partition growth: topic alter --partitions (standalone + cluster)
  step "e2e-p134-topic-partition-growth.sh" scripts/e2e-p134-topic-partition-growth.sh
  # node join: existing partitions keep their replica set and leader
  step "e2e-p135-node-join-safe-placement.sh" scripts/e2e-p135-node-join-safe-placement.sh
  # worker capacity credits: runner --max-tasks bounds scheduler placement
  step "e2e-p136-worker-capacity.sh" scripts/e2e-p136-worker-capacity.sh
  # controlled follower replica migration: learner catches up, then swap
  step "e2e-p137-controlled-replica-migration.sh" scripts/e2e-p137-controlled-replica-migration.sh
  # tenant task quota: auth.json tenant max_tasks caps assigned task count
  step "e2e-p138-tenant-task-quota.sh" scripts/e2e-p138-tenant-task-quota.sh
  # cluster rebalance: bring a target node in through learner follower migrations
  step "e2e-p139-cluster-rebalance.sh" scripts/e2e-p139-cluster-rebalance.sh
  # task priority: higher priority uses scarce scheduler capacity first
  step "e2e-p140-task-priority.sh" scripts/e2e-p140-task-priority.sh
  # automatic multi-target balance: --auto plans follower moves by replica load
  step "e2e-p141-auto-balance.sh" scripts/e2e-p141-auto-balance.sh
  # node retirement: evacuate leaders and follower slots, then exclude the node
  step "e2e-p142-node-retire.sh" scripts/e2e-p142-node-retire.sh
  # run host binding: a scheduled run report must match its worker's host
  step "e2e-p143-run-host-binding.sh" scripts/e2e-p143-run-host-binding.sh
  # controlled leader move: hand one partition's leadership to a named replica
  step "e2e-p144-move-leader.sh" scripts/e2e-p144-move-leader.sh
  # automatic leader balance: --leaders moves leadership by leader count
  step "e2e-p145-leader-balance.sh" scripts/e2e-p145-leader-balance.sh
  # tenant-bound Node is not a cluster data node (infrastructure commands refused)
  step "e2e-p146-tenant-node-infra.sh" scripts/e2e-p146-tenant-node-infra.sh
  # offline-replica repair: --repair moves a failed node's replica slots to healthy spus
  step "e2e-p147-repair-offline-replica.sh" scripts/e2e-p147-repair-offline-replica.sh
  # tenant group-member prefix: member ids are scoped per tenant
  step "e2e-p148-member-prefix.sh" scripts/e2e-p148-member-prefix.sh
  # automatic offline-replica repair: SC --auto-repair-ms runs the repair planner
  step "e2e-p149-auto-repair.sh" scripts/e2e-p149-auto-repair.sh
  # automatic follower balance: SC --auto-follower-balance-ms runs the balance planner
  step "e2e-p150-auto-follower-balance.sh" scripts/e2e-p150-auto-follower-balance.sh
  # automatic leader balance: SC --auto-leader-balance-ms moves leadership by leader count
  step "e2e-p151-auto-leader-balance.sh" scripts/e2e-p151-auto-leader-balance.sh
  # SC-HA majority witness locks (opt-in quorum)
  step "e2e-p152-ha-quorum-witness.sh" scripts/e2e-p152-ha-quorum-witness.sh
  # tenant topic quota: auth.json tenant max_topics caps declared topics by prefix
  step "e2e-p153-tenant-topic-quota.sh" scripts/e2e-p153-tenant-topic-quota.sh
  # automatic scale-in: SC --auto-retire-target-spus retires surplus data nodes
  step "e2e-p154-auto-scale-in.sh" scripts/e2e-p154-auto-scale-in.sh
  # automatic scale-out hook: SC --auto-scale-min-spus calls an external provisioner
  step "e2e-p155-auto-scale-out-hook.sh" scripts/e2e-p155-auto-scale-out-hook.sh
  # tenant partition quota: max_partitions caps create/alter totals by topic prefix
  step "e2e-p156-tenant-partition-quota.sh" scripts/e2e-p156-tenant-partition-quota.sh
  # sharded state keyspace: state topic partitions selected by key hash
  step "e2e-p157-state-keyspace-sharding.sh" scripts/e2e-p157-state-keyspace-sharding.sh
  # quorum acknowledgement: produce --acks quorum waits for a majority
  step "e2e-p158-acks-quorum.sh" scripts/e2e-p158-acks-quorum.sh
  # offline state migration: copy the live view to a new partition layout
  step "e2e-p159-state-migrate.sh" scripts/e2e-p159-state-migrate.sh
  # credit=1 backpressure: a blocked sink must stop source pulls, not queue
  step "e2e-p160-credit-backpressure.sh" scripts/e2e-p160-credit-backpressure.sh
  # stable SC endpoint: a gateway resolves the active HA control plane
  step "e2e-p161-sc-gateway.sh" scripts/e2e-p161-sc-gateway.sh
  # HA metadata majority: snapshots committed to witnesses before the local file
  step "e2e-p162-ha-metadata-mirror.sh" scripts/e2e-p162-ha-metadata-mirror.sh
  # JSON HTTP API source: token acquisition, POST body, items, pagination
  step "e2e-p163-http-api-source.sh" scripts/e2e-p163-http-api-source.sh
  # inbound webhook receiver: authenticated POST -> Moonflux topic
  step "e2e-p164-http-webhook.sh" scripts/e2e-p164-http-webhook.sh
  # file sink: append value lines, create parent, never truncate
  step "e2e-p165-file-sink.sh" scripts/e2e-p165-file-sink.sh
  # MQTT hardening: mqtts CA, QoS 1, will/retain, reconnect after a drop
  step "e2e-p166-mqtt-hardening.sh" scripts/e2e-p166-mqtt-hardening.sh
  # Kafka hardening: kafkas CA + SASL/PLAIN, acks, headers retention
  step "e2e-p167-kafka-hardening.sh" scripts/e2e-p167-kafka-hardening.sh
  # Kafka consumer groups: membership, heartbeats, offsets, rebalance
  step "e2e-p168-kafka-consumer-group.sh" scripts/e2e-p168-kafka-consumer-group.sh
  # Database route (README 257): REST/PostgREST bridge via http_api
  step "e2e-p169-postgrest-bridge.sh" scripts/e2e-p169-postgrest-bridge.sh
  # WebSocket data connector (client source/sink; separate from serve --ws)
  step "e2e-p170-ws-connector.sh" scripts/e2e-p170-ws-connector.sh
  # WebSocket inbound server receiver (ws-server)
  step "e2e-p171-ws-server.sh" scripts/e2e-p171-ws-server.sh
  # Architecture-semantics contract guard: no EOS, no leader epoch, no generic DAG
  step "e2e-p172-architecture-semantics.sh" scripts/e2e-p172-architecture-semantics.sh
  # WebSocket server-push subscription server (ws-push)
  step "e2e-p173-ws-push.sh" scripts/e2e-p173-ws-push.sh
  # Operator extensions A/B: aggregate functions, generic Top-N, rate/EWMA
  step "e2e-p174-aggregate-extensions.sh" scripts/e2e-p174-aggregate-extensions.sh
  step "e2e-p175-topn.sh" scripts/e2e-p175-topn.sh
  step "e2e-p176-timeseries.sh" scripts/e2e-p176-timeseries.sh
  # Operator extension C: bounded generic sequence/CEP first slice
  step "e2e-p177-sequence.sh" scripts/e2e-p177-sequence.sh
  # native builtin operators: compiled into the binary, byte-identical to
  # their wasm siblings, no wasm artifact/libwasmtime needed
  step "e2e-p178-native-operators.sh" scripts/e2e-p178-native-operators.sh
  # native stateful builtins: output/state parity with wasm, cross-runtime
  # state continuation, and a stateful run without any wasm artifact
  step "e2e-p179-native-stateful-operators.sh" scripts/e2e-p179-native-stateful-operators.sh
  # prebuilt release path: package with libwasmtime, serve it locally, and
  # install with the one-line installer (no MoonBit toolchain involved)
  step "e2e-p180-prebuilt-release-install.sh" scripts/e2e-p180-prebuilt-release-install.sh
  # As-of stream-table transform (built-in two-input transform)
  step "e2e-p181-asof.sh" scripts/e2e-p181-asof.sh
  # native analytic/timeseries: output/state parity with wasm, mixed-runtime state, clean-cwd run
  step "e2e-p182-native-series.sh" scripts/e2e-p182-native-series.sh
  # chunked HTTP responses + positional array items (direct Tencent-style APIs)
  step "e2e-p185-http-chunked-array.sh" scripts/e2e-p185-http-chunked-array.sh
  # aggregate rolling scalar primitives: span + mad/mse/slope/argmax/argmin/lag,
  # native-vs-wasm parity, split-run state, sliding, config rejections
  step "e2e-p186-aggregate-rolling.sh" scripts/e2e-p186-aggregate-rolling.sh
  # explicit offline columnar batch mode: byte parity with the row engine on
  # rolling scalar chains, prelude fallback, refusals, --no-fsync/--trace
  step "e2e-p187-columnar-batch.sh" scripts/e2e-p187-columnar-batch.sh
  # streaming columnar fast path: auto/row/columnar parity, batch sizes,
  # restart state, fallback shapes, out-of-order refusal, telemetry shape
  step "e2e-p188-columnar-streaming.sh" scripts/e2e-p188-columnar-streaming.sh
  # Result Bus R1: result log, Projection Gate, MQTT projection (QoS1/retain=0),
  # byte identity, ledger + policy version, restart and broker-offline backfill
  step "e2e-p189-result-bus.sh" scripts/e2e-p189-result-bus.sh
  # collect arrays + array/higher-order mbel: batch/stream parity, known values,
  # direct array output, split state, merged --stages, fallback/refusals
  step "e2e-p190-collect-array.sh" scripts/e2e-p190-collect-array.sh
  # MCP AI interaction surface: stdio modern+legacy protocol, Skill catalog and
  # four builtin/plan tools, plan->confirm apply, bounded consume_preview/audit
  step "e2e-p191-mcp-stdio.sh" scripts/e2e-p191-mcp-stdio.sh
  step "e2e-p192-mcp-skills.sh" scripts/e2e-p192-mcp-skills.sh
  # Streamable HTTP transport + static bearer roles + 2026-07-28 HTTP contract
  step "e2e-p193-mcp-http.sh" scripts/e2e-p193-mcp-http.sh
  step "e2e-p190-flow-absent.sh" scripts/e2e-p205-flow-absent.sh
  step "e2e-p191-kafka-partitions.sh" scripts/e2e-p206-kafka-partitions.sh
  step "e2e-p192-flow-when.sh" scripts/e2e-p207-flow-when.sh
  step "e2e-p193-flow-sequence.sh" scripts/e2e-p208-flow-sequence.sh
  step "e2e-p194-dedupe-ttl.sh" scripts/e2e-p194-dedupe-ttl.sh
  step "e2e-p195-counter-ttl.sh" scripts/e2e-p195-counter-ttl.sh
  step "e2e-p196-timeseries-ttl.sh" scripts/e2e-p196-timeseries-ttl.sh
  step "e2e-p197-kafka-idempotent.sh" scripts/e2e-p197-kafka-idempotent.sh
  step "e2e-p198-threshold-ttl.sh" scripts/e2e-p198-threshold-ttl.sh
  step "e2e-p200-flow-sequence-absent.sh" scripts/e2e-p200-flow-sequence-absent.sh
  step "e2e-p201-sequence-patterns.sh" scripts/e2e-p201-sequence-patterns.sh
  step "e2e-p202-analytic-ttl.sh" scripts/e2e-p202-analytic-ttl.sh
  step "e2e-p203-flow-sequence-repeat.sh" scripts/e2e-p203-flow-sequence-repeat.sh
  step "e2e-p204-flow-outbox.sh" scripts/e2e-p204-flow-outbox.sh
  # state-topic partition growth is refused in place (shard layout); ordinary
  # topics still grow; both standalone serve and cluster task set
  step "e2e-p209-state-partition-guard.sh" scripts/e2e-p209-state-partition-guard.sh
  # manifest state.encodingVersion matches current state encodings and the
  # generator enforces the registry (aggregate v6 / threshold-run v2 were stale)
  step "e2e-p210-state-encoding-contract.sh" scripts/e2e-p210-state-encoding-contract.sh
  # A0 opt-in event-time watermark: busy-stream TTL + absent + malformed policy
  step "e2e-p211-event-time-watermark.sh" scripts/e2e-p211-event-time-watermark.sh
  # C1 first slice: MFB v2 idempotent produce on standalone serve — dedup
  # window, epoch fence, restart recovery, mixed old v1 path
  step "e2e-p212-idempotent-producer.sh" scripts/e2e-p212-idempotent-producer.sh
  # C1 cluster slice: SC-issued producer identity, node v2 produce, leader
  # move recovery, coordinator restart and immediate epoch fencing
  step "e2e-p213-cluster-idempotent-producer.sh" scripts/e2e-p213-cluster-idempotent-producer.sh
  # C2 transaction coordinator + markers (serve and sc/data node): begin/add/
  # commit/abort/status, transactional MFB v2 data, idempotent commit/abort
  # markers, LSO read view, timeout/conflict/forged-marker/epoch fencing,
  # restart and corrupt-state recovery, fail-closed coordinator lookup
  step "e2e-p229-eos-transactions.sh" scripts/e2e-p229-eos-transactions.sh
  # C3 read_committed / LSO visibility: opt-in fetch commands, open invisible,
  # commit visible at the marker, aborted skipped, old read modes unchanged,
  # window progress, concurrent readers, restarts, leader move, state replay
  step "e2e-p230-eos-read-committed.sh" scripts/e2e-p230-eos-read-committed.sh
  # C4 transactional pipeline closed loop: opt-in delivery.transactional,
  # one transaction per batch (output/state/progress/offsets), local crash
  # matrix, cluster group source RF=2 with coordinator offsets, rebalance
  # fence, SC restart + leader move recovery, and the legacy semantics guard
  step "e2e-p231-eos-transactional-pipeline.sh" scripts/e2e-p231-eos-transactional-pipeline.sh
  # C5a: opt-in transactional multi-sink fan-out and single-lane transactional
  # graph (DAG branches/merges atomic with state/progress/offsets; new fault
  # points after-first-output/after-first-marker; cluster RF=2 DAG recovery)
  step "e2e-p232-eos-transactional-multi-sink-dag.sh" scripts/e2e-p232-eos-transactional-multi-sink-dag.sh
  # C5b: Kafka transactional producer (InitProducerId txn id ->
  # AddPartitionsToTxn -> transactional Produce -> EndTxn) and
  # read_committed Fetch, with commit/abort/fence fault legs
  step "e2e-p233-kafka-transactions.sh" scripts/e2e-p233-kafka-transactions.sh
  # B1 static DAG IR/compiler: goldens, validation, host expression hook;
  # B4 plan exposure + cycle refusal; legacy semantics unchanged
  step "e2e-p214-dag-compile.sh" scripts/e2e-p214-dag-compile.sh
  # B2 graph runtime: conditional routing, branch state isolation, fanout,
  # graph outbox/retry, columnar refusal; legacy linear run unchanged
  step "e2e-p215-dag-branch.sh" scripts/e2e-p215-dag-branch.sh
  # B3 union merge: edge-order union, explicit duplicates, one-input merge,
  # keyed/barrier refused by name
  step "e2e-p216-dag-merge.sh" scripts/e2e-p216-dag-merge.sh
  # B4 exposure: graph plan contract, apply/list/upsert/replace, task sets
  # with bare+stored graph tasks, run --name, diff, view, bad edge refusal,
  # legacy linear plan/view/apply/run unchanged; cluster remote apply/adopt
  # and node-side bad-edge refusal; plan-side edge validation and honest
  # graph<->linear replacement reporting
  step "e2e-p217-dag-expose.sh" scripts/e2e-p217-dag-expose.sh
  # DAG hardening: join/as-of nodes in a graph (named extra sources, per-node
  # state scope and restart persistence); graph dead-letter and fail-closed
  step "e2e-p218-dag-join-dlq.sh" scripts/e2e-p218-dag-join-dlq.sh
  # DAG no-hit observability: per-node drop report, dropped_total counter,
  # per-node/edge bounded labels, sink retry counters, batch telemetry fields,
  # zero-drop baseline
  step "e2e-p219-dag-metrics.sh" scripts/e2e-p219-dag-metrics.sh
  # DAG no-match dead-lettering: on_no_match=dead_letter requires a DLQ topic,
  # plan/view/diff policy, default drop unchanged, envelope fields, combined
  # transform+no-match DLQ
  step "e2e-p220-dag-no-match-dlq.sh" scripts/e2e-p220-dag-no-match-dlq.sh
  # cluster plan/diff: read-only graph/linear/set/replace plans against the
  # stored task set, stable plan_id, stale apply refusal, bad edge refusal
  step "e2e-p221-cluster-dag-plan.sh" scripts/e2e-p221-cluster-dag-plan.sh
  # MCP graph: read-only graph plan field parity with CLI, plan_id binds the
  # graph document, confirm/stale refusal, apply + run --name, graph diff and
  # policy, graph error paths, graph<->linear topology switch
  step "e2e-p222-mcp-graph.sh" scripts/e2e-p222-mcp-graph.sh
  # keyed/barrier merge: keyed grouping, barrier rounds with durable state and
  # pending reporting, mode in plan/view/diff, validation, bounded buffers
  step "e2e-p223-dag-keyed-barrier-merge.sh" scripts/e2e-p223-dag-keyed-barrier-merge.sh
  # columnar graph fast path: row/auto/columnar parity for routing/merge,
  # counters, keyed order, stateful graph + state rows; fallback shapes and
  # refusals (heterogeneous schemas, barrier, dead_letter, join, no transforms)
  step "e2e-p224-columnar-graph.sh" scripts/e2e-p224-columnar-graph.sh
  # partitioned graph execution: keyed lanes (partition_by / record-key),
  # independent per-lane state and barrier state, lane-scoped DLQ/join rights,
  # aggregated counters/telemetry, plan/view/diff/MCP/cluster exposure and
  # refusals; partitioned graphs fall back to the row engine under auto
  step "e2e-p225-graph-partitioned-parallel.sh" scripts/e2e-p225-graph-partitioned-parallel.sh
  # distributed stages: linear pipeline -> N stage tasks over internal topics
  # (local shared-data-dir or cluster data plane with group-resumed stages),
  # static target placement, per-stage state topics, validation/refusals;
  # p226 also proves a stage-1 worker restart resumes at its committed group
  # offset without replaying old output
  step "e2e-p226-cluster-stages.sh" scripts/e2e-p226-cluster-stages.sh
  # W3 FlowSpec DAG + E2: kind:"operator" rules over catalog keyed/TTL-capable
  # operators (key_ttl, when, tombstones, expiry restart); a multi-rule
  # FlowSpec with top-level `dag` compiles to one spec.graph task (branch,
  # edge when, union merge, result sinks, per-node state); first-match and
  # on_no_match=dead_letter; refusals by name; MCP flow plan/apply parity
  step "e2e-p227-flow-dag-operator.sh" scripts/e2e-p227-flow-dag-operator.sh
  # industrial scenarios: monitoring alert, complex rule, enrichment, aggregation
  step "e2e-p78-industrial-scenarios.sh" scripts/e2e-p78-industrial-scenarios.sh
  step "e2e-p41-deploy.sh" scripts/e2e-p41-deploy.sh
  step "e2e-p42-docker.sh" scripts/e2e-p42-docker.sh
  step "e2e-p43-stuck.sh" scripts/e2e-p43-stuck.sh
  step "e2e-p44-http-headers.sh" scripts/e2e-p44-http-headers.sh
  step "e2e-p45-http-tls.sh" scripts/e2e-p45-http-tls.sh
step "e2e-p46-deploy-routing.sh" scripts/e2e-p46-deploy-routing.sh
step "e2e-p47-poll-retry.sh" scripts/e2e-p47-poll-retry.sh
step "e2e-p48-runner.sh" scripts/e2e-p48-runner.sh
step "e2e-p49-docker-cluster.sh" scripts/e2e-p49-docker-cluster.sh
step "e2e-p50-scheduling.sh" scripts/e2e-p50-scheduling.sh
step "e2e-p51-lifecycle.sh" scripts/e2e-p51-lifecycle.sh
step "e2e-p52-control-reconcile.sh" scripts/e2e-p52-control-reconcile.sh
  step "audit-sdf-coverage.sh --selftest" scripts/audit-sdf-coverage.sh --selftest
fi
step "crosscheck-operators.sh" scripts/crosscheck-operators.sh

printf '\n================ summary ================\n'
# Only the failures are re-listed: each passed step already printed its own line
# above, and repeating 70+ labels here was a third of the console output this
# suite used to produce.
if [ "${#FAILED[@]}" -gt 0 ]; then
  for label in "${FAILED[@]}"; do printf 'FAIL  %s\n' "$label"; done
fi
printf '%d passed, %d failed' "${#PASSED[@]}" "${#FAILED[@]}"
if [ "$VERBOSE" != "1" ]; then
  printf '  (per-step logs: %s)' "$LOGDIR"
fi
printf '\n'
[ "${#FAILED[@]}" -eq 0 ] || exit 1
