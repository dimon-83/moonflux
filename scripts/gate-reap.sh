#!/bin/bash
# gate-reap.sh — clean up the processes a gate started under its temp dir.
#
# The target path comes from GATE_REAP_TARGET (an environment variable), NOT
# argv: a pattern containing the path would otherwise match this helper's own
# command line and its parent shell's argv while trying to reap.
#
# Matching is narrower than the old `pkill -9 -f "$WORK"`:
#   * the path is ERE-escaped (the `.` in /tmp/moonflux-pNN.XXXXXX is literal);
#   * it must appear as a whole path token (`(^|[[:space:]=])<path>(/|[:space:]|$)`)
#     so a random process whose command line merely contains the prefix is not
#     signalled;
#   * an optional GATE_REAP_MATCH requires a SECOND literal substring in the
#     command line (an intersection of the two pid sets). p36 once needed
#     "pipeline run --data-dir <dir>" while an `spu` held the same data dir: a
#     path-only reap killed the node and the next produce failed. The original
#     pkill pattern named the command; the replacement must keep that scope;
#   * TERM first, a bounded pause, then KILL only if survivors remain.
# Exits 0 for "nothing left to reap" as well as when it reaped something, so a
# cleanup trap cannot turn a clean gate's exit status into a failure.
set -u
target="${GATE_REAP_TARGET:-}"
match="${GATE_REAP_MATCH:-}"
if [ -z "$target" ]; then
  echo "gate-reap: refusing empty GATE_REAP_TARGET" >&2
  exit 0
fi
escape_ere() { printf '%s' "$1" | sed 's/[][\\.^$*+?(){}|]/\\&/g'; }
escaped="$(escape_ere "$target")"
pattern="(^|[[:space:]=])${escaped}(/|[[:space:]]|$)"
match_pattern=""
if [ -n "$match" ]; then
  match_pattern="$(escape_ere "$match")"
fi

# The pid set is the intersection of "references our path token" and (when
# requested) "names the command". pgrep is used for both sets instead of ps(1)
# so the helper works in the same minimal environments as the gates.
current_pids() {
  local path_pids match_pids p out
  path_pids="$(pgrep -f "$pattern" 2>/dev/null || true)"
  if [ -z "$match_pattern" ]; then
    printf '%s' "$path_pids"
    return 0
  fi
  match_pids="$(pgrep -f "$match_pattern" 2>/dev/null || true)"
  out=""
  for p in $path_pids; do
    case " $match_pids " in
      *" $p "*) out="$out $p" ;;
    esac
  done
  printf '%s' "$out"
}

pids="$(current_pids)"
if [ -n "$pids" ]; then
  for p in $pids; do
    kill -TERM "$p" 2>/dev/null || true
  done
  sleep 0.3
  pids="$(current_pids)"
  for p in $pids; do
    kill -KILL "$p" 2>/dev/null || true
  done
  sleep 0.1
fi
exit 0
