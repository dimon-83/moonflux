// SPDX-License-Identifier: Apache-2.0
// White-box tests for the runner's signal boundary.
//
// A reaped child is recorded as pid -1. That sentinel is "no child", but if it
// reaches kill(2) it becomes kill(-1, SIGTERM): a broadcast to every process
// this user may signal. On 2026-12-29 p48's final leg did exactly that and
// took the desktop client's renderer down with it. The runner now checks
// `pid > 0` before signalling; these tests pin the second line of defence in
// the native shim with signal 0 (a permission probe that delivers no signal),
// so removing the guard is a test failure rather than another incident.

///|
test "the native signal/reap shims refuse non-positive pids" {
  assert_eq(cli_kill(0, 0), -1)
  assert_eq(cli_kill(-1, 0), -1)
  assert_eq(cli_reap(0), -1)
  assert_eq(cli_reap(-1), -1)
}
