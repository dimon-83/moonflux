// SPDX-License-Identifier: Apache-2.0
// Whitebox tests for the alert-rule document. The E2E gate drives real
// pipelines; these pin the closed schema and the batch-count defaults.

///|
test "alert rule documents parse into the closed rule set" {
  let engine = match
    AlertEngine::parse(
      "{\"rules\":[{\"name\":\"many\",\"metric\":\"records_out\",\"op\":\">=\",\"threshold\":2},{\"name\":\"two\",\"metric\":\"dead_letters\",\"op\":\">\",\"threshold\":0,\"for_batches\":2,\"cooldown_batches\":3}]}",
    ) {
    Ok(engine) => engine
    Err(e) => abort("parse alert rules: \{e}")
  }
  assert_eq(engine.rules.length(), 2)
  assert_eq(engine.rules[0].name, "many")
  assert_eq(engine.rules[0].for_batches, 1)
  assert_eq(engine.rules[0].cooldown_batches, 0)
  assert_eq(engine.rules[1].name, "two")
  assert_eq(engine.rules[1].for_batches, 2)
  assert_eq(engine.rules[1].cooldown_batches, 3)
  assert_eq(engine.rules[1].pending, 0)
  assert_true(!engine.rules[1].firing)
}

///|
test "alert rules reject unknown names, duplicate rules and bad counts" {
  assert_true(
    AlertEngine::parse(
      "{\"rules\":[{\"name\":\"x\",\"metric\":\"no_such\",\"op\":\">\",\"threshold\":1}]}",
    )
    is Err(_),
  )
  assert_true(
    AlertEngine::parse(
      "{\"rules\":[{\"name\":\"x\",\"metric\":\"records_out\",\"op\":\">\",\"threshold\":1,\"window\":\"5m\"}]}",
    )
    is Err(_),
  )
  assert_true(
    AlertEngine::parse(
      "{\"rules\":[{\"name\":\"same\",\"metric\":\"records_out\",\"op\":\">\",\"threshold\":1},{\"name\":\"same\",\"metric\":\"records_in\",\"op\":\">\",\"threshold\":1}]}",
    )
    is Err(_),
  )
  assert_true(
    AlertEngine::parse(
      "{\"rules\":[{\"name\":\"x\",\"metric\":\"records_out\",\"op\":\">\",\"threshold\":1,\"for_batches\":0}]}",
    )
    is Err(_),
  )
  assert_true(
    AlertEngine::parse(
      "{\"rules\":[{\"name\":\"x\",\"metric\":\"records_out\",\"op\":\"=\",\"threshold\":1}]}",
    )
    is Err(_),
  )
}
