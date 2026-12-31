// SPDX-License-Identifier: Apache-2.0
// White-box tests for the auth.json priority field (the overload reserve).

///|
fn auth_priority_dir(tag : String) -> String {
  let dir = "/tmp/moonflux_auth_priority_fixture_\{tag}"
  let _ = @fs.remove_dir_all(dir)
  let _ = @fs.mkdirs(dir)
  dir
}

///|
test "credential priority parses high/normal, defaults to normal, and rejects typos" {
  let dir = auth_priority_dir("ok")
  let body = "{\"credentials\":[" +
    "{\"name\":\"hi\",\"token\":\"hi-secret-1234\",\"role\":\"root\",\"priority\":\"high\"}," +
    "{\"name\":\"lo\",\"token\":\"lo-secret-1234\",\"role\":\"root\",\"priority\":\"normal\"}," +
    "{\"name\":\"plain\",\"token\":\"plain-secret-123\",\"role\":\"root\"}" +
    "]}"
  let _ = @fs.write_file(
    "\{dir}/auth.json",
    @utf8.encode(body[0:body.length()]),
  )
  match AuthConfig::load_result(dir) {
    Ok(config) => {
      assert_eq(config.credentials.length(), 3)
      assert_true(config.credentials[0].high_priority)
      assert_eq(config.credentials[1].high_priority, false)
      assert_eq(config.credentials[2].high_priority, false)
    }
    Err(e) => abort("valid priorities were rejected: \{e}")
  }
  let bad = auth_priority_dir("bad")
  let bad_body = "{\"credentials\":[{\"name\":\"eve\",\"token\":\"eve-secret-1234\",\"role\":\"root\",\"priority\":\"urgent\"}]}"
  let _ = @fs.write_file(
    "\{bad}/auth.json",
    @utf8.encode(bad_body[0:bad_body.length()]),
  )
  match AuthConfig::load_result(bad) {
    Ok(_) => abort("an unknown priority was accepted")
    Err(e) => assert_true("\{e}".contains("priority must be"))
  }
  let not_string = auth_priority_dir("not-string")
  let not_string_body = "{\"credentials\":[{\"name\":\"eve\",\"token\":\"eve-secret-1234\",\"role\":\"root\",\"priority\":1}]}"
  let _ = @fs.write_file(
    "\{not_string}/auth.json",
    @utf8.encode(not_string_body[0:not_string_body.length()]),
  )
  match AuthConfig::load_result(not_string) {
    Ok(_) => abort("a non-string priority was accepted")
    Err(e) => assert_true("\{e}".contains("priority must be a string"))
  }
}

///|
test "tenant topic_prefix parses, inherits to its credentials, and rejects bad values" {
  let dir = auth_priority_dir("tenant-prefix")
  let body = "{\"tenants\":{\"acme\":{\"topic_prefix\":\"acme-\",\"max_rps\":5},\"beta\":{}}," +
    "\"credentials\":[" +
    "{\"name\":\"alice\",\"token\":\"alice-tenant-token\",\"role\":\"read-write\",\"tenant\":\"acme\"}," +
    "{\"name\":\"bob\",\"token\":\"bob-tenant-token\",\"role\":\"read-write\",\"tenant\":\"beta\"}" +
    "]}"
  let _ = @fs.write_file(
    "\{dir}/auth.json",
    @utf8.encode(body[0:body.length()]),
  )
  match AuthConfig::load_result(dir) {
    Ok(config) => {
      assert_eq(config.credentials.length(), 2)
      assert_eq(config.credentials[0].tenant_prefix, "acme-")
      assert_eq(config.credentials[0].max_rps, 5)
      assert_eq(config.credentials[1].tenant_prefix, "")
    }
    Err(e) => abort("a valid tenant topic_prefix was rejected: \{e}")
  }
  let bad = auth_priority_dir("tenant-prefix-slash")
  let bad_body = "{\"tenants\":{\"acme\":{\"topic_prefix\":\"acme/\"}},\"credentials\":[]}"
  let _ = @fs.write_file(
    "\{bad}/auth.json",
    @utf8.encode(bad_body[0:bad_body.length()]),
  )
  match AuthConfig::load_result(bad) {
    Ok(_) => abort("an invalid tenant topic_prefix was accepted")
    Err(e) =>
      assert_true(
        "\{e}".contains(
          "topic_prefix must be a non-empty valid topic-name prefix",
        ),
      )
  }
  let not_string = auth_priority_dir("tenant-prefix-nonstring")
  let ns_body = "{\"tenants\":{\"acme\":{\"topic_prefix\":1}},\"credentials\":[]}"
  let _ = @fs.write_file(
    "\{not_string}/auth.json",
    @utf8.encode(ns_body[0:ns_body.length()]),
  )
  match AuthConfig::load_result(not_string) {
    Ok(_) => abort("a non-string tenant topic_prefix was accepted")
    Err(e) => assert_true("\{e}".contains("topic_prefix must be a string"))
  }
  let empty = auth_priority_dir("tenant-prefix-empty")
  let empty_body = "{\"tenants\":{\"acme\":{\"topic_prefix\":\"\"}},\"credentials\":[]}"
  let _ = @fs.write_file(
    "\{empty}/auth.json",
    @utf8.encode(empty_body[0:empty_body.length()]),
  )
  match AuthConfig::load_result(empty) {
    Ok(_) => abort("an empty tenant topic_prefix was accepted")
    Err(e) =>
      assert_true(
        "\{e}".contains(
          "topic_prefix must be a non-empty valid topic-name prefix",
        ),
      )
  }
}

///|
test "tenant max_tasks parses into the task-cap table and requires run_prefix" {
  let dir = auth_priority_dir("max-tasks")
  let body = "{\"tenants\":{\"acme\":{\"run_prefix\":\"acme-\",\"max_tasks\":2},\"plain\":{\"run_prefix\":\"plain-\"}},\"credentials\":[]}"
  let _ = @fs.write_file(
    "\{dir}/auth.json",
    @utf8.encode(body[0:body.length()]),
  )
  match AuthConfig::load_result(dir) {
    Ok(config) => {
      assert_eq(config.tenant_task_caps.length(), 2)
      let mut acme_max = -1
      let mut plain_max = -1
      for cap in config.tenant_task_caps {
        if cap.0 == "acme" {
          acme_max = cap.2
          assert_eq(cap.1, "acme-")
        }
        if cap.0 == "plain" {
          plain_max = cap.2
        }
      }
      assert_eq(acme_max, 2)
      assert_eq(plain_max, 0)
    }
    Err(e) => abort("valid tenant max_tasks was rejected: \{e}")
  }
  let no_prefix = auth_priority_dir("max-tasks-no-prefix")
  let no_prefix_body = "{\"tenants\":{\"acme\":{\"max_tasks\":1}},\"credentials\":[]}"
  let _ = @fs.write_file(
    "\{no_prefix}/auth.json",
    @utf8.encode(no_prefix_body[0:no_prefix_body.length()]),
  )
  match AuthConfig::load_result(no_prefix) {
    Ok(_) => abort("max_tasks without a run_prefix was accepted")
    Err(e) =>
      assert_true("\{e}".contains("max_tasks requires a non-empty run_prefix"))
  }
  let negative = auth_priority_dir("max-tasks-negative")
  let negative_body = "{\"tenants\":{\"acme\":{\"run_prefix\":\"acme-\",\"max_tasks\":-1}},\"credentials\":[]}"
  let _ = @fs.write_file(
    "\{negative}/auth.json",
    @utf8.encode(negative_body[0:negative_body.length()]),
  )
  match AuthConfig::load_result(negative) {
    Ok(_) => abort("a negative max_tasks was accepted")
    Err(e) => assert_true("\{e}".contains("non-negative integer"))
  }
}

///|
test "tenant member_prefix parses, inherits to credentials, and rejects invalid values" {
  let dir = auth_priority_dir("member-prefix")
  let body = "{\"tenants\":{\"acme\":{\"group_prefix\":\"g-\",\"member_prefix\":\"acme-m-\"}},\"credentials\":[{\"name\":\"alice\",\"token\":\"alice-secret-1234\",\"role\":\"read-write\",\"tenant\":\"acme\"}]}"
  let _ = @fs.write_file(
    "\{dir}/auth.json",
    @utf8.encode(body[0:body.length()]),
  )
  match AuthConfig::load_result(dir) {
    Ok(config) => {
      assert_eq(config.credentials.length(), 1)
      assert_eq(config.credentials[0].member_prefix, "acme-m-")
      assert_eq(config.credentials[0].group_prefix, "g-")
    }
    Err(e) => abort("a valid tenant member_prefix was rejected: \{e}")
  }
  let empty = auth_priority_dir("member-prefix-empty")
  let empty_body = "{\"tenants\":{\"acme\":{\"member_prefix\":\"\"}},\"credentials\":[]}"
  let _ = @fs.write_file(
    "\{empty}/auth.json",
    @utf8.encode(empty_body[0:empty_body.length()]),
  )
  match AuthConfig::load_result(empty) {
    Ok(_) => abort("an empty member_prefix was accepted")
    Err(e) => assert_true(e.contains("member_prefix must not be empty"))
  }
  let not_string = auth_priority_dir("member-prefix-type")
  let not_string_body = "{\"tenants\":{\"acme\":{\"member_prefix\":1}},\"credentials\":[]}"
  let _ = @fs.write_file(
    "\{not_string}/auth.json",
    @utf8.encode(not_string_body[0:not_string_body.length()]),
  )
  match AuthConfig::load_result(not_string) {
    Ok(_) => abort("a non-string member_prefix was accepted")
    Err(e) => assert_true(e.contains("member_prefix must be a string"))
  }
}

///|
test "tenant max_topics parses with topic_prefix and requires one" {
  let dir = auth_priority_dir("max-topics")
  let body = "{\"tenants\":{\"acme\":{\"topic_prefix\":\"acme-\",\"max_topics\":2}},\"credentials\":[]}"
  let _ = @fs.write_file(
    "\{dir}/auth.json",
    @utf8.encode(body[0:body.length()]),
  )
  match AuthConfig::load_result(dir) {
    Ok(config) => {
      assert_eq(config.tenant_topic_caps.length(), 1)
      let (tenant, prefix, cap) = config.tenant_topic_caps[0]
      assert_eq(tenant, "acme")
      assert_eq(prefix, "acme-")
      assert_eq(cap, 2)
    }
    Err(e) => abort("valid tenant max_topics was rejected: \{e}")
  }
  let no_prefix = auth_priority_dir("max-topics-no-prefix")
  let no_prefix_body = "{\"tenants\":{\"acme\":{\"max_topics\":1}},\"credentials\":[]}"
  let _ = @fs.write_file(
    "\{no_prefix}/auth.json",
    @utf8.encode(no_prefix_body[0:no_prefix_body.length()]),
  )
  match AuthConfig::load_result(no_prefix) {
    Ok(_) => abort("max_topics without a topic_prefix was accepted")
    Err(e) =>
      assert_true(e.contains("max_topics requires a non-empty topic_prefix"))
  }
}

///|
test "tenant max_partitions parses with topic_prefix and requires one" {
  let dir = auth_priority_dir("max-partitions")
  let body = "{\"tenants\":{\"acme\":{\"topic_prefix\":\"acme-\",\"max_partitions\":3}},\"credentials\":[]}"
  let _ = @fs.write_file(
    "\{dir}/auth.json",
    @utf8.encode(body[0:body.length()]),
  )
  match AuthConfig::load_result(dir) {
    Ok(config) => {
      assert_eq(config.tenant_partition_caps.length(), 1)
      let (tenant, prefix, cap) = config.tenant_partition_caps[0]
      assert_eq(tenant, "acme")
      assert_eq(prefix, "acme-")
      assert_eq(cap, 3)
    }
    Err(e) => abort("valid tenant max_partitions was rejected: \{e}")
  }
  let no_prefix = auth_priority_dir("max-partitions-no-prefix")
  let no_prefix_body = "{\"tenants\":{\"acme\":{\"max_partitions\":1}},\"credentials\":[]}"
  let _ = @fs.write_file(
    "\{no_prefix}/auth.json",
    @utf8.encode(no_prefix_body[0:no_prefix_body.length()]),
  )
  match AuthConfig::load_result(no_prefix) {
    Ok(_) => abort("max_partitions without a topic_prefix was accepted")
    Err(e) =>
      assert_true(
        e.contains("max_partitions requires a non-empty topic_prefix"),
      )
  }
}
