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
