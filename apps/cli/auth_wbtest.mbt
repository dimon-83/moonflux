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
