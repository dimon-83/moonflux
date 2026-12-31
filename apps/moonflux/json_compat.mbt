// Compatibility helper for the toolchain 2026-12 Json API: object member lookup.

///|
fn Json::value(self : Json, key : String) -> Json? {
  match self {
    Object(map) => map.get(key)
    _ => None
  }
}
