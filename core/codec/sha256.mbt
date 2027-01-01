// SPDX-License-Identifier: Apache-2.0
// SHA-256 (FIPS 180-4), a pure codec primitive. The MCP plan_id is a
// deterministic content hash ("the plan the human saw is the plan being
// applied"), so the hash must be stable across platforms and runs — the same
// reason core/result keeps its own SHA-1 hex helper.

///|
/// SHA-256 over `data`.
pub fn sha256(data : Bytes) -> Bytes {
  let mut h0 : UInt32 = 0x6A09E667U
  let mut h1 : UInt32 = 0xBB67AE85U
  let mut h2 : UInt32 = 0x3C6EF372U
  let mut h3 : UInt32 = 0xA54FF53AU
  let mut h4 : UInt32 = 0x510E527FU
  let mut h5 : UInt32 = 0x9B05688CU
  let mut h6 : UInt32 = 0x1F83D9ABU
  let mut h7 : UInt32 = 0x5BE0CD19U
  let msg_len = data.length()
  let padded_len = ((msg_len + 8) / 64 + 1) * 64
  let padded : FixedArray[Byte] = FixedArray::make(padded_len, b'\x00')
  for i in 0..<msg_len {
    padded[i] = data[i]
  }
  padded[msg_len] = b'\x80'
  let bit_len = msg_len.to_int64() * 8L
  for i in 0..<8 {
    let shift = (7 - i) * 8
    padded[padded_len - 8 + i] = ((bit_len >> shift) & 0xFFL).to_byte()
  }
  let w : FixedArray[UInt32] = FixedArray::make(64, 0U)
  let mut block = 0
  while block < padded_len {
    for i in 0..<16 {
      let base = block + i * 4
      w[i] = (padded[base].to_uint() << 24) |
        (padded[base + 1].to_uint() << 16) |
        (padded[base + 2].to_uint() << 8) |
        padded[base + 3].to_uint()
    }
    for i in 16..<64 {
      let x = w[i - 15]
      let s0 = rotr(x, 7) ^ rotr(x, 18) ^ (x >> 3)
      let y = w[i - 2]
      let s1 = rotr(y, 17) ^ rotr(y, 19) ^ (y >> 10)
      w[i] = (w[i - 16] + s0 + w[i - 7] + s1) & 0xFFFFFFFFU
    }
    let mut a = h0
    let mut b = h1
    let mut c = h2
    let mut d = h3
    let mut e = h4
    let mut f = h5
    let mut g = h6
    let mut h = h7
    for i in 0..<64 {
      let s1 = rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25)
      let ch = (e & f) ^ ((e ^ 0xFFFFFFFFU) & g)
      let temp1 = (h + s1 + ch + sha256_k[i] + w[i]) & 0xFFFFFFFFU
      let s0 = rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22)
      let maj = (a & b) ^ (a & c) ^ (b & c)
      let temp2 = (s0 + maj) & 0xFFFFFFFFU
      h = g
      g = f
      f = e
      e = (d + temp1) & 0xFFFFFFFFU
      d = c
      c = b
      b = a
      a = (temp1 + temp2) & 0xFFFFFFFFU
    }
    h0 = (h0 + a) & 0xFFFFFFFFU
    h1 = (h1 + b) & 0xFFFFFFFFU
    h2 = (h2 + c) & 0xFFFFFFFFU
    h3 = (h3 + d) & 0xFFFFFFFFU
    h4 = (h4 + e) & 0xFFFFFFFFU
    h5 = (h5 + f) & 0xFFFFFFFFU
    h6 = (h6 + g) & 0xFFFFFFFFU
    h7 = (h7 + h) & 0xFFFFFFFFU
    block += 64
  }
  let words = [h0, h1, h2, h3, h4, h5, h6, h7]
  let out : FixedArray[Byte] = FixedArray::make(32, b'\x00')
  for i in 0..<8 {
    out[i * 4] = ((words[i] >> 24) & 0xFFU).to_byte()
    out[i * 4 + 1] = ((words[i] >> 16) & 0xFFU).to_byte()
    out[i * 4 + 2] = ((words[i] >> 8) & 0xFFU).to_byte()
    out[i * 4 + 3] = (words[i] & 0xFFU).to_byte()
  }
  Bytes::from_array(out)
}

///|
/// Right-rotate a 32-bit word by `n` bits.
fn rotr(x : UInt32, n : Int32) -> UInt32 {
  ((x >> n) | (x << (32 - n))) & 0xFFFFFFFFU
}

///|
/// The SHA-256 round constants (FIPS 180-4 §4.2.2).
let sha256_k : FixedArray[UInt32] = [
  0x428A2F98U, 0x71374491U, 0xB5C0FBCFU, 0xE9B5DBA5U, 0x3956C25BU, 0x59F111F1U, 0x923F82A4U,
  0xAB1C5ED5U, 0xD807AA98U, 0x12835B01U, 0x243185BEU, 0x550C7DC3U, 0x72BE5D74U, 0x80DEB1FEU,
  0x9BDC06A7U, 0xC19BF174U, 0xE49B69C1U, 0xEFBE4786U, 0x0FC19DC6U, 0x240CA1CCU, 0x2DE92C6FU,
  0x4A7484AAU, 0x5CB0A9DCU, 0x76F988DAU, 0x983E5152U, 0xA831C66DU, 0xB00327C8U, 0xBF597FC7U,
  0xC6E00BF3U, 0xD5A79147U, 0x06CA6351U, 0x14292967U, 0x27B70A85U, 0x2E1B2138U, 0x4D2C6DFCU,
  0x53380D13U, 0x650A7354U, 0x766A0ABBU, 0x81C2C92EU, 0x92722C85U, 0xA2BFE8A1U, 0xA81A664BU,
  0xC24B8B70U, 0xC76C51A3U, 0xD192E819U, 0xD6990624U, 0xF40E3585U, 0x106AA070U, 0x19A4C116U,
  0x1E376C08U, 0x2748774CU, 0x34B0BCB5U, 0x391C0CB3U, 0x4ED8AA4AU, 0x5B9CCA4FU, 0x682E6FF3U,
  0x748F82EEU, 0x78A5636FU, 0x84C87814U, 0x8CC70208U, 0x90BEFFFAU, 0xA4506CEBU, 0xBEF9A3F7U,
  0xC67178F2U,
]
