// SPDX-License-Identifier: Apache-2.0
// SHA-1 (FIPS 180-1), a pure codec primitive. RFC 6455's handshake and
// other interoperability checksums need it; it is not a security boundary.

///|
/// SHA-1 over `data`.
pub fn sha1(data : Bytes) -> Bytes {
  let mut h0 : UInt32 = 0x67452301U
  let mut h1 : UInt32 = 0xEFCDAB89U
  let mut h2 : UInt32 = 0x98BADCFEU
  let mut h3 : UInt32 = 0x10325476U
  let mut h4 : UInt32 = 0xC3D2E1F0U
  // message + 0x80 + zero padding + 64-bit big-endian bit length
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
  let w : FixedArray[UInt32] = FixedArray::make(80, 0U)
  let mut block = 0
  while block < padded_len {
    for i in 0..<16 {
      let base = block + i * 4
      w[i] = (padded[base].to_uint() << 24) |
        (padded[base + 1].to_uint() << 16) |
        (padded[base + 2].to_uint() << 8) |
        padded[base + 3].to_uint()
    }
    for i in 16..<80 {
      let word = w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]
      w[i] = ((word << 1) | (word >> 31)) & 0xFFFFFFFFU
    }
    let mut a = h0
    let mut b = h1
    let mut c = h2
    let mut d = h3
    let mut e = h4
    for i in 0..<80 {
      let (f, k) = if i < 20 {
        ((b & c) | ((b ^ 0xFFFFFFFFU) & d), 0x5A827999U)
      } else if i < 40 {
        (b ^ c ^ d, 0x6ED9EBA1U)
      } else if i < 60 {
        ((b & c) | (b & d) | (c & d), 0x8F1BBCDCU)
      } else {
        (b ^ c ^ d, 0xCA62C1D6U)
      }
      let rotated = ((a << 5) | (a >> 27)) & 0xFFFFFFFFU
      let temp = (rotated + f + e + k + w[i]) & 0xFFFFFFFFU
      e = d
      d = c
      c = ((b << 30) | (b >> 2)) & 0xFFFFFFFFU
      b = a
      a = temp
    }
    h0 = (h0 + a) & 0xFFFFFFFFU
    h1 = (h1 + b) & 0xFFFFFFFFU
    h2 = (h2 + c) & 0xFFFFFFFFU
    h3 = (h3 + d) & 0xFFFFFFFFU
    h4 = (h4 + e) & 0xFFFFFFFFU
    block += 64
  }
  let out : FixedArray[Byte] = FixedArray::make(20, b'\x00')
  let words = [h0, h1, h2, h3, h4]
  for i in 0..<5 {
    out[i * 4] = ((words[i] >> 24) & 0xFFU).to_byte()
    out[i * 4 + 1] = ((words[i] >> 16) & 0xFFU).to_byte()
    out[i * 4 + 2] = ((words[i] >> 8) & 0xFFU).to_byte()
    out[i * 4 + 3] = (words[i] & 0xFFU).to_byte()
  }
  Bytes::from_array(out)
}

///|
/// Standard Base64 (RFC 4648) with padding.
pub fn base64_encode(data : Bytes) -> String {
  let sb = StringBuilder::new()
  let mut i = 0
  let n = data.length()
  while i < n {
    let b0 = data[i].to_uint()
    let b1 = if i + 1 < n { data[i + 1].to_uint() } else { 0U }
    let b2 = if i + 2 < n { data[i + 2].to_uint() } else { 0U }
    let triple = (b0 << 16) | (b1 << 8) | b2
    sb.write_char(base64_char(((triple >> 18) & 0x3FU).to_int()))
    sb.write_char(base64_char(((triple >> 12) & 0x3FU).to_int()))
    if i + 1 < n {
      sb.write_char(base64_char(((triple >> 6) & 0x3FU).to_int()))
    } else {
      sb.write_char('=')
    }
    if i + 2 < n {
      sb.write_char(base64_char((triple & 0x3FU).to_int()))
    } else {
      sb.write_char('=')
    }
    i += 3
  }
  sb.to_string()
}

///|
/// The Base64 alphabet by index, as a code point.
fn base64_char(index : Int32) -> Char {
  if index < 26 {
    (index + 65).unsafe_to_char() // 'A'..
  } else if index < 52 {
    (index - 26 + 97).unsafe_to_char() // 'a'..
  } else if index < 62 {
    (index - 52 + 48).unsafe_to_char() // '0'..
  } else if index == 62 {
    (43).unsafe_to_char() // '+'
  } else {
    (47).unsafe_to_char() // '/'
  }
}
