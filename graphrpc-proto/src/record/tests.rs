use std::format;
use std::string::ToString;
use std::vec;
use std::vec::Vec;

use crate::frame::{MAX_BODY, MAX_NUMBER, Number, Side};

use super::{
  AwayWords, BlobPlace, Code, Failure, GoesAgain, Head, Hello, Hole, List, Method, Path,
  RecordError, Root, Step, Takes, What, WriteError, read_end,
};

fn hex(s: &str) -> Vec<u8> {
  let clean: Vec<u8> = s.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
  assert_eq!(clean.len() % 2, 0, "odd hex length in {s:?}");
  let mut out = Vec::with_capacity(clean.len() / 2);
  for &[hi_b, lo_b] in clean.as_chunks::<2>().0 {
    let hi = hex_nibble(hi_b);
    let lo = hex_nibble(lo_b);
    out.push((hi << 4) | lo);
  }
  out
}

fn hex_nibble(b: u8) -> u8 {
  match b {
    b'0'..=b'9' => b - b'0',
    b'a'..=b'f' => b - b'a' + 10,
    b'A'..=b'F' => b - b'A' + 10,
    _ => panic!("invalid hex byte: {b}"),
  }
}

fn encode_varint(mut v: u64) -> Vec<u8> {
  let mut out = Vec::new();
  loop {
    let b = (v & 0x7f) as u8;
    v >>= 7;
    if v == 0 {
      out.push(b);
      return out;
    }
    out.push(b | 0x80);
  }
}

fn encode_tag_varint(tag: u32, raw_value: &[u8]) -> Vec<u8> {
  let mut out = encode_varint((tag as u64) << 3);
  out.extend_from_slice(raw_value);
  out
}

fn unknown(word: u32, step: Option<u32>, hole: Option<u32>) -> RecordError {
  RecordError::UnknownWord { word, step, hole }
}

#[test]
fn rows_of_records() {
  // HEAD rows
  assert!(Head::read(&hex("0804")).is_ok());
  assert!(Head::read(&hex("0804 10b0ea01")).is_ok());
  assert_eq!(Head::read(&hex("0004")), Err(RecordError::Protocol));
  assert_eq!(Head::read(&hex("0904")), Err(RecordError::Protocol));
  assert_eq!(Head::read(&hex("0a0104")), Err(RecordError::Protocol));
  assert_eq!(
    Head::read(&hex("10b0ea01 0804")),
    Err(RecordError::Protocol)
  );
  assert_eq!(Head::read(&hex("0804 0804")), Err(RecordError::Protocol));
  assert_eq!(Head::read(&hex("0804 1800")), Err(RecordError::Protocol));
  assert_eq!(Head::read(&hex("0804 1802")), Err(RecordError::Protocol));
  assert_eq!(Head::read(&hex("0804 10")), Err(RecordError::Protocol));
  assert_eq!(
    Head::read(&hex("0804 3205 6162")),
    Err(RecordError::Protocol)
  );
  assert_eq!(
    Head::read(&hex("08ffffffff0f")).unwrap().what,
    What::Method(Method::from_raw(u32::MAX))
  );
  assert_eq!(Head::read(&hex("088080808010")), Err(RecordError::Protocol));
  assert_eq!(
    Head::read(&hex("0804 10ffffffffffffffffff01"))
      .unwrap()
      .left,
    Some(u64::MAX)
  );
  assert_eq!(
    Head::read(&hex("40ffffffffffffffff3f")).unwrap().what,
    What::Blob(BlobPlace {
      of: Number::new(MAX_NUMBER).unwrap(),
      item: 0,
      place: 0,
    })
  );
  assert_eq!(
    Head::read(&hex("40808080808080808040")),
    Err(RecordError::Protocol)
  );
  assert_eq!(Head::read(&hex("0804 108000")), Err(RecordError::Protocol));
  assert_eq!(Head::read(&hex("0804 6001")), Err(unknown(12, None, None)));
  assert_eq!(
    Head::read(&hex("0804 6001 a20100")),
    Err(unknown(12, None, None))
  );
  assert_eq!(
    Head::read(&hex("0804 6001 6001")),
    Err(unknown(12, None, None))
  );
  assert_eq!(
    Head::read(&hex("0804 6001 0804")),
    Err(RecordError::Protocol)
  );
  assert!(Head::read(&hex("0804 880401")).is_ok());

  let bad_trace_raw = hex("0804 8204 0100");
  let bad_trace_head = Head::read(&bad_trace_raw).unwrap();
  assert_eq!(bad_trace_head.trace, Some(&[0x00u8][..]));
  assert_eq!(bad_trace_head.trace(), None);

  // FAIL rows
  let fail_raw = hex("080b 1001 18c801");
  let fail = Failure::read(&fail_raw).unwrap();
  assert_eq!(fail.code, Code::BUSY);
  assert!(fail.not_begun);
  assert_eq!(fail.after, Some(200));
  assert!(Failure::read(&hex("080b 6001")).is_ok());
  assert_eq!(Failure::read(&hex("080b 1000")), Err(RecordError::Protocol));
  assert_eq!(Failure::read(&hex("1001")), Err(RecordError::Protocol));
  assert_eq!(Failure::read(&hex("0800")), Err(RecordError::Protocol));

  // AWAY rows
  let away1_raw = hex("18c801");
  let away1 = AwayWords::read(&away1_raw);
  assert_eq!(away1.after, Some(200));
  let away2_raw = hex("18c801 0004");
  let away2 = AwayWords::read(&away2_raw);
  assert_eq!(away2.after, Some(200));
  let away3_bytes = hex("5a0767726f746f2f31 5a066a736f6e2f31");
  let away3 = AwayWords::read(&away3_bytes);
  assert_eq!(
    away3.flavors.iter().collect::<Vec<_>>(),
    vec![b"groto/1".as_slice(), b"json/1".as_slice()]
  );

  // END rows
  assert_eq!(read_end(&[]), Ok(()));
  assert_eq!(read_end(&hex("0801")), Ok(()));
  assert_eq!(read_end(&hex("08")), Err(RecordError::Protocol));

  // HELLO rows (prefixed with version 01, Side::Client)
  assert!(Hello::read(&hex("01 0a0767726f746f2f31 108002"), Side::Client).is_ok());
  let hello_can_raw = hex("01 0a0767726f746f2f31 50ffffffffffffffffff01");
  let hello_can = Hello::read(&hello_can_raw, Side::Client).unwrap();
  assert_eq!(hello_can.can, Some(u64::MAX));
  assert_eq!(
    Hello::read(&hex("01 0a0767726f746f2f31 188080808010"), Side::Client),
    Err(RecordError::Protocol)
  );
  assert_eq!(
    Hello::read(&hex("01 0a0767726f746f2f31 6a00"), Side::Client),
    Err(unknown(13, None, None))
  );
}

#[test]
fn rows_of_heads() {
  assert_eq!(Head::read(&[]), Err(RecordError::Protocol));

  let with_num_raw = hex("0804 3802");
  let with_num = Head::read(&with_num_raw).unwrap();
  assert_eq!(with_num.number, Some(Number::new(2).unwrap()));

  assert_eq!(Head::read(&hex("0804 4002")), Err(RecordError::Protocol));

  let blob0_raw = hex("4002");
  let blob0 = Head::read(&blob0_raw).unwrap();
  assert_eq!(
    blob0.what,
    What::Blob(BlobPlace {
      of: Number::new(2).unwrap(),
      item: 0,
      place: 0,
    })
  );

  // Explicit `place = 0` is still read, and writes back without the redundant zero word.
  let blob0_explicit_raw = hex("4002 5000");
  let blob0_explicit = Head::read(&blob0_explicit_raw).unwrap();
  assert_eq!(blob0_explicit, blob0);
  let mut blob0_out = [0u8; 8];
  assert_eq!(blob0_explicit.write(&mut blob0_out), Ok(2));
  assert_eq!(&blob0_out[..2], blob0_raw.as_slice());

  // Exact MAX_BODY blob head without `place` (tag 8 + tag 64 of 16,378 zeros) reads and writes
  // back within MAX_BODY (written length <= read length).
  let mut max_blob_raw = hex("40 01 82 04 fa 7f");
  max_blob_raw.resize(MAX_BODY as usize, 0);
  assert_eq!(max_blob_raw.len(), MAX_BODY as usize);
  let max_blob = Head::read(&max_blob_raw).unwrap();
  assert_eq!(
    max_blob.what,
    What::Blob(BlobPlace {
      of: Number::new(1).unwrap(),
      item: 0,
      place: 0,
    })
  );
  assert!(max_blob.encoded_len() <= MAX_BODY as usize);
  let mut max_blob_out = vec![0u8; MAX_BODY as usize];
  let written = max_blob.write(&mut max_blob_out).unwrap();
  assert!(written <= MAX_BODY as usize);
  assert_eq!(written, max_blob_raw.len());
  assert_eq!(max_blob_out[..written], max_blob_raw[..]);

  let blob31_raw = hex("4002 4803 5001");
  let blob31 = Head::read(&blob31_raw).unwrap();
  assert_eq!(
    blob31.what,
    What::Blob(BlobPlace {
      of: Number::new(2).unwrap(),
      item: 3,
      place: 1,
    })
  );

  assert_eq!(Head::read(&hex("1064 4002")), Err(RecordError::Protocol));

  let mut blob_trace = hex("4002 820419");
  blob_trace.extend_from_slice(&[0u8; 25]);
  let parsed_blob_trace = Head::read(&blob_trace).unwrap();
  assert_eq!(parsed_blob_trace.trace(), Some(&[0u8; 25]));

  assert_eq!(Head::read(&hex("0804 4800")), Err(RecordError::Protocol));
  assert!(Head::read(&hex("0809 2801")).is_ok());
  assert_eq!(
    Head::read(&hex("0805 1801 2801")),
    Err(RecordError::Protocol)
  );
  assert!(Head::read(&hex("10b0ea01 5a02 080d")).is_ok());
  assert_eq!(
    Head::read(&hex("1801 5a02 080d")),
    Err(RecordError::Protocol)
  );
  assert_eq!(Head::read(&hex("5a00")), Err(RecordError::Protocol));
  assert!(Head::read(&hex("5a0c 0811 1a08 0a0101 1000 1a0101")).is_ok());
  assert_eq!(
    Head::read(&hex("5a09 0811 1a05 0a0101 1000")),
    Err(RecordError::Protocol)
  );
  assert_eq!(
    Head::read(&hex("5a04 080d 2001")),
    Err(unknown(4, Some(0), None))
  );
  assert_eq!(
    Head::read(&hex("5a02 080d 5a0e 0811 1a0a 0a0101 1000 1a0101 2001")),
    Err(unknown(4, Some(1), Some(0)))
  );
  assert_eq!(
    Head::read(&hex("5a02 2001")),
    Err(unknown(4, Some(0), None))
  );
  assert_eq!(
    Head::read(&hex("1801 5a04 080d 2001")),
    Err(unknown(4, Some(0), None))
  );
  assert_eq!(
    Head::read(&hex("5a04 080d 2001 6001")),
    Err(unknown(12, None, None))
  );
  assert_eq!(Head::read(&hex("5a01 08 6001")), Err(RecordError::Protocol));
  assert_eq!(
    Head::read(&hex("5a0b 0811 1a07 0a00 1000 1a0101")),
    Err(RecordError::Protocol)
  );
  assert!(Head::read(&hex("5a0b 0811 1a07 0a0101 1000 1a00")).is_ok());
  assert_eq!(
    Head::read(&hex("5a0c 0811 1a08 0a0100 1000 1a0101")),
    Err(RecordError::Protocol)
  );
  assert_eq!(
    Head::read(&hex("0804 3800")).unwrap().number,
    Some(Number::CONNECTION)
  );
  assert_eq!(
    Head::read(&hex("4000")).unwrap().what,
    What::Blob(BlobPlace {
      of: Number::CONNECTION,
      item: 0,
      place: 0,
    })
  );
  assert_eq!(Head::read(&hex("6001")), Err(unknown(12, None, None)));

  // Step::read leaves `step` empty when reporting an unknown word inside a step or hole.
  assert_eq!(Step::read(&hex("080d 2001")), Err(unknown(4, None, None)));
  assert_eq!(
    Step::read(&hex("0811 1a0a 0a0101 1000 1a0101 2001")),
    Err(unknown(4, None, Some(0)))
  );
}

#[test]
fn rows_of_hello() {
  #[derive(Clone, Copy)]
  enum Expect {
    Ok,
    Protocol,
    Version(u32),
  }

  let rows: [(&str, Expect, Expect); 16] = [
    ("01 0a0767726f746f2f31", Expect::Ok, Expect::Ok),
    ("01", Expect::Ok, Expect::Protocol),
    ("", Expect::Protocol, Expect::Protocol),
    ("02", Expect::Version(2), Expect::Version(2)),
    ("02 ffff", Expect::Version(2), Expect::Version(2)),
    ("8100", Expect::Protocol, Expect::Protocol),
    (
      "01 0a0767726f746f2f31 0a066a736f6e2f31",
      Expect::Protocol,
      Expect::Ok,
    ),
    ("01 0a0767726f746f2f31 1000", Expect::Ok, Expect::Protocol),
    ("01 0a0767726f746f2f31 100f", Expect::Ok, Expect::Protocol),
    (
      "01 0a0767726f746f2f31 18ffff03",
      Expect::Protocol,
      Expect::Protocol,
    ),
    ("01 0a0767726f746f2f31 18808004", Expect::Ok, Expect::Ok),
    (
      "01 0a0767726f746f2f31 38808040",
      Expect::Protocol,
      Expect::Ok,
    ),
    ("01 0a0767726f746f2f31 480a", Expect::Ok, Expect::Protocol),
    ("01 0a0767726f746f2f31 5a0161", Expect::Ok, Expect::Protocol),
    ("01 0a0767726f746f2f31 603c", Expect::Protocol, Expect::Ok),
    ("01 0a0767726f746f2f31 820401ff", Expect::Ok, Expect::Ok),
  ];

  for (raw_hex, expect_client, expect_server) in rows {
    let bytes = hex(raw_hex);
    for (side, expect) in [(Side::Client, expect_client), (Side::Server, expect_server)] {
      let res = Hello::read(&bytes, side);
      match expect {
        Expect::Ok => {
          let hello = res.unwrap_or_else(|e| panic!("{raw_hex} ({side:?}) expected Ok, got {e:?}"));
          if raw_hex.ends_with("820401ff") {
            assert_eq!(hello.fingerprint(), None);
          }
        }
        Expect::Protocol => assert_eq!(
          res,
          Err(RecordError::Protocol),
          "{raw_hex} ({side:?}) expected Protocol"
        ),
        Expect::Version(v) => assert_eq!(
          res,
          Err(RecordError::Version(v)),
          "{raw_hex} ({side:?}) expected Version({v})"
        ),
      }
    }
  }
}

enum Exchange {
  Hello(Side, Vec<u8>),
  Head(Vec<u8>),
  Fail(Vec<u8>),
  Away(Vec<u8>),
}

fn exchange_bodies() -> Vec<Exchange> {
  vec![
    Exchange::Hello(
      Side::Client,
      hex(
        "01 0a 07 67 72 6f 74 6f 2f 31 10 80 02 18 80 80 10 20 80 80 80 02 28 80 80 10 30 80 80 80 08 40 40 48 80 08 50 01 5a 05 74 30 6b 33 6e",
      ),
    ),
    Exchange::Hello(
      Side::Server,
      hex(
        "01 0a 07 67 72 6f 74 6f 2f 31 0a 06 6a 73 6f 6e 2f 31 10 80 02 18 80 80 10 20 80 80 80 02 28 80 80 10 30 80 80 80 08 38 80 80 40 40 40 50 01 82 04 08 5d 3a 91 c0 7b e2 f4 16",
      ),
    ),
    Exchange::Hello(
      Side::Client,
      hex(
        "01 0a 07 67 72 6f 74 6f 2f 31 18 80 80 10 20 80 80 80 02 30 80 80 80 08 48 80 08 5a 05 74 30 6b 33 6e",
      ),
    ),
    Exchange::Hello(
      Side::Server,
      hex(
        "01 0a 07 67 72 6f 74 6f 2f 31 0a 06 6a 73 6f 6e 2f 31 10 80 02 18 80 80 10 20 80 80 80 02 30 80 80 80 08 38 80 80 40 60 90 1c 82 04 08 5d 3a 91 c0 7b e2 f4 16",
      ),
    ),
    Exchange::Head(hex("08 04 10 b0 ea 01")),
    Exchange::Head(hex("08 04 10 b0 ea 01 38 02")),
    Exchange::Head(hex("08 0c")),
    Exchange::Head(hex("08 06")),
    Exchange::Head(hex("08 07")),
    Exchange::Head(hex("40 02")),
    Exchange::Head(hex("08 05 10 de e8 01")),
    Exchange::Head(hex("08 04 10 b0 ea 01 18 01")),
    Exchange::Head(hex("08 09 28 01")),
    Exchange::Head(hex(
      "10 b0 ea 01 5a 04 08 0d 10 01 5a 0c 08 11 1a 08 0a 01 01 10 00 1a 01 01",
    )),
    Exchange::Fail(hex("08 0f")),
    Exchange::Fail(hex("08 0d")),
    Exchange::Fail(hex("08 0b 10 01 18 c8 01")),
    Exchange::Fail(hex("08 04 10 01 22 01 20")),
    Exchange::Fail(hex("08 05 10 01 2a 01 02")),
    Exchange::Fail(hex("08 13 38 01 40 00")),
    Exchange::Fail(hex("08 07 10 01 30 05")),
    Exchange::Fail(hex("08 07 10 01 30 04 38 01 40 00")),
    Exchange::Away(hex("18 88 27")),
    Exchange::Away(hex("30 0d")),
    Exchange::Away(vec![]),
  ]
}

fn assert_hello_exchange(side: Side, bytes: &[u8], expected: Hello<'_>) {
  let parsed = Hello::read(bytes, side).unwrap();
  assert_eq!(parsed, expected);
  assert_eq!(expected.encoded_len(), bytes.len());
  let mut out = vec![0u8; bytes.len()];
  assert_eq!(expected.write(side, &mut out), Ok(bytes.len()));
  assert_eq!(out.as_slice(), bytes);
}

fn assert_head_exchange(bytes: &[u8], expected: Head<'_>) {
  let parsed = Head::read(bytes).unwrap();
  assert_eq!(parsed, expected);
  assert_eq!(expected.encoded_len(), bytes.len());
  let mut out = vec![0u8; bytes.len()];
  assert_eq!(expected.write(&mut out), Ok(bytes.len()));
  assert_eq!(out.as_slice(), bytes);
}

fn assert_fail_exchange(bytes: &[u8], expected: Failure<'_>) {
  let parsed = Failure::read(bytes).unwrap();
  assert_eq!(parsed, expected);
  assert_eq!(expected.encoded_len(), bytes.len());
  let mut out = vec![0u8; bytes.len()];
  assert_eq!(expected.write(&mut out), Ok(bytes.len()));
  assert_eq!(out.as_slice(), bytes);
}

fn assert_away_exchange(bytes: &[u8], expected: AwayWords<'_>) {
  let parsed = AwayWords::read(bytes);
  assert_eq!(parsed, expected);
  assert_eq!(expected.encoded_len(), bytes.len());
  let mut out = vec![0u8; bytes.len()];
  assert_eq!(expected.write(&mut out), Ok(bytes.len()));
  assert_eq!(out.as_slice(), bytes);
}

#[test]
fn bodies_of_the_exchanges() {
  let groto_only = [b"groto/1".as_slice()];
  let both_flavors = [b"groto/1".as_slice(), b"json/1".as_slice()];
  let schema = hex("5d 3a 91 c0 7b e2 f4 16");

  // 1-4: HELLO
  assert_hello_exchange(
    Side::Client,
    &hex(
      "01 0a 07 67 72 6f 74 6f 2f 31 10 80 02 18 80 80 10 20 80 80 80 02 28 80 80 10 30 80 80 80 08 40 40 48 80 08 50 01 5a 05 74 30 6b 33 6e",
    ),
    Hello {
      flavors: List::of(&groto_only),
      calls: Some(256),
      room: Some(262_144),
      room_of_all: Some(4_194_304),
      room_of_blob: Some(262_144),
      item: Some(16_777_216),
      request: None,
      blobs: Some(64),
      topics: Some(1_024),
      can: Some(1),
      who: Some(b"t0k3n"),
      until: None,
      schema: None,
    },
  );

  let srv_hello = Hello {
    flavors: List::of(&both_flavors),
    calls: Some(256),
    room: Some(262_144),
    room_of_all: Some(4_194_304),
    room_of_blob: Some(262_144),
    item: Some(16_777_216),
    request: Some(1_048_576),
    blobs: Some(64),
    topics: None,
    can: Some(1),
    who: None,
    until: None,
    schema: Some(&schema),
  };
  assert_eq!(srv_hello.fingerprint(), Some(schema.as_slice()));
  assert_hello_exchange(
    Side::Server,
    &hex(
      "01 0a 07 67 72 6f 74 6f 2f 31 0a 06 6a 73 6f 6e 2f 31 10 80 02 18 80 80 10 20 80 80 80 02 28 80 80 10 30 80 80 80 08 38 80 80 40 40 40 50 01 82 04 08 5d 3a 91 c0 7b e2 f4 16",
    ),
    srv_hello,
  );

  assert_hello_exchange(
    Side::Client,
    &hex(
      "01 0a 07 67 72 6f 74 6f 2f 31 18 80 80 10 20 80 80 80 02 30 80 80 80 08 48 80 08 5a 05 74 30 6b 33 6e",
    ),
    Hello {
      flavors: List::of(&groto_only),
      calls: None,
      room: Some(262_144),
      room_of_all: Some(4_194_304),
      room_of_blob: None,
      item: Some(16_777_216),
      request: None,
      blobs: None,
      topics: Some(1_024),
      can: None,
      who: Some(b"t0k3n"),
      until: None,
      schema: None,
    },
  );

  assert_hello_exchange(
    Side::Server,
    &hex(
      "01 0a 07 67 72 6f 74 6f 2f 31 0a 06 6a 73 6f 6e 2f 31 10 80 02 18 80 80 10 20 80 80 80 02 30 80 80 80 08 38 80 80 40 60 90 1c 82 04 08 5d 3a 91 c0 7b e2 f4 16",
    ),
    Hello {
      flavors: List::of(&both_flavors),
      calls: Some(256),
      room: Some(262_144),
      room_of_all: Some(4_194_304),
      room_of_blob: None,
      item: Some(16_777_216),
      request: Some(1_048_576),
      blobs: None,
      topics: None,
      can: None,
      who: None,
      until: Some(3_600),
      schema: Some(&schema),
    },
  );

  // 5-14: HEAD
  let q1 = Method::new(1, Root::Query).unwrap();
  let q3 = Method::new(3, Root::Query).unwrap();
  let m1 = Method::new(1, Root::Mutation).unwrap();
  let m2 = Method::new(2, Root::Mutation).unwrap();
  let m3 = Method::new(3, Root::Mutation).unwrap();
  let m4 = Method::new(4, Root::Mutation).unwrap();
  let s1 = Method::new(1, Root::Subscription).unwrap();
  let p1 = Method::new(1, Root::Push).unwrap();
  assert_eq!(Method::new(0, Root::Query), None);
  assert_eq!(Method::new(1 << 29, Root::Query), None);
  assert_eq!(q1.tag(), 1);
  assert_eq!(q1.root(), Root::Query);

  assert_head_exchange(
    &hex("08 04 10 b0 ea 01"),
    Head {
      left: Some(30_000),
      ..Head::of(q1)
    },
  );

  assert_head_exchange(
    &hex("08 04 10 b0 ea 01 38 02"),
    Head {
      left: Some(30_000),
      number: Some(Number::new(2).unwrap()),
      ..Head::of(q1)
    },
  );

  // Row of `number` with a 25-octet W3C trace so encoded_len and write agree on `trace`.
  let trace = [0x11u8; 25];
  let mut num_with_trace_bytes = hex("08 04 10 b0 ea 01 38 02 82 04 19");
  num_with_trace_bytes.extend_from_slice(&trace);
  let num_with_trace = Head {
    left: Some(30_000),
    number: Some(Number::new(2).unwrap()),
    trace: Some(&trace),
    ..Head::of(q1)
  };
  assert_eq!(num_with_trace.trace(), Some(&trace));
  assert_head_exchange(&num_with_trace_bytes, num_with_trace);

  assert_head_exchange(&hex("08 0c"), Head::of(q3));
  assert_head_exchange(&hex("08 06"), Head::of(s1));
  assert_head_exchange(&hex("08 07"), Head::of(p1));

  assert_head_exchange(
    &hex("40 02"),
    Head {
      what: What::Blob(BlobPlace {
        of: Number::new(2).unwrap(),
        item: 0,
        place: 0,
      }),
      ..Head::of(q1)
    },
  );

  assert_head_exchange(
    &hex("08 05 10 de e8 01"),
    Head {
      left: Some(29_790),
      ..Head::of(m1)
    },
  );

  assert_head_exchange(
    &hex("08 04 10 b0 ea 01 18 01"),
    Head {
      left: Some(30_000),
      lenient: true,
      ..Head::of(q1)
    },
  );

  assert_head_exchange(
    &hex("08 09 28 01"),
    Head {
      one_way: true,
      ..Head::of(m2)
    },
  );

  // Chain: Step(m3, silent) + Step(m4, Hole(into=[1], step=0, from=[1]))
  let path1 = Path::read(&[1]).unwrap();
  assert_eq!(path1.iter().collect::<Vec<_>>(), vec![1]);
  let hole = Hole {
    into: path1,
    step: 0,
    from: path1,
  };
  let mut hole_buf = [0u8; 16];
  let hole_len = hole.write(&mut hole_buf).unwrap();
  let hole_slice = [&hole_buf[..hole_len]];

  let step0 = Step {
    method: m3,
    silent: true,
    holes: List::default(),
  };
  let step1 = Step {
    method: m4,
    silent: false,
    holes: List::of(&hole_slice),
  };
  let mut s0_buf = [0u8; 16];
  let s0_len = step0.write(&mut s0_buf).unwrap();
  let mut s1_buf = [0u8; 32];
  let s1_len = step1.write(&mut s1_buf).unwrap();
  let step_slices = [&s0_buf[..s0_len], &s1_buf[..s1_len]];

  let chain_head = Head {
    what: What::Chain(List::of(&step_slices)),
    left: Some(30_000),
    lenient: false,
    bare: false,
    one_way: false,
    for_whom: None,
    number: None,
    trace: None,
  };
  let chain_bytes = hex("10 b0 ea 01 5a 04 08 0d 10 01 5a 0c 08 11 1a 08 0a 01 01 10 00 1a 01 01");
  assert_head_exchange(&chain_bytes, chain_head);
  let parsed_chain = Head::read(&chain_bytes).unwrap();
  let What::Chain(steps) = parsed_chain.what else {
    panic!("expected chain");
  };
  let parsed_steps: Vec<Step<'_>> = steps.iter().map(|b| Step::read(b).unwrap()).collect();
  assert_eq!(parsed_steps, vec![step0, step1]);
  let parsed_holes: Vec<Hole<'_>> = parsed_steps[1]
    .holes
    .iter()
    .map(|b| Hole::read(b).unwrap())
    .collect();
  assert_eq!(parsed_holes, vec![hole]);

  // 15-22: FAIL
  assert_fail_exchange(&hex("08 0f"), Failure::new(Code::TIME));
  assert_fail_exchange(&hex("08 0d"), Failure::new(Code::EXHAUSTED));
  assert_fail_exchange(
    &hex("08 0b 10 01 18 c8 01"),
    Failure {
      not_begun: true,
      after: Some(200),
      ..Failure::new(Code::BUSY)
    },
  );
  assert_fail_exchange(
    &hex("08 04 10 01 22 01 20"),
    Failure {
      not_begun: true,
      field: Some(&[0x20]),
      ..Failure::new(Code::UNKNOWN_FIELD)
    },
  );
  assert_fail_exchange(
    &hex("08 05 10 01 2a 01 02"),
    Failure {
      not_begun: true,
      member: Some(&[0x02]),
      ..Failure::new(Code::UNKNOWN_ARGUMENT)
    },
  );
  assert_fail_exchange(
    &hex("08 13 38 01 40 00"),
    Failure {
      step: Some(1),
      hole: Some(0),
      ..Failure::new(Code::HOLE)
    },
  );
  assert_fail_exchange(
    &hex("08 07 10 01 30 05"),
    Failure {
      not_begun: true,
      word: Some(5),
      ..Failure::new(Code::UNKNOWN_WORD)
    },
  );
  assert_fail_exchange(
    &hex("08 07 10 01 30 04 38 01 40 00"),
    Failure {
      not_begun: true,
      word: Some(4),
      step: Some(1),
      hole: Some(0),
      ..Failure::new(Code::UNKNOWN_WORD)
    },
  );

  // 23-25: AWAY
  assert_away_exchange(
    &hex("18 88 27"),
    AwayWords {
      after: Some(5_000),
      ..AwayWords::default()
    },
  );
  assert_away_exchange(
    &hex("30 0d"),
    AwayWords {
      word: Some(13),
      ..AwayWords::default()
    },
  );
  assert_away_exchange(&[], AwayWords::default());
}

#[test]
fn every_cut_is_read_or_protocol() {
  for ex in exchange_bodies() {
    match ex {
      Exchange::Hello(side, bytes) => {
        for cut in 0..bytes.len() {
          match Hello::read(&bytes[..cut], side) {
            Ok(_) | Err(RecordError::Protocol) => {}
            Err(other) => panic!("unexpected error on HELLO cut {cut}: {other:?}"),
          }
        }
      }
      Exchange::Head(bytes) => {
        for cut in 0..bytes.len() {
          match Head::read(&bytes[..cut]) {
            Ok(_) | Err(RecordError::Protocol) => {}
            Err(other) => panic!("unexpected error on HEAD cut {cut}: {other:?}"),
          }
        }
      }
      Exchange::Fail(bytes) => {
        for cut in 0..bytes.len() {
          match Failure::read(&bytes[..cut]) {
            Ok(_) | Err(RecordError::Protocol) => {}
            Err(other) => panic!("unexpected error on FAIL cut {cut}: {other:?}"),
          }
        }
      }
      Exchange::Away(bytes) => {
        let full = AwayWords::read(&bytes);
        for cut in 0..bytes.len() {
          let part = AwayWords::read(&bytes[..cut]);
          assert!(part.after.is_none() || part.after == full.after);
          assert!(part.word.is_none() || part.word == full.word);
          assert!(part.text.is_none() || part.text == full.text);
        }
      }
    }
  }
}

#[test]
fn each_width_at_its_border() {
  let u32_max_enc = encode_varint(u32::MAX as u64);
  let u32_over_enc = encode_varint((u32::MAX as u64) + 1);
  let u62_max_enc = encode_varint(MAX_NUMBER);
  let u62_over_enc = encode_varint(MAX_NUMBER + 1);
  let u64_max_enc = encode_varint(u64::MAX);
  let u64_over_enc = vec![0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02];

  // HELLO numeric fields (tags 2..=9, 12 are 32 bits; tag 10 is 64 bits).
  let client_prefix = hex("01 0a 07 67 72 6f 74 6f 2f 31");
  for &(tag, side, bits) in &[
    (2u32, Side::Client, 32u32),
    (3, Side::Client, 32),
    (4, Side::Client, 32),
    (5, Side::Client, 32),
    (6, Side::Client, 32),
    (7, Side::Server, 32),
    (8, Side::Client, 32),
    (9, Side::Client, 32),
    (10, Side::Client, 64),
    (12, Side::Server, 32),
  ] {
    let (ok_enc, bad_enc) = if bits == 64 {
      (&u64_max_enc, &u64_over_enc)
    } else {
      (&u32_max_enc, &u32_over_enc)
    };

    let mut ok_body = client_prefix.clone();
    ok_body.extend_from_slice(&encode_tag_varint(tag, ok_enc));
    let parsed = Hello::read(&ok_body, side).unwrap_or_else(|e| panic!("HELLO tag {tag}: {e:?}"));
    let mut out = vec![0u8; parsed.encoded_len()];
    assert_eq!(parsed.write(side, &mut out), Ok(ok_body.len()));
    assert_eq!(out, ok_body);

    let mut bad_body = client_prefix.clone();
    bad_body.extend_from_slice(&encode_tag_varint(tag, bad_enc));
    assert_eq!(
      Hello::read(&bad_body, side),
      Err(RecordError::Protocol),
      "HELLO tag {tag} overflow"
    );
  }

  // HEAD numeric fields: 1 (32), 2 (64), 7 (62), 8 (62), 9 (32), 10 (32).
  let mut head_m_max = encode_tag_varint(1, &u32_max_enc);
  head_m_max.extend_from_slice(&encode_tag_varint(2, &u64_max_enc));
  head_m_max.extend_from_slice(&encode_tag_varint(7, &u62_max_enc));
  let parsed_hm = Head::read(&head_m_max).unwrap();
  let mut out = vec![0u8; parsed_hm.encoded_len()];
  assert_eq!(parsed_hm.write(&mut out), Ok(head_m_max.len()));
  assert_eq!(out, head_m_max);

  for &(tag, bad_enc) in &[
    (1u32, &u32_over_enc),
    (2, &u64_over_enc),
    (7, &u62_over_enc),
  ] {
    let mut bad = if tag == 1 { vec![] } else { hex("08 04") };
    bad.extend_from_slice(&encode_tag_varint(tag, bad_enc));
    assert_eq!(Head::read(&bad), Err(RecordError::Protocol));
  }

  let mut head_b_max = encode_tag_varint(8, &u62_max_enc);
  head_b_max.extend_from_slice(&encode_tag_varint(9, &u32_max_enc));
  head_b_max.extend_from_slice(&encode_tag_varint(10, &u32_max_enc));
  let parsed_hb = Head::read(&head_b_max).unwrap();
  let mut out = vec![0u8; parsed_hb.encoded_len()];
  assert_eq!(parsed_hb.write(&mut out), Ok(head_b_max.len()));
  assert_eq!(out, head_b_max);

  for &(tag, bad_enc) in &[
    (8u32, &u62_over_enc),
    (9, &u32_over_enc),
    (10, &u32_over_enc),
  ] {
    let mut bad = if tag == 8 { vec![] } else { hex("40 02") };
    bad.extend_from_slice(&encode_tag_varint(tag, bad_enc));
    assert_eq!(Head::read(&bad), Err(RecordError::Protocol));
  }

  // STEP method (32) and HOLE step (32) + Path tags (32).
  let step_ok = encode_tag_varint(1, &u32_max_enc);
  let parsed_step = Step::read(&step_ok).unwrap();
  let mut out = vec![0u8; parsed_step.encoded_len()];
  assert_eq!(parsed_step.write(&mut out), Ok(step_ok.len()));
  assert_eq!(out, step_ok);
  assert_eq!(
    Step::read(&encode_tag_varint(1, &u32_over_enc)),
    Err(RecordError::Protocol)
  );

  let mut hole_ok = hex("0a 01 01");
  hole_ok.extend_from_slice(&encode_tag_varint(2, &u32_max_enc));
  hole_ok.extend_from_slice(&hex("1a 00"));
  let parsed_hole = Hole::read(&hole_ok).unwrap();
  let mut out = vec![0u8; parsed_hole.encoded_len()];
  assert_eq!(parsed_hole.write(&mut out), Ok(hole_ok.len()));
  assert_eq!(out, hole_ok);

  let mut hole_bad = hex("0a 01 01");
  hole_bad.extend_from_slice(&encode_tag_varint(2, &u32_over_enc));
  hole_bad.extend_from_slice(&hex("1a 00"));
  assert_eq!(Hole::read(&hole_bad), Err(RecordError::Protocol));

  assert_eq!(
    Path::read(&u32_max_enc).unwrap().iter().collect::<Vec<_>>(),
    vec![u32::MAX]
  );
  assert_eq!(Path::read(&u32_over_enc), Err(RecordError::Protocol));

  // FAIL numeric fields: 1, 3, 6, 7, 8 (all 32 bits).
  let mut fail_ok = Vec::new();
  for tag in [1u32, 3, 6, 7, 8] {
    fail_ok.extend_from_slice(&encode_tag_varint(tag, &u32_max_enc));
  }
  let parsed_fail = Failure::read(&fail_ok).unwrap();
  let mut out = vec![0u8; parsed_fail.encoded_len()];
  assert_eq!(parsed_fail.write(&mut out), Ok(fail_ok.len()));
  assert_eq!(out, fail_ok);

  for tag in [1u32, 3, 6, 7, 8] {
    let mut bad = if tag == 1 { vec![] } else { hex("08 01") };
    bad.extend_from_slice(&encode_tag_varint(tag, &u32_over_enc));
    assert_eq!(Failure::read(&bad), Err(RecordError::Protocol));
  }

  // AWAY numeric fields: 3, 6 (32 bits).
  let mut away_ok = encode_tag_varint(3, &u32_max_enc);
  away_ok.extend_from_slice(&encode_tag_varint(6, &u32_max_enc));
  let parsed_away = AwayWords::read(&away_ok);
  assert_eq!(parsed_away.after, Some(u32::MAX));
  assert_eq!(parsed_away.word, Some(u32::MAX));
  let mut out = vec![0u8; parsed_away.encoded_len()];
  assert_eq!(parsed_away.write(&mut out), Ok(away_ok.len()));
  assert_eq!(out, away_ok);

  assert_eq!(
    AwayWords::read(&encode_tag_varint(3, &u32_over_enc)).after,
    None
  );
  assert_eq!(
    AwayWords::read(&encode_tag_varint(6, &u32_over_enc)).word,
    None
  );
}

#[test]
fn the_table_of_codes() {
  let table: [(u32, Code, &str, GoesAgain); 27] = [
    (0, Code::DONE, "DONE", GoesAgain::Never),
    (1, Code::ERROR, "ERROR", GoesAgain::Never),
    (2, Code::INTERNAL, "INTERNAL", GoesAgain::Never),
    (3, Code::UNKNOWN_METHOD, "UNKNOWN_METHOD", GoesAgain::Never),
    (4, Code::UNKNOWN_FIELD, "UNKNOWN_FIELD", GoesAgain::Never),
    (
      5,
      Code::UNKNOWN_ARGUMENT,
      "UNKNOWN_ARGUMENT",
      GoesAgain::Never,
    ),
    (6, Code::MALFORMED, "MALFORMED", GoesAgain::Never),
    (7, Code::UNKNOWN_WORD, "UNKNOWN_WORD", GoesAgain::Never),
    (
      8,
      Code::UNAUTHENTICATED,
      "UNAUTHENTICATED",
      GoesAgain::Never,
    ),
    (9, Code::NO_RIGHT, "NO_RIGHT", GoesAgain::Never),
    (10, Code::NOT_FOUND, "NOT_FOUND", GoesAgain::Never),
    (11, Code::BUSY, "BUSY", GoesAgain::NotBegun),
    (12, Code::RATE, "RATE", GoesAgain::NotBegun),
    (13, Code::EXHAUSTED, "EXHAUSTED", GoesAgain::ByRule),
    (14, Code::TOO_LONG, "TOO_LONG", GoesAgain::Never),
    (15, Code::TIME, "TIME", GoesAgain::Never),
    (16, Code::CUT, "CUT", GoesAgain::ByRule),
    (17, Code::SLOW, "SLOW", GoesAgain::Never),
    (18, Code::AWAY, "AWAY", GoesAgain::NotBegunOrByRule),
    (19, Code::HOLE, "HOLE", GoesAgain::Never),
    (20, Code::CHANGED, "CHANGED", GoesAgain::Never),
    (21, Code::RANGE, "RANGE", GoesAgain::Never),
    (32, Code::PROTOCOL, "PROTOCOL", GoesAgain::Never),
    (33, Code::VERSION, "VERSION", GoesAgain::Never),
    (34, Code::FLAVOR, "FLAVOR", GoesAgain::Never),
    (35, Code::FLOOD, "FLOOD", GoesAgain::Never),
    (36, Code::SILENT, "SILENT", GoesAgain::Never),
  ];

  for (raw, code, name, goes_again) in table {
    assert_eq!(code.raw(), raw);
    assert_eq!(Code::from_raw(raw), code);
    assert_eq!(code.name(), Some(name));
    assert_eq!(code.to_string(), name);
    assert_eq!(code.goes_again(), goes_again);
  }

  let unknown_code = Code::from_raw(99);
  assert_eq!(unknown_code.raw(), 99);
  assert_eq!(unknown_code.name(), None);
  assert_eq!(unknown_code.to_string(), "99");
  assert_eq!(unknown_code.goes_again(), GoesAgain::Never);
}

#[test]
fn takes_has_the_least() {
  let empty = Hello::default();
  assert_eq!(
    empty.takes(Side::Client),
    Takes {
      calls: 0,
      room: 65_536,
      room_of_all: 65_536,
      room_of_blob: 65_536,
      item: 65_536,
      request: 65_536,
      blobs: 0,
      topics: 0,
      can: 0,
    }
  );
  assert_eq!(
    empty.takes(Side::Server),
    Takes {
      calls: 16,
      room: 65_536,
      room_of_all: 65_536,
      room_of_blob: 65_536,
      item: 65_536,
      request: 65_536,
      blobs: 0,
      topics: 0,
      can: 0,
    }
  );
}

#[test]
fn a_hello_prints_no_credentials() {
  // Three octets whose numbers stand nowhere else.
  let who = [201, 202, 203];
  let hello = Hello {
    flavors: List::of(&[b"groto/1"]),
    calls: Some(17),
    who: Some(&who),
    schema: Some(&[0x5d; 8]),
    ..Hello::default()
  };
  for text in [format!("{hello:?}"), format!("{hello:#?}")] {
    assert!(text.contains("who: Some("), "{text}");
    for octet in who {
      assert!(!text.contains(&octet.to_string()), "{text}");
    }
  }

  let text = format!("{hello:?}");
  assert!(text.contains("calls: Some(17)"), "{text}");
  assert!(text.contains("schema: Some([93, 93"), "{text}");
  assert!(format!("{:?}", Hello::default()).contains("who: None"));
}

#[test]
fn writing_into_less_room() {
  for ex in exchange_bodies() {
    match ex {
      Exchange::Hello(side, bytes) => {
        let val = Hello::read(&bytes, side).unwrap();
        for len in 0..val.encoded_len() {
          let mut buf = vec![0x5a; len];
          assert_eq!(val.write(side, &mut buf), Err(WriteError::NoRoom));
          assert!(buf.iter().all(|&b| b == 0x5a));
        }
      }
      Exchange::Head(bytes) => {
        let val = Head::read(&bytes).unwrap();
        for len in 0..val.encoded_len() {
          let mut buf = vec![0x5a; len];
          assert_eq!(val.write(&mut buf), Err(WriteError::NoRoom));
          assert!(buf.iter().all(|&b| b == 0x5a));
        }
      }
      Exchange::Fail(bytes) => {
        let val = Failure::read(&bytes).unwrap();
        for len in 0..val.encoded_len() {
          let mut buf = vec![0x5a; len];
          assert_eq!(val.write(&mut buf), Err(WriteError::NoRoom));
          assert!(buf.iter().all(|&b| b == 0x5a));
        }
      }
      Exchange::Away(bytes) => {
        let val = AwayWords::read(&bytes);
        for len in 0..val.encoded_len() {
          let mut buf = vec![0x5a; len];
          assert_eq!(val.write(&mut buf), Err(WriteError::NoRoom));
          assert!(buf.iter().all(|&b| b == 0x5a));
        }
      }
    }
  }
}

#[test]
fn what_does_not_stand_together_is_not_written() {
  let mut buf = [0xeeu8; 64];

  let m1 = Method::new(1, Root::Mutation).unwrap();
  let bad_head = Head {
    lenient: true,
    one_way: true,
    ..Head::of(m1)
  };
  assert_eq!(bad_head.write(&mut buf), Err(WriteError::Protocol));
  assert!(buf.iter().all(|&b| b == 0xee));

  // Empty chain and malformed step are refused before writing.
  let empty_chain = Head {
    what: What::Chain(List::default()),
    ..Head::of(m1)
  };
  assert_eq!(empty_chain.write(&mut buf), Err(WriteError::Protocol));
  let bad_step_raw = [b"".as_slice()];
  let bad_chain = Head {
    what: What::Chain(List::of(&bad_step_raw)),
    ..Head::of(m1)
  };
  assert_eq!(bad_chain.write(&mut buf), Err(WriteError::Protocol));
  assert!(buf.iter().all(|&b| b == 0xee));

  // Client Hello with server-only `request`, or room < 65,536.
  let bad_client_req = Hello {
    request: Some(65_536),
    ..Hello::default()
  };
  assert_eq!(
    bad_client_req.write(Side::Client, &mut buf),
    Err(WriteError::Protocol)
  );
  let bad_room = Hello {
    room: Some(65_535),
    ..Hello::default()
  };
  assert_eq!(
    bad_room.write(Side::Client, &mut buf),
    Err(WriteError::Protocol)
  );
  assert!(buf.iter().all(|&b| b == 0xee));

  // Failure with code 0 is refused.
  assert_eq!(
    Failure::new(Code::DONE).write(&mut buf),
    Err(WriteError::Protocol)
  );

  // Hole with empty `into` is refused.
  let bad_hole = Hole {
    into: Path::EMPTY,
    step: 0,
    from: Path::EMPTY,
  };
  assert_eq!(bad_hole.write(&mut buf), Err(WriteError::Protocol));

  // A `text` that makes the Failure body 16,385 octets (> MAX_BODY) is TooLong.
  // `08 02` (2 bytes) + tag 10 (`52`, 1 byte) + length varint (`fd 7f` or `fe 7f`, 3 bytes for >= 16,384)
  // Compute exact text length that produces encoded_len == MAX_BODY + 1 = 16,385.
  // For text_len = 16,379: `08 02` (2) + `52` (1) + varint(16379 = 0x3ffb -> 2 bytes: fb 7f) + 16,379 = 16,384 (fits!).
  // For text_len = 16,380: 2 + 1 + 2 + 16,380 = 16,385 (TooLong!).
  let fit_text = vec![b'a'; (MAX_BODY as usize) - 5];
  let fit_fail = Failure {
    text: Some(&fit_text),
    ..Failure::new(Code::INTERNAL)
  };
  assert_eq!(fit_fail.encoded_len(), MAX_BODY as usize);
  let mut big_buf = vec![0xaa; (MAX_BODY as usize) + 16];
  assert_eq!(fit_fail.write(&mut big_buf), Ok(MAX_BODY as usize));

  let over_text = vec![b'a'; (MAX_BODY as usize) - 4];
  let over_fail = Failure {
    text: Some(&over_text),
    ..Failure::new(Code::INTERNAL)
  };
  assert_eq!(over_fail.encoded_len(), (MAX_BODY as usize) + 1);
  let mut untouched = vec![0xbb; (MAX_BODY as usize) + 16];
  assert_eq!(over_fail.write(&mut untouched), Err(WriteError::TooLong));
  assert!(untouched.iter().all(|&b| b == 0xbb));
}

#[test]
fn text_is_text() {
  let ok_1024 = vec![b'x'; 1_024];
  let over_1025 = vec![b'x'; 1_025];
  let bad_utf8 = [0xffu8, 0xfe];

  let f_ok = Failure {
    text: Some(&ok_1024),
    ..Failure::new(Code::INTERNAL)
  };
  assert_eq!(f_ok.text().map(str::len), Some(1_024));

  let f_over = Failure {
    text: Some(&over_1025),
    ..Failure::new(Code::INTERNAL)
  };
  assert_eq!(f_over.text(), None);

  let f_bad = Failure {
    text: Some(&bad_utf8),
    ..Failure::new(Code::INTERNAL)
  };
  assert_eq!(f_bad.text(), None);

  let a_ok = AwayWords {
    text: Some(&ok_1024),
    ..AwayWords::default()
  };
  assert_eq!(a_ok.text().map(str::len), Some(1_024));

  let a_over = AwayWords {
    text: Some(&over_1025),
    ..AwayWords::default()
  };
  assert_eq!(a_over.text(), None);

  let a_bad = AwayWords {
    text: Some(&bad_utf8),
    ..AwayWords::default()
  };
  assert_eq!(a_bad.text(), None);

  // Display checks for RecordError and WriteError.
  for err in [
    RecordError::Protocol,
    RecordError::Version(2),
    unknown(4, None, None),
    unknown(4, Some(1), None),
    unknown(4, None, Some(0)),
    unknown(4, Some(1), Some(0)),
  ] {
    assert!(!format!("{err}").is_empty());
  }
  for err in [
    WriteError::NoRoom,
    WriteError::TooLong,
    WriteError::Protocol,
  ] {
    assert!(!format!("{err}").is_empty());
  }
}

#[test]
fn record_read_round_trip_property_over_seeded_inputs() {
  let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
  let mut next_byte = || {
    state = state
      .wrapping_mul(6_364_136_223_846_793_005)
      .wrapping_add(1);
    (state >> 56) as u8
  };

  for case in 0..4_000 {
    let len = (case % 32) + 1;
    let mut data = Vec::with_capacity(len);
    for _ in 0..len {
      data.push(next_byte());
    }

    for side in [Side::Client, Side::Server] {
      if let Ok(hello) = Hello::read(&data, side) {
        let mut out = vec![0u8; hello.encoded_len()];
        let n = hello.write(side, &mut out).unwrap();
        assert!(n <= data.len());
        assert_eq!(Hello::read(&out[..n], side), Ok(hello));
        if n == data.len() {
          assert_eq!(&out[..n], data.as_slice());
        }
      }
    }

    if let Ok(head) = Head::read(&data) {
      let mut out = vec![0u8; head.encoded_len()];
      let n = head.write(&mut out).unwrap();
      assert!(n <= data.len());
      assert_eq!(Head::read(&out[..n]), Ok(head));
      if n == data.len() {
        assert_eq!(&out[..n], data.as_slice());
      }
    }

    if let Ok(step) = Step::read(&data) {
      let mut out = vec![0u8; step.encoded_len()];
      let n = step.write(&mut out).unwrap();
      assert!(n <= data.len());
      assert_eq!(Step::read(&out[..n]), Ok(step));
      if n == data.len() {
        assert_eq!(&out[..n], data.as_slice());
      }
    }

    if let Ok(hole) = Hole::read(&data) {
      let mut out = vec![0u8; hole.encoded_len()];
      let n = hole.write(&mut out).unwrap();
      assert!(n <= data.len());
      assert_eq!(Hole::read(&out[..n]), Ok(hole));
      if n == data.len() {
        assert_eq!(&out[..n], data.as_slice());
      }
    }

    if let Ok(fail) = Failure::read(&data) {
      let mut out = vec![0u8; fail.encoded_len()];
      let n = fail.write(&mut out).unwrap();
      assert!(n <= data.len());
      assert_eq!(Failure::read(&out[..n]), Ok(fail));
      if n == data.len() {
        assert_eq!(&out[..n], data.as_slice());
      }
    }

    let away = AwayWords::read(&data);
    let mut out = vec![0u8; away.encoded_len()];
    let n = away.write(&mut out).unwrap();
    assert!(n <= data.len());
    assert_eq!(AwayWords::read(&out[..n]), away);
    if n == data.len() {
      assert_eq!(&out[..n], data.as_slice());
    }

    let _ = read_end(&data);
  }
}
