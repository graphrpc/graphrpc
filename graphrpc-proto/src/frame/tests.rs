use core::num::NonZeroU32;
use std::format;
use std::string::ToString;
use std::vec;
use std::vec::Vec;

use super::{
  Away, Buffer, End, Form, FrameError, Header, KIND_AWAY, KIND_BLOB_LAST, KIND_BLOB_PIECE,
  KIND_END, KIND_EVENT, KIND_EVENT_PIECE, KIND_FAIL, KIND_HELLO, KIND_ITEM, KIND_ITEM_LAST,
  KIND_ITEM_PIECE, KIND_OPEN, KIND_PING, KIND_PONG, KIND_ROOM, KIND_STOP, KIND_TOPIC, Kind,
  MAX_BODY, MAX_MESSAGE_LEN, MAX_NUMBER, MAX_NUMBER_VARINT_LEN, MAX_U32_VARINT_LEN,
  MAY_PASS_OVER_BIT, Messages, NUMBER_BITS, Number, NumberOrder, Numbers, PIPE_PREFACE, PackStatus,
  PieceKind, PieceStatus, Pieces, Ping, Pong, RawNumber, ReserveError, Room, Side, Stop,
  TOPIC_ATTACH, TOPIC_DETACH, TOPIC_LOST, Topic, TopicBody, TopicLost, UnknownKind,
  read_pipe_preface, varint, write_pipe_preface,
};

const U32_BORDERS: [u32; 16] = [
  0,
  1,
  126,
  127,
  128,
  129,
  16_382,
  16_383,
  16_384,
  16_385,
  2_097_151,
  2_097_152,
  268_435_455,
  268_435_456,
  u32::MAX - 1,
  u32::MAX,
];

const VALID_BODY_LEN_BORDERS: [u32; 9] = [0, 1, 126, 127, 128, 129, 16_382, 16_383, MAX_BODY];

const OVER_BODY_LEN_BORDERS: [u32; 7] = [
  MAX_BODY + 1,
  2_097_151,
  2_097_152,
  268_435_455,
  268_435_456,
  u32::MAX - 1,
  u32::MAX,
];

const NUMBER_BORDERS: [u64; 22] = [
  0,
  1,
  (1 << 7) - 1,
  1 << 7,
  (1 << 14) - 1,
  1 << 14,
  (1 << 21) - 1,
  1 << 21,
  (1 << 28) - 1,
  1 << 28,
  (1 << 35) - 1,
  1 << 35,
  (1 << 42) - 1,
  1 << 42,
  (1 << 49) - 1,
  1 << 49,
  (1 << 56) - 1,
  1 << 56,
  MAX_NUMBER - 2,
  MAX_NUMBER - 1,
  MAX_NUMBER,
  42,
];

fn encode_u64_minimal(mut v: u64) -> Vec<u8> {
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

#[test]
fn kind_table_matches_wire_numbers() {
  let table: [(u8, Kind); 17] = [
    (KIND_HELLO, Kind::Hello),
    (KIND_OPEN, Kind::Open),
    (KIND_ITEM_PIECE, Kind::ItemPiece),
    (KIND_ITEM, Kind::Item),
    (KIND_ITEM_LAST, Kind::ItemLast),
    (KIND_END, Kind::End),
    (KIND_FAIL, Kind::Fail),
    (KIND_STOP, Kind::Stop),
    (KIND_ROOM, Kind::Room),
    (KIND_EVENT_PIECE, Kind::EventPiece),
    (KIND_EVENT, Kind::Event),
    (KIND_TOPIC, Kind::Topic),
    (KIND_BLOB_PIECE, Kind::BlobPiece),
    (KIND_BLOB_LAST, Kind::BlobLast),
    (KIND_PING, Kind::Ping),
    (KIND_PONG, Kind::Pong),
    (KIND_AWAY, Kind::Away),
  ];

  assert_eq!(table.len(), Kind::ALL_KNOWN.len());

  for (idx, (wire, kind)) in table.iter().enumerate() {
    assert_eq!(*wire, (idx + 1) as u8);
    assert_eq!(Kind::ALL_KNOWN[idx], *kind);
    assert_eq!(Kind::from_raw(*wire), Ok(*kind));
    assert_eq!(kind.to_raw(), *wire);
    assert!(!kind.may_pass_over());
    assert_eq!(
      Kind::from_raw(*wire | MAY_PASS_OVER_BIT),
      Err(FrameError::InvalidKind)
    );
    assert_eq!(UnknownKind::new(*wire), None);
    assert_eq!(UnknownKind::new(*wire | MAY_PASS_OVER_BIT), None);
  }
}

#[test]
fn kind_all_256_octets_classified() {
  for raw in 0u8..=u8::MAX {
    let code = raw & 0x7f;
    let ignorable = (raw & MAY_PASS_OVER_BIT) != 0;

    match (code, ignorable) {
      (0, _) => {
        assert_eq!(Kind::from_raw(raw), Err(FrameError::InvalidKind));
        assert_eq!(UnknownKind::new(raw), None);
      }
      (1..=17, false) => {
        let kind = Kind::from_raw(raw).expect("known kind without high bit");
        assert_eq!(kind.to_raw(), raw);
        assert!(!kind.may_pass_over());
        assert_eq!(UnknownKind::new(raw), None);
      }
      (1..=17, true) => {
        assert_eq!(Kind::from_raw(raw), Err(FrameError::InvalidKind));
        assert_eq!(UnknownKind::new(raw), None);
      }
      (18..=127, false) => {
        assert_eq!(Kind::from_raw(raw), Err(FrameError::InvalidKind));
        assert_eq!(UnknownKind::new(raw), None);
      }
      (18..=127, true) => {
        let unknown = UnknownKind::new(raw).expect("unknown kind with high bit");
        assert_eq!(unknown.raw(), raw);
        assert_eq!(unknown.code(), code);
        let kind = Kind::from_raw(raw).expect("unknown ignorable kind");
        assert_eq!(kind, Kind::Unknown(unknown));
        assert_eq!(kind.to_raw(), raw);
        assert!(kind.may_pass_over());
      }
      _ => unreachable!(),
    }
  }
}

#[test]
fn pipe_preface_round_trip_and_early_rejection() {
  assert_eq!(PIPE_PREFACE, [0x00, 0x67, 0x72, 0x70]);

  let mut buf = [0u8; 4];
  assert_eq!(write_pipe_preface(&mut buf), 4);
  assert_eq!(buf, PIPE_PREFACE);
  assert_eq!(read_pipe_preface(&buf), Ok(Some(4)));
  assert_eq!(
    read_pipe_preface(&[0x00, 0x67, 0x72, 0x70, 0x01]),
    Ok(Some(4))
  );

  for cut in 0..4 {
    assert_eq!(read_pipe_preface(&buf[..cut]), Ok(None));
  }

  // Reject immediately at each octet position without needing all four octets.
  assert_eq!(read_pipe_preface(&[0x16]), Err(FrameError::InvalidPreface));
  assert_eq!(read_pipe_preface(b"G"), Err(FrameError::InvalidPreface));
  assert_eq!(
    read_pipe_preface(&[0x00, 0x00]),
    Err(FrameError::InvalidPreface)
  );
  assert_eq!(
    read_pipe_preface(&[0x00, 0x67, 0x00]),
    Err(FrameError::InvalidPreface)
  );
  assert_eq!(
    read_pipe_preface(&[0x00, 0x67, 0x72, 0x00]),
    Err(FrameError::InvalidPreface)
  );
}

fn encode_raw_header(kind: Kind, number: Option<RawNumber>, length: u32) -> Vec<u8> {
  let mut out = vec![kind.to_raw()];
  if let Some(num) = number {
    out.extend_from_slice(&encode_u64_minimal(num.get()));
  }
  out.extend_from_slice(&encode_u64_minimal(length as u64));
  out
}

#[test]
fn header_max_len_matches_worst_case_encoding_and_fits_in_message() {
  assert_eq!(NUMBER_BITS, 62);
  assert_eq!(RawNumber::BITS, NUMBER_BITS);
  assert_eq!(MAX_BODY, 16 * 1024);
  assert_eq!(
    RawNumber::new(MAX_NUMBER + 1),
    Err(FrameError::VarintOverflow)
  );

  // Constructors accept MAX_BODY (16,384) and refuse anything beyond it for both forms.
  let at_limit_pipe = Header::pipe(Kind::Away, RawNumber::MAX, MAX_BODY).expect("at limit pipe");
  let at_limit_stream = Header::stream(Kind::Away, MAX_BODY).expect("at limit stream");
  assert_eq!(at_limit_pipe.length(), MAX_BODY);
  assert_eq!(at_limit_stream.length(), MAX_BODY);
  assert_eq!(
    Header::pipe(Kind::Away, RawNumber::MAX, MAX_BODY + 1),
    Err(FrameError::TooLong)
  );
  assert_eq!(
    Header::pipe(Kind::Away, RawNumber::MAX, u32::MAX),
    Err(FrameError::TooLong)
  );
  assert_eq!(
    Header::stream(Kind::Away, MAX_BODY + 1),
    Err(FrameError::TooLong)
  );
  assert_eq!(
    Header::stream(Kind::Away, u32::MAX),
    Err(FrameError::TooLong)
  );

  let mut buf = [0u8; Header::MAX_LEN];
  let written = at_limit_pipe.write(&mut buf);
  assert_eq!(written, at_limit_pipe.encoded_len());
  assert_eq!(
    written,
    1 + MAX_NUMBER_VARINT_LEN + varint::encoded_len_u32(MAX_BODY)
  );
  assert!(written <= Header::MAX_LEN);
  assert_eq!(
    Header::read(&buf[..written], Form::Pipe),
    Ok(Some((at_limit_pipe, written)))
  );

  let stream_written = at_limit_stream.write(&mut buf);
  assert_eq!(stream_written, at_limit_stream.encoded_len());
  assert_eq!(
    Header::read(&buf[..stream_written], Form::Stream),
    Ok(Some((at_limit_stream, stream_written)))
  );

  assert_eq!(
    Header::MAX_LEN,
    1 + MAX_NUMBER_VARINT_LEN + MAX_U32_VARINT_LEN
  );
  assert_eq!(Header::MAX_LEN, 15);

  // Largest legal frame (max header + wire max body) fits inside one WebSocket message.
  const {
    assert!(Header::MAX_LEN + (MAX_BODY as usize) <= MAX_MESSAGE_LEN);
  }

  // Raw worst-case 15-octet wire header (with u32::MAX length): every strict prefix yields
  // Ok(None), and once complete it fails with TooLong without reading any body octets.
  let raw_worst = encode_raw_header(Kind::Away, Some(RawNumber::MAX), u32::MAX);
  assert_eq!(raw_worst.len(), Header::MAX_LEN);
  for cut in 0..raw_worst.len() {
    assert_eq!(Header::read(&raw_worst[..cut], Form::Pipe), Ok(None));
  }
  assert_eq!(
    Header::read(&raw_worst, Form::Pipe),
    Err(FrameError::TooLong)
  );
}

#[test]
fn header_round_trip_all_kinds_both_forms_and_varint_borders() {
  let mut kinds = Vec::from(Kind::ALL_KNOWN);
  kinds.push(Kind::Unknown(UnknownKind::new(0x92).unwrap()));
  kinds.push(Kind::Unknown(UnknownKind::new(0xff).unwrap()));

  for kind in kinds {
    for &length in &VALID_BODY_LEN_BORDERS {
      // Stream form (no number).
      let header = Header::stream(kind, length).unwrap();
      assert_eq!(header.form(), Form::Stream);
      assert_eq!(header.kind(), kind);
      assert_eq!(header.number(), None);
      assert_eq!(header.length(), length);

      let mut buf = [0u8; Header::MAX_LEN];
      let written = header.write(&mut buf);
      assert_eq!(written, header.encoded_len());
      assert_eq!(
        Header::read(&buf[..written], Form::Stream),
        Ok(Some((header, written)))
      );

      // Every strict prefix yields Ok(None), never an error.
      for cut in 0..written {
        assert_eq!(
          Header::read(&buf[..cut], Form::Stream),
          Ok(None),
          "stream cut {cut} of {written} for {header:?}"
        );
      }

      // Trailing octets beyond header are untouched.
      let mut with_tail = Vec::from(&buf[..written]);
      with_tail.extend_from_slice(&[0xaa, 0xbb, 0xcc]);
      assert_eq!(
        Header::read(&with_tail, Form::Stream),
        Ok(Some((header, written)))
      );

      // Pipe form across all 62-bit varint border numbers.
      for &number in &NUMBER_BORDERS {
        let raw_num = RawNumber::new(number).unwrap();
        let header = Header::pipe(kind, raw_num, length).unwrap();
        assert_eq!(header.form(), Form::Pipe);
        assert_eq!(header.kind(), kind);
        assert_eq!(header.number(), Some(raw_num));
        assert_eq!(header.length(), length);

        let written = header.write(&mut buf);
        assert_eq!(written, header.encoded_len());
        assert_eq!(
          Header::read(&buf[..written], Form::Pipe),
          Ok(Some((header, written)))
        );

        for cut in 0..written {
          assert_eq!(
            Header::read(&buf[..cut], Form::Pipe),
            Ok(None),
            "pipe cut {cut} of {written} for {header:?}"
          );
        }
      }
    }

    // Lengths above MAX_BODY are rejected by constructors, and raw wire headers return Ok(None)
    // on every cut and Err(TooLong) once complete.
    for &length in &OVER_BODY_LEN_BORDERS {
      assert_eq!(Header::stream(kind, length), Err(FrameError::TooLong));
      assert_eq!(
        Header::pipe(kind, RawNumber::MAX, length),
        Err(FrameError::TooLong)
      );

      let raw_stream = encode_raw_header(kind, None, length);
      for cut in 0..raw_stream.len() {
        assert_eq!(Header::read(&raw_stream[..cut], Form::Stream), Ok(None));
      }
      assert_eq!(
        Header::read(&raw_stream, Form::Stream),
        Err(FrameError::TooLong)
      );

      let raw_pipe = encode_raw_header(kind, Some(RawNumber::MAX), length);
      for cut in 0..raw_pipe.len() {
        assert_eq!(Header::read(&raw_pipe[..cut], Form::Pipe), Ok(None));
      }
      assert_eq!(
        Header::read(&raw_pipe, Form::Pipe),
        Err(FrameError::TooLong)
      );
    }
  }
}

#[test]
fn topic_type_and_event_headers_accept_any_62bit_number() {
  assert_eq!(Topic::ZERO.get(), 0);
  assert_eq!(Topic::ZERO.raw(), RawNumber::ZERO);
  assert_eq!(Topic::MAX.get(), MAX_NUMBER);
  assert_eq!(Topic::MAX.raw(), RawNumber::MAX);
  assert_eq!(Topic::ZERO.to_string(), "0");
  assert_eq!(Topic::new(MAX_NUMBER), Ok(Topic::MAX));
  assert_eq!(Topic::new(1u64 << 62), Err(FrameError::VarintOverflow));
  assert_eq!(Topic::new(u64::MAX), Err(FrameError::VarintOverflow));

  let mut buf = [0u8; Header::MAX_LEN];
  for (kind, raw) in [
    (Kind::Event, 999u64),
    (Kind::EventPiece, 2u64),
    (Kind::Topic, 1u64),
    (Kind::Event, 0u64),
    (Kind::Topic, MAX_NUMBER),
  ] {
    let topic = Topic::new(raw).unwrap();
    let header = Header::pipe(kind, topic.raw(), 12).unwrap();
    let n = header.write(&mut buf);
    let parsed = Header::read(&buf[..n], Form::Pipe).unwrap().unwrap();
    assert_eq!(parsed, (header, n));
    assert_eq!(Topic::from_raw(parsed.0.number().unwrap()), topic);
  }
}

#[test]
fn varint_rejects_longer_spellings_and_overflow_at_every_width() {
  // Direct varint codec checks for 32-bit, 62-bit, and 64-bit widths.
  for bits in [32u32, 62u32, 64u32] {
    let max_bytes = (bits as usize).div_ceil(7);
    let max_val: u64 = if bits == 64 {
      u64::MAX
    } else {
      (1u64 << bits) - 1
    };

    // Border values up to max_val decode cleanly and return Ok(None) on every strict prefix.
    let mut borders = vec![0u64, 1, max_val - 1, max_val];
    for shift in (7..bits).step_by(7) {
      borders.push((1u64 << shift) - 1);
      borders.push(1u64 << shift);
    }

    for value in borders {
      let encoded = encode_u64_minimal(value);
      assert!(encoded.len() <= max_bytes);
      assert_eq!(
        varint::decode_bits(&encoded, bits),
        Ok(Some((value, encoded.len())))
      );
      for cut in 0..encoded.len() {
        assert_eq!(varint::decode_bits(&encoded[..cut], bits), Ok(None));
      }
    }

    // Overlong zero and non-zero spellings at every length 2..=max_bytes.
    for width in 2..=max_bytes {
      let mut bad_zero = vec![0x80u8; width - 1];
      bad_zero.push(0x00);
      assert_eq!(
        varint::decode_bits(&bad_zero, bits),
        Err(FrameError::NonCanonicalVarint),
        "bits={bits} overlong zero width={width}"
      );

      let mut bad_one = vec![0x80u8; width - 1];
      bad_one[0] = 0x81;
      bad_one.push(0x00);
      assert_eq!(
        varint::decode_bits(&bad_one, bits),
        Err(FrameError::NonCanonicalVarint),
        "bits={bits} overlong one width={width}"
      );
    }

    // First out-of-range value (2^bits) and continuation bit on the final octet.
    let last_bits = bits - ((max_bytes - 1) as u32) * 7;
    let mut overflow_min = vec![0x80u8; max_bytes - 1];
    overflow_min.push(1u8 << last_bits);
    assert_eq!(
      varint::decode_bits(&overflow_min, bits),
      Err(FrameError::VarintOverflow),
      "bits={bits} min overflow"
    );

    let mut overflow_cont = vec![0x80u8; max_bytes];
    overflow_cont.push(0x01);
    assert_eq!(
      varint::decode_bits(&overflow_cont, bits),
      Err(FrameError::VarintOverflow),
      "bits={bits} continuation overflow"
    );
  }

  // Check overlong spellings through Header::read for u32 length (widths 2..=5).
  for width in 2..=MAX_U32_VARINT_LEN {
    let mut bad = vec![0x80u8; width - 1];
    bad.push(0x00);

    let mut pipe_len = vec![KIND_ITEM, 0x02];
    pipe_len.extend_from_slice(&bad);
    assert_eq!(
      Header::read(&pipe_len, Form::Pipe),
      Err(FrameError::NonCanonicalVarint),
      "pipe length overlong width {width}"
    );

    let mut stream_len = vec![KIND_ITEM];
    stream_len.extend_from_slice(&bad);
    assert_eq!(
      Header::read(&stream_len, Form::Stream),
      Err(FrameError::NonCanonicalVarint),
      "stream length overlong width {width}"
    );

    let mut bad_nz = vec![0x80u8; width - 1];
    bad_nz[0] = 0x81;
    bad_nz.push(0x00);
    let mut stream_len_nz = vec![KIND_ITEM];
    stream_len_nz.extend_from_slice(&bad_nz);
    assert_eq!(
      Header::read(&stream_len_nz, Form::Stream),
      Err(FrameError::NonCanonicalVarint)
    );
  }

  // Check overlong spellings through Header::read for 62-bit number (widths 2..=9).
  for width in 2..=MAX_NUMBER_VARINT_LEN {
    let mut bad = vec![0x80u8; width - 1];
    bad.push(0x00);

    let mut pipe_num = vec![KIND_ITEM];
    pipe_num.extend_from_slice(&bad);
    pipe_num.push(0x00);
    assert_eq!(
      Header::read(&pipe_num, Form::Pipe),
      Err(FrameError::NonCanonicalVarint),
      "pipe number overlong width {width}"
    );
  }

  // Overflow for u32 length: 2^32 (5th byte 0x10) and 6-byte varint.
  for bad in [
    &[0x80u8, 0x80, 0x80, 0x80, 0x10][..],
    &[0xff, 0xff, 0xff, 0xff, 0x1f],
    &[0x80, 0x80, 0x80, 0x80, 0x80, 0x01],
  ] {
    let mut stream_len = vec![KIND_ITEM];
    stream_len.extend_from_slice(bad);
    assert_eq!(
      Header::read(&stream_len, Form::Stream),
      Err(FrameError::VarintOverflow)
    );
  }

  // Overflow for 62-bit number: 2^62 in 9 octets (9th byte 0x40), 2^63 - 1 in 9 octets (0x7f),
  // and 10 octets.
  for bad in [
    &[0x80u8, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x40][..],
    &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f],
    &[0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01],
  ] {
    let mut pipe_num = vec![KIND_ITEM];
    pipe_num.extend_from_slice(bad);
    pipe_num.push(0x00);
    assert_eq!(
      Header::read(&pipe_num, Form::Pipe),
      Err(FrameError::VarintOverflow)
    );
  }
}

#[test]
fn header_enforces_fixed_16kib_max_body_including_unknown_kinds() {
  assert_eq!(MAX_BODY, 16 * 1024);
  assert!(!FrameError::TooLong.can_continue());

  let mut buf = [0u8; Header::MAX_LEN];

  let at_limit = Header::pipe(Kind::Item, RawNumber::new(2).unwrap(), MAX_BODY).unwrap();
  let len = at_limit.write(&mut buf);
  assert_eq!(
    Header::read(&buf[..len], Form::Pipe),
    Ok(Some((at_limit, len)))
  );

  // Constructors reject MAX_BODY + 1 for both forms.
  assert_eq!(
    Header::pipe(Kind::Item, RawNumber::new(2).unwrap(), MAX_BODY + 1),
    Err(FrameError::TooLong)
  );
  assert_eq!(
    Header::stream(Kind::Item, MAX_BODY + 1),
    Err(FrameError::TooLong)
  );

  // Raw wire header one octet over MAX_BODY fails immediately without needing any body octets.
  let over_limit = encode_raw_header(Kind::Item, Some(RawNumber::new(2).unwrap()), MAX_BODY + 1);
  assert_eq!(
    Header::read(&over_limit, Form::Pipe),
    Err(FrameError::TooLong)
  );

  // Unknown ignorable kinds are also bounded by MAX_BODY.
  let unknown = Kind::Unknown(UnknownKind::new(0x92).unwrap());
  let unknown_ok = Header::stream(unknown, MAX_BODY).unwrap();
  let len = unknown_ok.write(&mut buf);
  assert_eq!(
    Header::read(&buf[..len], Form::Stream),
    Ok(Some((unknown_ok, len)))
  );
  assert_eq!(
    Header::pipe(unknown, RawNumber::new(2).unwrap(), MAX_BODY + 1),
    Err(FrameError::TooLong)
  );

  let unknown_over = encode_raw_header(unknown, Some(RawNumber::new(2).unwrap()), MAX_BODY + 1);
  assert_eq!(
    Header::read(&unknown_over, Form::Pipe),
    Err(FrameError::TooLong)
  );
}

#[test]
fn numbers_track_62bit_side_parity_jumps_and_exhaustion() {
  assert!(Number::CONNECTION.is_connection());
  assert_eq!(Number::CONNECTION.get(), 0);
  assert_eq!(Number::CONNECTION.opener(), None);
  assert!(!Number::CONNECTION.is_client());
  assert!(!Number::CONNECTION.is_server());
  assert_eq!(Number::CONNECTION.to_string(), "0");
  assert_eq!(Number::new(MAX_NUMBER + 1), Err(FrameError::VarintOverflow));

  let c2 = Number::new(2).unwrap();
  let s1 = Number::new(1).unwrap();
  assert_eq!(c2.opener(), Some(Side::Client));
  assert!(c2.is_client());
  assert!(!c2.is_server());
  assert_eq!(s1.opener(), Some(Side::Server));
  assert!(s1.is_server());
  assert!(!s1.is_client());

  let mut client = Numbers::new(Side::Client);
  assert_eq!(client.side(), Side::Client);
  assert_eq!(client.highest(), None);
  assert_eq!(client.highest_or_zero(), Number::CONNECTION);
  assert_eq!(
    client.check(Number::CONNECTION),
    Err(FrameError::InvalidNumber)
  );
  assert_eq!(client.check(s1), Err(FrameError::InvalidNumber));
  assert_eq!(client.check(c2), Ok(NumberOrder::AboveHighest));

  assert_eq!(
    client.accept(Number::CONNECTION),
    Err(FrameError::InvalidNumber)
  );
  assert_eq!(client.accept(s1), Err(FrameError::InvalidNumber));
  assert_eq!(client.accept(c2), Ok(()));
  assert_eq!(client.highest(), Some(c2));
  assert_eq!(client.check(c2), Ok(NumberOrder::NotAboveHighest));
  assert_eq!(client.accept(c2), Err(FrameError::NumberNotGrowing));

  // Blobs and calls share the same counter and may jump ahead across 62-bit space.
  let c100 = Number::new(100).unwrap();
  assert_eq!(client.accept(c100), Ok(()));
  assert_eq!(client.highest(), Some(c100));
  assert_eq!(
    client.check(Number::new(4).unwrap()),
    Ok(NumberOrder::NotAboveHighest)
  );
  assert_eq!(client.check(c100), Ok(NumberOrder::NotAboveHighest));
  assert_eq!(
    client.check(Number::new(102).unwrap()),
    Ok(NumberOrder::AboveHighest)
  );
  assert_eq!(
    client.accept(Number::new(4).unwrap()),
    Err(FrameError::NumberNotGrowing)
  );
  assert_eq!(client.next_number(), Ok(Number::new(102).unwrap()));

  // Client exhaustion at MAX_NUMBER - 1 (largest even 62-bit number).
  let max_even = Number::new(MAX_NUMBER - 1).unwrap();
  assert_eq!(client.accept(max_even), Ok(()));
  assert_eq!(client.next_number(), Err(FrameError::NumberExhausted));

  // Server allocates odd numbers and exhausts at MAX_NUMBER (odd: 2^62 - 1).
  let mut server = Numbers::new(Side::Server);
  assert_eq!(server.next_number(), Ok(Number::new(1).unwrap()));
  assert_eq!(server.next_number(), Ok(Number::new(3).unwrap()));
  assert_eq!(server.accept(c2), Err(FrameError::InvalidNumber));
  assert_eq!(
    server.accept(Number::new(3).unwrap()),
    Err(FrameError::NumberNotGrowing)
  );
  assert_eq!(server.accept(Number::new(MAX_NUMBER).unwrap()), Ok(()));
  assert_eq!(server.next_number(), Err(FrameError::NumberExhausted));
}

#[test]
fn plain_number_bodies_round_trip_and_trailing_octet_rules() {
  // PING / PONG
  let payload = [1, 2, 3, 4, 5, 6, 7, 8];
  let ping = Ping::new(payload);
  assert_eq!(ping.payload(), payload);
  let mut ping_buf = [0u8; Ping::LEN];
  assert_eq!(ping.write(&mut ping_buf), 8);
  assert_eq!(Ping::read(&ping_buf), Ok(ping));
  let pong = ping.into_pong();
  assert_eq!(pong.payload(), payload);
  let mut pong_buf = [0u8; Pong::LEN];
  assert_eq!(pong.write(&mut pong_buf), 8);
  assert_eq!(Pong::read(&pong_buf), Ok(pong));
  for bad_len in [0usize, 1, 7, 9, 16] {
    let data = vec![0u8; bad_len];
    assert_eq!(Ping::read(&data), Err(FrameError::InvalidBody));
    assert_eq!(Pong::read(&data), Err(FrameError::InvalidBody));
  }

  // STOP
  let mut stop_buf = [0u8; Stop::MAX_LEN];
  for &code in &U32_BORDERS {
    let stop = Stop::new(code);
    let n = stop.write(&mut stop_buf);
    assert_eq!(Stop::read(&stop_buf[..n]), Ok(stop));
    assert_eq!(stop.code(), code);
    for cut in 0..n {
      assert_eq!(Stop::read(&stop_buf[..cut]), Err(FrameError::InvalidBody));
    }
    let mut extra = Vec::from(&stop_buf[..n]);
    extra.push(0);
    assert_eq!(Stop::read(&extra), Err(FrameError::InvalidBody));
  }
  assert_eq!(
    Stop::read(&[0x80, 0x00]),
    Err(FrameError::NonCanonicalVarint)
  );
  assert_eq!(
    Stop::read(&[0x80, 0x80, 0x80, 0x80, 0x10]),
    Err(FrameError::VarintOverflow)
  );

  // ROOM (1..=4_294_967_295; 0 and trailing octets refused)
  assert_eq!(Room::try_new(0), Err(FrameError::InvalidBody));
  assert_eq!(Room::read(&[0x00]), Err(FrameError::InvalidBody));
  assert_eq!(Room::read(&[]), Err(FrameError::InvalidBody));
  let mut room_buf = [0u8; Room::MAX_LEN];
  for &octets in &U32_BORDERS {
    let Some(nz) = NonZeroU32::new(octets) else {
      continue;
    };
    let room = Room::new(nz);
    assert_eq!(Room::try_new(octets), Ok(room));
    assert_eq!(room.octets(), nz);
    let n = room.write(&mut room_buf);
    assert_eq!(Room::read(&room_buf[..n]), Ok(room));
    for cut in 0..n {
      assert_eq!(Room::read(&room_buf[..cut]), Err(FrameError::InvalidBody));
    }
    let mut extra = Vec::from(&room_buf[..n]);
    extra.push(1);
    assert_eq!(Room::read(&extra), Err(FrameError::InvalidBody));
  }
  assert_eq!(
    Room::read(&[0x81, 0x00]),
    Err(FrameError::NonCanonicalVarint)
  );
  assert_eq!(
    Room::read(&[0x80, 0x80, 0x80, 0x80, 0x10]),
    Err(FrameError::VarintOverflow)
  );

  // END (written with 0 octets; read body handed over as raw octets)
  assert_eq!(End::EMPTY, []);
  let mut empty_out = [0u8; 0];
  assert_eq!(End::write_empty(&mut empty_out), 0);
  assert!(End::empty().records().is_empty());
  assert_eq!(End::read(&[]), End::empty());
  let raw_end = [0x08u8, 0x01, 0x88, 0x04, 0x01];
  assert_eq!(End::read(&raw_end).records(), &raw_end);

  // AWAY (highest taken 62-bit number, u32 code, and trailing record octets handed over as-is)
  let mut prefix_buf = [0u8; Away::PREFIX_MAX_LEN];
  assert_eq!(Away::read(&[]), Err(FrameError::InvalidBody));
  assert_eq!(Away::read(&[0x00]), Err(FrameError::InvalidBody));

  let worst_prefix = Away::new(Number::new(MAX_NUMBER).unwrap(), u32::MAX);
  assert_eq!(
    worst_prefix.write_prefix(&mut prefix_buf),
    Away::PREFIX_MAX_LEN
  );
  assert_eq!(Away::PREFIX_MAX_LEN, 14);

  let sample_records: [&[u8]; 4] = [
    &[],
    &[0x18, 0x88, 0x27],
    &[0x30, 0x0d],
    &[0x5a, 0x07, b'g', b'r', b'o', b't', b'o', b'/', b'1'],
  ];

  for &highest in &[0u64, 1, 2, 127, 128, MAX_NUMBER - 1, MAX_NUMBER] {
    let num = Number::new(highest).unwrap();
    for &code in &[0u32, 1, 128, 16_384, u32::MAX] {
      for &records in &sample_records {
        let away = Away::with_records(num, code, records);
        assert_eq!(away.highest(), num);
        assert_eq!(away.code(), code);
        assert_eq!(away.records(), records);

        let mut buf = vec![0u8; away.encoded_len()];
        assert_eq!(away.write(&mut buf), Ok(away.encoded_len()));
        assert_eq!(Away::read(&buf), Ok(away));

        // Destination shorter than encoded_len fails and leaves buffer untouched.
        if !buf.is_empty() {
          let mut short = vec![0xaa; buf.len() - 1];
          assert_eq!(away.write(&mut short), Err(FrameError::InvalidBody));
          assert!(short.iter().all(|&b| b == 0xaa));
        }
      }

      // Without records, write_prefix matches write.
      let bare = Away::new(num, code);
      let pn = bare.write_prefix(&mut prefix_buf);
      assert_eq!(pn, bare.encoded_len());
      assert_eq!(Away::read(&prefix_buf[..pn]), Ok(bare));
    }
  }
  assert_eq!(
    Away::read(&[0x02, 0x80, 0x00]),
    Err(FrameError::NonCanonicalVarint)
  );
  assert_eq!(
    Away::read(&[0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x40, 0x00]),
    Err(FrameError::VarintOverflow)
  );
  assert_eq!(
    Away::read(&[0x00, 0x80, 0x80, 0x80, 0x80, 0x10]),
    Err(FrameError::VarintOverflow)
  );
}

#[test]
fn topic_body_round_trip_both_forms_and_validation() {
  assert_eq!(TOPIC_ATTACH, 1);
  assert_eq!(TOPIC_DETACH, 2);
  assert_eq!(TOPIC_LOST, 3);
  assert_eq!(TopicBody::MAX_LEN, 15);

  let worst = TopicBody::Lost(TopicLost::new(
    Number::new(MAX_NUMBER).unwrap(),
    NonZeroU32::MAX,
  ));
  let mut buf = [0u8; TopicBody::MAX_LEN];
  assert_eq!(worst.write(&mut buf), TopicBody::MAX_LEN);

  // Pipe form: Attach (1 + call), Detach (2 + call), Lost (3 + call + non-zero u32).
  for &raw in &NUMBER_BORDERS {
    let call = Number::new(raw).unwrap();

    for body in [TopicBody::Attach(call), TopicBody::Detach(call)] {
      assert_eq!(body.form(), Form::Pipe);
      let n = body.write(&mut buf);
      assert_eq!(TopicBody::read(&buf[..n], Form::Pipe), Ok(body));
      for cut in 0..n {
        assert_eq!(
          TopicBody::read(&buf[..cut], Form::Pipe),
          Err(FrameError::InvalidBody)
        );
      }
      let mut extra = Vec::from(&buf[..n]);
      extra.push(0);
      assert_eq!(
        TopicBody::read(&extra, Form::Pipe),
        Err(FrameError::InvalidBody)
      );
    }

    for &count in &[1u32, 127, 128, 16_384, u32::MAX] {
      let nz = NonZeroU32::new(count).unwrap();
      let lost = TopicLost::try_new(call, count).unwrap();
      assert_eq!(lost.call(), call);
      assert_eq!(lost.count(), nz);

      let body = TopicBody::Lost(lost);
      assert_eq!(body.form(), Form::Pipe);
      let n = body.write(&mut buf);
      assert_eq!(TopicBody::read(&buf[..n], Form::Pipe), Ok(body));
      for cut in 0..n {
        assert_eq!(
          TopicBody::read(&buf[..cut], Form::Pipe),
          Err(FrameError::InvalidBody)
        );
      }
      let mut extra = Vec::from(&buf[..n]);
      extra.push(0);
      assert_eq!(
        TopicBody::read(&extra, Form::Pipe),
        Err(FrameError::InvalidBody)
      );
    }
  }

  // Stream form: 1 + Topic only.
  for &raw in &NUMBER_BORDERS {
    let topic = Topic::new(raw).unwrap();
    let body = TopicBody::Stream(topic);
    assert_eq!(body.form(), Form::Stream);
    let n = body.write(&mut buf);
    assert_eq!(TopicBody::read(&buf[..n], Form::Stream), Ok(body));
    for cut in 0..n {
      assert_eq!(
        TopicBody::read(&buf[..cut], Form::Stream),
        Err(FrameError::InvalidBody)
      );
    }
    let mut extra = Vec::from(&buf[..n]);
    extra.push(0);
    assert_eq!(
      TopicBody::read(&extra, Form::Stream),
      Err(FrameError::InvalidBody)
    );
  }

  // Refused cases.
  assert_eq!(
    TopicLost::try_new(Number::new(2).unwrap(), 0),
    Err(FrameError::InvalidBody)
  );
  // Empty and invalid first tags on Pipe.
  for bad in [
    &[][..],
    &[0x00, 0x02],
    &[0x04, 0x02],
    &[0xff, 0xff, 0xff, 0xff, 0x0f, 0x02],
    &[0x03, 0x02, 0x00], // zero lost count
  ] {
    assert_eq!(
      TopicBody::read(bad, Form::Pipe),
      Err(FrameError::InvalidBody)
    );
  }
  // Tags 0, 2, 3, 4 invalid on Stream.
  for bad in [
    &[][..],
    &[0x00, 0x02],
    &[0x02, 0x02],
    &[0x03, 0x02, 0x01],
    &[0x04, 0x02],
  ] {
    assert_eq!(
      TopicBody::read(bad, Form::Stream),
      Err(FrameError::InvalidBody)
    );
  }
  // Overlong varints in tag, call/topic, and count.
  assert_eq!(
    TopicBody::read(&[0x81, 0x00, 0x02], Form::Pipe),
    Err(FrameError::NonCanonicalVarint)
  );
  assert_eq!(
    TopicBody::read(&[0x01, 0x82, 0x00], Form::Pipe),
    Err(FrameError::NonCanonicalVarint)
  );
  assert_eq!(
    TopicBody::read(&[0x01, 0x82, 0x00], Form::Stream),
    Err(FrameError::NonCanonicalVarint)
  );
  assert_eq!(
    TopicBody::read(&[0x03, 0x02, 0x81, 0x00], Form::Pipe),
    Err(FrameError::NonCanonicalVarint)
  );
  // Width overflows: u32 tag (2^32), 62-bit call/topic (2^62 in 9 octets), u32 count (2^32).
  assert_eq!(
    TopicBody::read(&[0x80, 0x80, 0x80, 0x80, 0x10, 0x02], Form::Pipe),
    Err(FrameError::VarintOverflow)
  );
  assert_eq!(
    TopicBody::read(
      &[0x01, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x40],
      Form::Pipe
    ),
    Err(FrameError::VarintOverflow)
  );
  assert_eq!(
    TopicBody::read(
      &[0x01, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x40],
      Form::Stream
    ),
    Err(FrameError::VarintOverflow)
  );
  assert_eq!(
    TopicBody::read(&[0x03, 0x02, 0x80, 0x80, 0x80, 0x80, 0x10], Form::Pipe),
    Err(FrameError::VarintOverflow)
  );
}

#[test]
fn messages_pack_and_read_whole_frames_under_32kib() {
  assert_eq!(MAX_MESSAGE_LEN, 32 * 1024);

  let mut storage = vec![0u8; MAX_MESSAGE_LEN];
  let mut packer = Messages::new(&mut storage);
  assert!(packer.is_empty());
  assert_eq!(packer.remaining(), MAX_MESSAGE_LEN);

  let h1 = Header::pipe(Kind::Open, RawNumber::new(2).unwrap(), 5).unwrap();
  let h2 = Header::pipe(Kind::ItemLast, RawNumber::new(2).unwrap(), MAX_BODY).unwrap();
  let h3 = Header::pipe(Kind::Item, RawNumber::new(4).unwrap(), MAX_BODY).unwrap();
  let body1 = b"hello";
  let body2 = vec![0x22u8; MAX_BODY as usize];
  let body3 = vec![0x33u8; MAX_BODY as usize];

  assert_eq!(packer.push(h1, body1), Ok(PackStatus::Added));
  assert_eq!(packer.push(h2, &body2), Ok(PackStatus::Added));
  assert_eq!(packer.push(h3, &body3), Ok(PackStatus::Full));

  let packed = packer.as_bytes().to_vec();
  assert!(packed.len() <= MAX_MESSAGE_LEN);

  let frames: Vec<(Header, &[u8])> = Messages::read(&packed)
    .expect("valid message")
    .collect::<Result<Vec<_>, _>>()
    .expect("valid frames");
  assert_eq!(frames.len(), 2);
  assert_eq!(frames[0], (h1, &body1[..]));
  assert_eq!(frames[1], (h2, &body2[..]));

  packer.clear();
  assert!(packer.is_empty());
  assert_eq!(packer.push(h3, &body3), Ok(PackStatus::Added));

  assert_eq!(
    packer.push(Header::stream(Kind::End, 0).unwrap(), &[]),
    Err(FrameError::InvalidBody)
  );
  assert_eq!(
    packer.push(
      Header::pipe(Kind::Item, RawNumber::new(6).unwrap(), 4).unwrap(),
      b"ab"
    ),
    Err(FrameError::InvalidBody)
  );

  let too_big = vec![0u8; MAX_MESSAGE_LEN + 1];
  assert_eq!(
    Messages::read(&too_big).unwrap_err(),
    FrameError::MessageTooLong
  );
  let mut small_buf = [0u8; 4];
  let mut small_packer = Messages::new(&mut small_buf);
  assert_eq!(
    small_packer.push(
      Header::pipe(Kind::Item, RawNumber::new(2).unwrap(), 10).unwrap(),
      &[0u8; 10]
    ),
    Err(FrameError::MessageTooLong)
  );

  let truncated_header = &packed[..1];
  let mut iter = Messages::read(truncated_header).unwrap();
  assert_eq!(iter.next(), Some(Err(FrameError::FrameCrossesMessage)));
  assert_eq!(iter.next(), None);

  let truncated_body = &packed[..packed.len() - 1];
  let mut iter = Messages::read(truncated_body).unwrap();
  assert_eq!(iter.next(), Some(Ok((h1, &body1[..]))));
  assert_eq!(iter.next(), Some(Err(FrameError::FrameCrossesMessage)));
  assert_eq!(iter.next(), None);

  let mut empty_iter = Messages::read(&[]).unwrap();
  assert_eq!(empty_iter.next(), None);
}

struct FailingBuffer {
  inner: Vec<u8>,
  reserve_calls: usize,
  fail_on: Option<usize>,
}

impl FailingBuffer {
  fn new(fail_on: Option<usize>) -> Self {
    Self {
      inner: Vec::new(),
      reserve_calls: 0,
      fail_on,
    }
  }
}

impl Buffer for FailingBuffer {
  fn try_reserve(&mut self, additional: usize) -> Result<(), ReserveError> {
    let call = self.reserve_calls;
    self.reserve_calls += 1;
    if self.fail_on == Some(call) {
      return Err(ReserveError);
    }
    self.inner.try_reserve(additional).map_err(|_| ReserveError)
  }

  fn extend_from_slice(&mut self, bytes: &[u8]) {
    self.inner.extend_from_slice(bytes);
  }

  fn len(&self) -> usize {
    self.inner.len()
  }

  fn as_slice(&self) -> &[u8] {
    &self.inner
  }

  fn clear(&mut self) {
    self.inner.clear();
  }
}

#[test]
fn pieces_handles_memory_refusal_at_every_request() {
  let chunks: [(&[u8], PieceKind); 4] = [
    (b"alpha-", PieceKind::More),
    (b"beta-", PieceKind::More),
    (b"gamma-", PieceKind::More),
    (b"delta", PieceKind::Final),
  ];

  for fail_idx in 0..chunks.len() {
    let mut pieces = Pieces::new(FailingBuffer::new(Some(fail_idx)), 1024);
    let mut expected_len = 0usize;

    for (idx, &(chunk, kind)) in chunks.iter().enumerate() {
      let res = pieces.push(chunk, kind);
      if idx < fail_idx {
        assert_eq!(res, Ok(PieceStatus::Incomplete));
        expected_len += chunk.len();
        assert_eq!(pieces.len(), expected_len);
        assert!(!pieces.is_complete());
      } else {
        assert_eq!(res, Err(FrameError::MemoryRefused));
        assert!(FrameError::MemoryRefused.can_continue());
        assert_eq!(pieces.len(), expected_len);
        assert!(!pieces.is_complete());
        break;
      }
    }
  }

  let mut pieces = Pieces::new(FailingBuffer::new(None), 1024);
  for &(chunk, kind) in &chunks[..3] {
    assert_eq!(pieces.push(chunk, kind), Ok(PieceStatus::Incomplete));
    assert!(!pieces.is_complete());
  }
  assert_eq!(
    pieces.push(chunks[3].0, chunks[3].1),
    Ok(PieceStatus::Complete)
  );
  assert!(pieces.is_complete());
  assert_eq!(pieces.as_slice(), b"alpha-beta-gamma-delta");
  assert_eq!(
    pieces.push(b"extra", PieceKind::Final),
    Err(FrameError::AlreadyComplete)
  );
  let buf = pieces.into_inner();
  assert_eq!(buf.reserve_calls, 4);
}

#[test]
fn pieces_rejects_empty_non_final_accepts_empty_final_and_reports_item_too_long() {
  // Empty non-final piece and item over limit both fail before touching the buffer.
  let mut pieces = Pieces::new(FailingBuffer::new(None), 5);
  assert_eq!(pieces.limit(), 5);
  assert!(pieces.is_empty());
  assert_eq!(
    pieces.push(&[], PieceKind::More),
    Err(FrameError::EmptyPiece)
  );
  assert_eq!(
    pieces.push(b"123456", PieceKind::Final),
    Err(FrameError::ItemTooLong)
  );
  assert!(FrameError::ItemTooLong.can_continue());
  let buf = pieces.into_inner();
  assert_eq!(buf.reserve_calls, 0);

  // Multi-piece overflow returns ItemTooLong before reserving the overflowing piece.
  let mut split = Pieces::new(FailingBuffer::new(None), 5);
  assert_eq!(
    split.push(b"123", PieceKind::More),
    Ok(PieceStatus::Incomplete)
  );
  assert_eq!(
    split.push(b"456", PieceKind::Final),
    Err(FrameError::ItemTooLong)
  );
  assert_eq!(split.as_slice(), b"123");
  assert!(!split.is_complete());
  assert_eq!(split.into_inner().reserve_calls, 1);

  // Empty final piece alone is legal (zero-octet message) and asks for zero memory.
  let mut empty_item = Pieces::new(FailingBuffer::new(Some(0)), 16);
  assert_eq!(
    empty_item.push(&[], PieceKind::Final),
    Ok(PieceStatus::Complete)
  );
  assert!(empty_item.is_complete());
  assert!(empty_item.as_slice().is_empty());
  assert_eq!(empty_item.into_inner().reserve_calls, 0);

  // Empty final piece after non-empty pieces is legal (stream ending on a piece boundary).
  let mut trailing_empty = Pieces::new(FailingBuffer::new(None), 16);
  assert_eq!(
    trailing_empty.push(b"abc", PieceKind::More),
    Ok(PieceStatus::Incomplete)
  );
  assert_eq!(
    trailing_empty.push(&[], PieceKind::More),
    Err(FrameError::EmptyPiece)
  );
  assert_eq!(
    trailing_empty.push(&[], PieceKind::Final),
    Ok(PieceStatus::Complete)
  );
  assert_eq!(trailing_empty.as_slice(), b"abc");
  assert_eq!(trailing_empty.into_inner().reserve_calls, 1);
}

#[cfg(any(feature = "std", feature = "alloc"))]
#[test]
fn pieces_works_with_owned_and_borrowed_vec() {
  let mut backing = vec![0xffu8; 8];
  {
    let mut pieces = Pieces::new(&mut backing, 32);
    assert!(pieces.is_empty());
    assert_eq!(
      pieces.push(b"one ", PieceKind::More),
      Ok(PieceStatus::Incomplete)
    );
    assert_eq!(
      pieces.push(b"two", PieceKind::Final),
      Ok(PieceStatus::Complete)
    );
    assert_eq!(pieces.as_slice(), b"one two");
    pieces.reset();
    assert!(pieces.is_empty());
    assert!(!pieces.is_complete());
    assert_eq!(
      pieces.push(b"three", PieceKind::Final),
      Ok(PieceStatus::Complete)
    );
    assert_eq!(pieces.as_slice(), b"three");
  }
  assert_eq!(backing, b"three");

  let mut owned = Pieces::new(Vec::new(), 16);
  assert_eq!(
    owned.push(b"ok", PieceKind::Final),
    Ok(PieceStatus::Complete)
  );
  assert_eq!(owned.into_inner(), b"ok");
}

#[test]
fn frame_error_properties_and_can_continue() {
  for err in FrameError::ALL {
    let copied = err;
    assert_eq!(copied, err);
    assert!(!format!("{err}").is_empty());
    assert_eq!(
      err.can_continue(),
      matches!(err, FrameError::ItemTooLong | FrameError::MemoryRefused)
    );
  }
  assert!(!format!("{ReserveError}").is_empty());
}

#[test]
fn frame_read_round_trip_property_over_seeded_inputs() {
  let mut state: u64 = 0x517c_c1b7_2722_0a95;
  let mut next_byte = || {
    state = state
      .wrapping_mul(6_364_136_223_846_793_005)
      .wrapping_add(1);
    (state >> 56) as u8
  };

  for case in 0..4_000 {
    let len = (case % 24) + 1;
    let mut data = Vec::with_capacity(len);
    for _ in 0..len {
      data.push(next_byte());
    }

    if let Ok(Some(consumed)) = read_pipe_preface(&data) {
      let mut out = [0u8; 4];
      assert_eq!(write_pipe_preface(&mut out), consumed);
      assert_eq!(&out[..consumed], &data[..consumed]);
    }

    for form in [Form::Pipe, Form::Stream] {
      if let Ok(Some((header, consumed))) = Header::read(&data, form) {
        let mut out = [0u8; Header::MAX_LEN];
        let written = header.write(&mut out);
        assert_eq!(written, consumed);
        assert_eq!(&out[..written], &data[..consumed]);

        for cut in 0..consumed {
          assert_eq!(Header::read(&data[..cut], form), Ok(None));
        }

        if let Some(body) = data.get(consumed..consumed.saturating_add(header.length() as usize)) {
          if let Ok(ping) = Ping::read(body) {
            let mut b = [0u8; Ping::LEN];
            let n = ping.write(&mut b);
            assert_eq!(&b[..n], body);
          }
          if let Ok(pong) = Pong::read(body) {
            let mut b = [0u8; Pong::LEN];
            let n = pong.write(&mut b);
            assert_eq!(&b[..n], body);
          }
          if let Ok(stop) = Stop::read(body) {
            let mut b = [0u8; Stop::MAX_LEN];
            let n = stop.write(&mut b);
            assert_eq!(&b[..n], body);
          }
          if let Ok(room) = Room::read(body) {
            let mut b = [0u8; Room::MAX_LEN];
            let n = room.write(&mut b);
            assert_eq!(&b[..n], body);
          }
          if let Ok(topic) = TopicBody::read(body, form) {
            assert_eq!(topic.form(), form);
            let mut b = [0u8; TopicBody::MAX_LEN];
            let n = topic.write(&mut b);
            assert_eq!(&b[..n], body);
          }
          if let Ok(away) = Away::read(body) {
            let mut b = vec![0u8; away.encoded_len()];
            let n = away.write(&mut b).unwrap();
            assert_eq!(n, body.len());
            assert_eq!(&b[..n], body);
          }
          let end = End::read(body);
          assert_eq!(end.records(), body);
        }
      }
    }

    if let Ok(iter) = Messages::read(&data) {
      let frames: Result<Vec<_>, _> = iter.collect();
      if let Ok(frames) = frames {
        let mut out = vec![0u8; MAX_MESSAGE_LEN];
        let mut packer = Messages::new(&mut out);
        for (header, body) in frames {
          assert_eq!(packer.push(header, body), Ok(PackStatus::Added));
        }
        assert_eq!(packer.as_bytes(), data.as_slice());
      }
    }
  }
}
