//! Differential, streaming-chunk, broken-input, and memory-budget tests for `graphrpc-proto`'s
//! `frame` and `record` codecs against an independent reference model written from the wire
//! design specification and public API documentation.

#[path = "common/model.rs"]
mod model;

use core::cell::Cell;
use core::num::NonZeroU32;
use std::alloc::{GlobalAlloc, Layout, System};

use graphrpc_proto::frame::{
  Away, Buffer, End, Form, FrameError, Header, Kind, MAX_BODY, MAX_MESSAGE_LEN, Messages, Number,
  Numbers, PackStatus, PieceKind, PieceStatus, Pieces, Ping, Pong, RawNumber, ReserveError, Room,
  Side, Stop, TopicBody, read_pipe_preface, write_pipe_preface,
};
use graphrpc_proto::record::{AwayWords, Failure, Head, Hello, Hole, Path, Step, read_end};

use model::{
  ModelAwayFrame, ModelAwayWords, ModelFailure, ModelHead, ModelHeader, ModelHello, ModelHole,
  ModelKind, ModelStep, ModelTopicBody, Rng, encode_rec_bytes, encode_rec_varint, encode_varint,
  gen_model_away_words, gen_model_failure, gen_model_head, gen_model_header, gen_model_hello,
  gen_model_hole, gen_model_step, gen_model_topic_body, model_decode_path, model_decode_ping,
  model_decode_room, model_decode_stop, model_decode_ws_message, model_encode_ping,
  model_encode_room, model_encode_stop, model_read_end, model_read_pipe_preface,
  proto_encode_away_words, proto_encode_failure, proto_encode_head, proto_encode_hello,
  proto_encode_hole, proto_encode_ping, proto_encode_pong, proto_encode_room, proto_encode_step,
  proto_encode_stop,
};

// ---------------------------------------------------------------------------
// Thread-local counting global allocator (isolated from parallel test threads)
// ---------------------------------------------------------------------------

struct CountingAlloc;

thread_local! {
  static TRACKING: Cell<bool> = const { Cell::new(false) };
  static THREAD_ALLOCS: Cell<usize> = const { Cell::new(0) };
  static THREAD_LIVE: Cell<usize> = const { Cell::new(0) };
  static THREAD_PEAK: Cell<usize> = const { Cell::new(0) };
}

#[global_allocator]
static GLOBAL_ALLOC: CountingAlloc = CountingAlloc;

fn reset_thread_counters() {
  THREAD_ALLOCS.with(|c| c.set(0));
  THREAD_LIVE.with(|c| c.set(0));
  THREAD_PEAK.with(|c| c.set(0));
}

fn set_tracking(on: bool) {
  TRACKING.with(|c| c.set(on));
}

fn thread_allocs() -> usize {
  THREAD_ALLOCS.with(Cell::get)
}

fn thread_live() -> usize {
  THREAD_LIVE.with(Cell::get)
}

fn thread_peak() -> usize {
  THREAD_PEAK.with(Cell::get)
}

fn on_thread_alloc(size: usize) {
  let _ = TRACKING.try_with(|t| {
    if t.get() {
      THREAD_ALLOCS.with(|a| a.set(a.get() + 1));
      THREAD_LIVE.with(|l| {
        let now = l.get() + size;
        l.set(now);
        THREAD_PEAK.with(|p| {
          if now > p.get() {
            p.set(now);
          }
        });
      });
    }
  });
}

fn on_thread_dealloc(size: usize) {
  let _ = TRACKING.try_with(|t| {
    if t.get() {
      THREAD_LIVE.with(|l| l.set(l.get().saturating_sub(size)));
    }
  });
}

// SAFETY: Delegates directly to `std::alloc::System` with identical layout/pointers, updating only
// thread-local counters when enabled on the measuring thread.
unsafe impl GlobalAlloc for CountingAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    // SAFETY: Caller upholds `GlobalAlloc::alloc` preconditions for `System`.
    let ptr = unsafe { System.alloc(layout) };
    if !ptr.is_null() {
      on_thread_alloc(layout.size());
    }
    ptr
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    // SAFETY: Caller upholds `GlobalAlloc::alloc_zeroed` preconditions for `System`.
    let ptr = unsafe { System.alloc_zeroed(layout) };
    if !ptr.is_null() {
      on_thread_alloc(layout.size());
    }
    ptr
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    on_thread_dealloc(layout.size());
    // SAFETY: Caller upholds `GlobalAlloc::dealloc` preconditions for `System`.
    unsafe { System.dealloc(ptr, layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    // SAFETY: Caller upholds `GlobalAlloc::realloc` preconditions for `System`.
    let out = unsafe { System.realloc(ptr, layout, new_size) };
    if !out.is_null() {
      on_thread_dealloc(layout.size());
      on_thread_alloc(new_size);
    }
    out
  }
}

/// Strictly budgeted [`Buffer`] implementation for testing [`Pieces`] memory accounting.
struct BudgetedBuffer {
  buf: Vec<u8>,
  budget: usize,
  refused_calls: usize,
}

impl BudgetedBuffer {
  fn new(budget: usize) -> Self {
    Self {
      buf: Vec::new(),
      budget,
      refused_calls: 0,
    }
  }
}

impl Buffer for BudgetedBuffer {
  fn try_reserve(&mut self, additional: usize) -> Result<(), ReserveError> {
    let needed = self.buf.len().checked_add(additional).ok_or(ReserveError)?;
    if needed > self.budget {
      self.refused_calls += 1;
      return Err(ReserveError);
    }
    self.buf.try_reserve_exact(additional).map_err(|_| {
      self.refused_calls += 1;
      ReserveError
    })?;
    Ok(())
  }

  fn extend_from_slice(&mut self, bytes: &[u8]) {
    assert!(
      self.buf.len() + bytes.len() <= self.budget,
      "Pieces extended past reserved budget"
    );
    self.buf.extend_from_slice(bytes);
  }

  fn len(&self) -> usize {
    self.buf.len()
  }

  fn as_slice(&self) -> &[u8] {
    &self.buf
  }

  fn clear(&mut self) {
    self.buf.clear();
  }
}

// ---------------------------------------------------------------------------
// Streaming / chunked frame reader driver (feeds arbitrary chunk sizes)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Eq, PartialEq)]
enum StreamEvent {
  Preface,
  Frame(ModelHeader, Vec<u8>),
}

/// Feeds `wire` through `graphrpc-proto`'s preface and `Header::read` in chunks given by `splits`,
/// asserting that no read ever crosses chunk boundaries without returning `Ok(None)` first.
fn read_stream_proto(
  wire: &[u8],
  form: Form,
  expect_preface: bool,
  splits: &[usize],
) -> Result<(Vec<StreamEvent>, Vec<u8>), FrameError> {
  let mut pending: Vec<u8> = Vec::new();
  let mut events = Vec::new();
  let mut preface_done = !expect_preface;
  let mut active_header: Option<Header> = None;

  let mut offset = 0;
  let mut split_idx = 0;
  while offset < wire.len() {
    let step = if split_idx < splits.len() {
      let s = splits[split_idx];
      split_idx += 1;
      s
    } else {
      wire.len() - offset
    };
    let take = step.min(wire.len() - offset);
    pending.extend_from_slice(&wire[offset..offset + take]);
    offset += take;

    loop {
      if !preface_done {
        match read_pipe_preface(&pending)? {
          None => break,
          Some(used) => {
            assert_eq!(used, 4);
            pending.drain(..used);
            preface_done = true;
            events.push(StreamEvent::Preface);
          }
        }
      }

      if active_header.is_none() {
        match Header::read(&pending, form)? {
          None => break,
          Some((hdr, used)) => {
            assert!(used <= pending.len());
            pending.drain(..used);
            active_header = Some(hdr);
          }
        }
      }

      if let Some(hdr) = active_header {
        let body_len = hdr.length() as usize;
        if pending.len() < body_len {
          break;
        }
        let body: Vec<u8> = pending.drain(..body_len).collect();
        events.push(StreamEvent::Frame(ModelHeader::from_proto(hdr), body));
        active_header = None;
      }
    }
  }

  Ok((events, pending))
}

fn read_stream_model(
  wire: &[u8],
  form: Form,
  expect_preface: bool,
) -> Result<(Vec<StreamEvent>, Vec<u8>), FrameError> {
  let mut pos = 0;
  let mut events = Vec::new();
  if expect_preface {
    match model_read_pipe_preface(&wire[pos..])? {
      None => return Ok((events, wire[pos..].to_vec())),
      Some(used) => {
        pos += used;
        events.push(StreamEvent::Preface);
      }
    }
  }
  while pos < wire.len() {
    match ModelHeader::decode(&wire[pos..], form)? {
      None => break,
      Some((hdr, used)) => {
        let body_len = hdr.length as usize;
        if wire.len() - (pos + used) < body_len {
          // Return trailing partial frame starting at body (matching proto state where header was
          // already drained) OR let caller compare full sequences. Here we keep header + body unread
          // only for incomplete frames; for complete streams `pending` is empty.
          return Ok((events, wire[pos + used..].to_vec()));
        }
        pos += used;
        let body = wire[pos..pos + body_len].to_vec();
        pos += body_len;
        events.push(StreamEvent::Frame(hdr, body));
      }
    }
  }
  Ok((events, wire[pos..].to_vec()))
}

/// Checks full differential agreement between `graphrpc-proto` and the independent reference model
/// on a single arbitrary byte slice across all frame and record decoders.
fn assert_all_decoders_agree(bytes: &[u8]) {
  // 1. Pipe preface
  assert_eq!(
    read_pipe_preface(bytes),
    model_read_pipe_preface(bytes),
    "preface mismatch on {bytes:02x?}"
  );

  // 2. Frame headers in both forms + no-read-past-consumed check (appending sentinel octets must
  //    not change a completed header parse).
  for form in [Form::Pipe, Form::Stream] {
    let proto_hdr =
      Header::read(bytes, form).map(|opt| opt.map(|(h, n)| (ModelHeader::from_proto(h), n)));
    let model_hdr = ModelHeader::decode(bytes, form);
    assert_eq!(
      proto_hdr, model_hdr,
      "Header::read({form:?}) mismatch on {bytes:02x?}"
    );
    if let Ok(Some((_, consumed))) = proto_hdr {
      let mut extended = bytes[..consumed].to_vec();
      extended.extend_from_slice(&[0xff, 0x00, 0xaa, 0x55]);
      let proto_ext =
        Header::read(&extended, form).map(|opt| opt.map(|(h, n)| (ModelHeader::from_proto(h), n)));
      assert_eq!(
        proto_ext, proto_hdr,
        "Header::read({form:?}) read past header end on {bytes:02x?}"
      );
    }
  }

  // 3. Plain-number frame bodies
  assert_eq!(
    Ping::read(bytes).map(|p| p.payload()),
    model_decode_ping(bytes),
    "Ping::read mismatch on {bytes:02x?}"
  );
  assert_eq!(
    Pong::read(bytes).map(|p| p.payload()),
    model_decode_ping(bytes),
    "Pong::read mismatch on {bytes:02x?}"
  );
  assert_eq!(
    Stop::read(bytes).map(|s| s.code()),
    model_decode_stop(bytes),
    "Stop::read mismatch on {bytes:02x?}"
  );
  assert_eq!(
    Room::read(bytes).map(|r| r.octets()),
    model_decode_room(bytes),
    "Room::read mismatch on {bytes:02x?}"
  );
  for form in [Form::Pipe, Form::Stream] {
    assert_eq!(
      TopicBody::read(bytes, form).map(ModelTopicBody::from_proto),
      ModelTopicBody::decode(bytes, form),
      "TopicBody::read({form:?}) mismatch on {bytes:02x?}"
    );
  }
  assert_eq!(
    Away::read(bytes).map(ModelAwayFrame::from_proto),
    ModelAwayFrame::decode(bytes),
    "Away::read mismatch on {bytes:02x?}"
  );
  assert_eq!(End::read(bytes).records(), bytes);

  // 4. WebSocket packed Messages
  let proto_ws = Messages::read(bytes).and_then(|iter| {
    iter
      .map(|r| r.map(|(h, b)| (ModelHeader::from_proto(h), b.to_vec())))
      .collect::<Result<Vec<_>, _>>()
  });
  let model_ws = model_decode_ws_message(bytes);
  assert_eq!(
    proto_ws,
    model_ws,
    "Messages::read mismatch on len={}",
    bytes.len()
  );

  // 5. Record bodies: Hello (both sides), Head, Step, Hole, Path, Failure, AwayWords, End
  for side in [Side::Client, Side::Server] {
    assert_eq!(
      Hello::read(bytes, side).map(ModelHello::from_proto),
      ModelHello::decode(bytes, side),
      "Hello::read({side:?}) mismatch on {bytes:02x?}"
    );
  }
  assert_eq!(
    Head::read(bytes).map(ModelHead::from_proto),
    ModelHead::decode(bytes),
    "Head::read mismatch on {bytes:02x?}"
  );
  assert_eq!(
    Step::read(bytes).map(ModelStep::from_proto),
    ModelStep::decode(bytes),
    "Step::read mismatch on {bytes:02x?}"
  );
  assert_eq!(
    Hole::read(bytes).map(ModelHole::from_proto),
    ModelHole::decode(bytes),
    "Hole::read mismatch on {bytes:02x?}"
  );
  assert_eq!(
    Path::read(bytes).map(|p| p.iter().collect::<Vec<_>>()),
    model_decode_path(bytes),
    "Path::read mismatch on {bytes:02x?}"
  );
  assert_eq!(
    Failure::read(bytes).map(ModelFailure::from_proto),
    ModelFailure::decode(bytes),
    "Failure::read mismatch on {bytes:02x?}"
  );
  assert_eq!(
    ModelAwayWords::from_proto(AwayWords::read(bytes)),
    ModelAwayWords::decode(bytes),
    "AwayWords::read mismatch on {bytes:02x?}"
  );
  assert_eq!(
    read_end(bytes),
    model_read_end(bytes),
    "read_end mismatch on {bytes:02x?}"
  );
}

// ---------------------------------------------------------------------------
// Test 1: Random frame model differential equivalence (encode + decode)
// ---------------------------------------------------------------------------

#[test]
fn frame_model_encode_decode_differential_fixed_seed() {
  let mut rng = Rng::new(0x1f2e_3d4c_5b6a_7988);

  // Exhaustive kind classification (all 256 octets)
  for raw in 0u8..=255 {
    assert_eq!(
      Kind::from_raw(raw).map(ModelKind::from_proto),
      ModelKind::from_raw(raw),
      "Kind::from_raw({raw:#04x})"
    );
  }

  // Pipe preface
  let mut pref = [0u8; 4];
  assert_eq!(write_pipe_preface(&mut pref), 4);
  assert_eq!(model_read_pipe_preface(&pref), Ok(Some(4)));
  assert_eq!(read_pipe_preface(&pref), Ok(Some(4)));

  // Random headers in Pipe and Stream forms
  for _ in 0..2_000 {
    for form in [Form::Pipe, Form::Stream] {
      let mh = gen_model_header(&mut rng, form, MAX_BODY);
      let model_bytes = mh.encode();
      let proto_hdr = mh.to_proto();
      let mut proto_buf = [0u8; Header::MAX_LEN];
      let n = proto_hdr.write(&mut proto_buf);
      assert_eq!(n, proto_hdr.encoded_len());
      assert_eq!(&proto_buf[..n], model_bytes.as_slice());

      assert_eq!(
        Header::read(&model_bytes, form).map(|o| o.map(|(h, c)| (ModelHeader::from_proto(h), c))),
        Ok(Some((mh, n)))
      );
      assert_eq!(
        ModelHeader::decode(&proto_buf[..n], form),
        Ok(Some((mh, n)))
      );
    }
  }

  // Random plain-number bodies
  for _ in 0..1_000 {
    let mut payload = [0u8; 8];
    for b in &mut payload {
      *b = rng.next_u8();
    }
    let m_ping = model_encode_ping(payload);
    assert_eq!(proto_encode_ping(payload), m_ping);
    assert_eq!(proto_encode_pong(payload), m_ping);
    assert_eq!(Ping::read(&m_ping).map(|p| p.payload()), Ok(payload));
    assert_eq!(Pong::read(&m_ping).map(|p| p.payload()), Ok(payload));

    let code = rng.gen_u32_interesting();
    let m_stop = model_encode_stop(code);
    assert_eq!(proto_encode_stop(code), m_stop);
    assert_eq!(Stop::read(&m_stop).map(|s| s.code()), Ok(code));

    let room = NonZeroU32::new(rng.gen_u32_interesting().max(1)).unwrap();
    let m_room = model_encode_room(room);
    assert_eq!(proto_encode_room(room), m_room);
    assert_eq!(Room::read(&m_room).map(|r| r.octets()), Ok(room));

    for form in [Form::Pipe, Form::Stream] {
      let mt = gen_model_topic_body(&mut rng, form);
      let m_bytes = mt.encode();
      let mut p_buf = [0u8; TopicBody::MAX_LEN];
      let pn = mt.to_proto().write(&mut p_buf);
      assert_eq!(&p_buf[..pn], m_bytes.as_slice());
      assert_eq!(
        TopicBody::read(&m_bytes, form).map(ModelTopicBody::from_proto),
        Ok(mt)
      );
    }

    let highest = rng.gen_u64_interesting(62);
    let away_code = rng.gen_u32_interesting();
    let trailing = rng.gen_bytes(32);
    let ma = ModelAwayFrame {
      highest,
      code: away_code,
      records: trailing.clone(),
    };
    let m_bytes = ma.encode();
    let pa = Away::with_records(Number::new(highest).unwrap(), away_code, &trailing);
    let mut p_buf = vec![0u8; pa.encoded_len()];
    let pn = pa.write(&mut p_buf).unwrap();
    assert_eq!(&p_buf[..pn], m_bytes.as_slice());
    assert_eq!(Away::read(&m_bytes).map(ModelAwayFrame::from_proto), Ok(ma));
  }

  // Random packed WebSocket Messages
  for _ in 0..200 {
    let mut out = vec![0u8; MAX_MESSAGE_LEN];
    let mut packer = Messages::new(&mut out);
    let mut expected = Vec::new();
    let mut raw_model = Vec::new();
    let count = 1 + rng.gen_range(12);
    for _ in 0..count {
      let mh = gen_model_header(&mut rng, Form::Pipe, 2048);
      let body = (0..mh.length as usize)
        .map(|_| rng.next_u8())
        .collect::<Vec<_>>();
      let encoded_hdr = mh.encode();
      let frame_len = encoded_hdr.len() + body.len();
      let status = packer.push(mh.to_proto(), &body).unwrap();
      if raw_model.len() + frame_len <= MAX_MESSAGE_LEN {
        assert_eq!(status, PackStatus::Added);
        raw_model.extend_from_slice(&encoded_hdr);
        raw_model.extend_from_slice(&body);
        expected.push((mh, body));
      } else {
        assert_eq!(status, PackStatus::Full);
      }
    }
    assert_eq!(packer.as_bytes(), raw_model.as_slice());
    let decoded_proto: Vec<_> = Messages::read(packer.as_bytes())
      .unwrap()
      .map(|r| r.map(|(h, b)| (ModelHeader::from_proto(h), b.to_vec())))
      .collect::<Result<_, _>>()
      .unwrap();
    let decoded_model = model_decode_ws_message(packer.as_bytes()).unwrap();
    assert_eq!(decoded_proto, expected);
    assert_eq!(decoded_model, expected);
  }
}

// ---------------------------------------------------------------------------
// Test 2: Random record model differential equivalence (encode + decode)
// ---------------------------------------------------------------------------

#[test]
fn record_model_encode_decode_differential_fixed_seed() {
  let mut rng = Rng::new(0xdead_beef_cafe_1234);

  for _ in 0..500 {
    for side in [Side::Client, Side::Server] {
      let mh = gen_model_hello(&mut rng, side);
      let m_bytes = mh.encode();
      let p_bytes = proto_encode_hello(&mh, side);
      assert_eq!(p_bytes, m_bytes, "Hello({side:?}) octets differ for {mh:?}");
      assert_eq!(
        Hello::read(&m_bytes, side).map(ModelHello::from_proto),
        Ok(mh.clone())
      );
      assert_eq!(ModelHello::decode(&p_bytes, side), Ok(mh));
    }

    let head = gen_model_head(&mut rng);
    let m_bytes = head.encode();
    let p_bytes = proto_encode_head(&head);
    assert_eq!(p_bytes, m_bytes, "Head octets differ for {head:?}");
    assert_eq!(
      Head::read(&m_bytes).map(ModelHead::from_proto),
      Ok(head.clone())
    );
    assert_eq!(ModelHead::decode(&p_bytes), Ok(head));

    let step = gen_model_step(&mut rng);
    let m_bytes = step.encode();
    let p_bytes = proto_encode_step(&step);
    assert_eq!(p_bytes, m_bytes, "Step octets differ for {step:?}");
    assert_eq!(
      Step::read(&m_bytes).map(ModelStep::from_proto),
      Ok(step.clone())
    );
    assert_eq!(ModelStep::decode(&p_bytes), Ok(step));

    let hole = gen_model_hole(&mut rng);
    let m_bytes = hole.encode();
    let p_bytes = proto_encode_hole(&hole);
    assert_eq!(p_bytes, m_bytes, "Hole octets differ for {hole:?}");
    assert_eq!(
      Hole::read(&m_bytes).map(ModelHole::from_proto),
      Ok(hole.clone())
    );
    assert_eq!(ModelHole::decode(&p_bytes), Ok(hole));

    let fail = gen_model_failure(&mut rng);
    let m_bytes = fail.encode();
    let p_bytes = proto_encode_failure(&fail);
    assert_eq!(p_bytes, m_bytes, "Failure octets differ for {fail:?}");
    assert_eq!(
      Failure::read(&m_bytes).map(ModelFailure::from_proto),
      Ok(fail.clone())
    );
    assert_eq!(ModelFailure::decode(&p_bytes), Ok(fail));

    let away = gen_model_away_words(&mut rng);
    let m_bytes = away.encode();
    let p_bytes = proto_encode_away_words(&away);
    assert_eq!(p_bytes, m_bytes, "AwayWords octets differ for {away:?}");
    assert_eq!(ModelAwayWords::from_proto(AwayWords::read(&m_bytes)), away);
    assert_eq!(ModelAwayWords::decode(&p_bytes), away);
  }
}

// ---------------------------------------------------------------------------
// Test 3: Chunked / streaming invariance across arbitrary piece splits
// ---------------------------------------------------------------------------

#[test]
fn chunked_streaming_delivery_matches_single_slice_for_all_splits() {
  let mut rng = Rng::new(0x51a7_c0de_2027_0102);

  for form in [Form::Pipe, Form::Stream] {
    let expect_preface = form == Form::Pipe;
    for case in 0..80 {
      let mut wire = Vec::new();
      if expect_preface {
        let mut pref = [0u8; 4];
        write_pipe_preface(&mut pref);
        wire.extend_from_slice(&pref);
      }

      let frame_count = 1 + (case % 8);
      for _ in 0..frame_count {
        let mh = gen_model_header(&mut rng, form, 256);
        wire.extend_from_slice(&mh.encode());
        for _ in 0..mh.length {
          wire.push(rng.next_u8());
        }
      }

      let one_shot_proto = read_stream_proto(&wire, form, expect_preface, &[wire.len()]).unwrap();
      let one_shot_model = read_stream_model(&wire, form, expect_preface).unwrap();
      assert_eq!(one_shot_proto, one_shot_model);
      assert!(one_shot_proto.1.is_empty());

      // 1-byte chunks
      let by_one = read_stream_proto(&wire, form, expect_preface, &vec![1; wire.len()]).unwrap();
      assert_eq!(by_one, one_shot_proto, "1-byte split diverged on {form:?}");

      // Fixed small chunk sizes (2, 3, 5, 7, 13, 17 bytes)
      for chunk_size in [2usize, 3, 5, 7, 13, 17] {
        let splits = vec![chunk_size; wire.len().div_ceil(chunk_size)];
        let chunked = read_stream_proto(&wire, form, expect_preface, &splits).unwrap();
        assert_eq!(
          chunked, one_shot_proto,
          "{chunk_size}-byte split diverged on {form:?}"
        );
      }

      // Random irregular splits (including 0-byte empty reads)
      for _ in 0..8 {
        let mut splits = Vec::new();
        let mut rem = wire.len();
        while rem > 0 {
          let s = rng.gen_range(12);
          splits.push(s);
          rem = rem.saturating_sub(s);
        }
        let chunked = read_stream_proto(&wire, form, expect_preface, &splits).unwrap();
        assert_eq!(chunked, one_shot_proto, "random split diverged on {form:?}");
      }

      // Error equivalence under 1-byte chunks: flip a header byte to produce an invalid frame
      // after the first valid frame, and confirm 1-byte streaming returns the exact same error.
      if let Some(StreamEvent::Frame(first_hdr, _)) = one_shot_proto
        .0
        .iter()
        .find(|e| matches!(e, StreamEvent::Frame(..)))
      {
        let start = if expect_preface { 4 } else { 0 };
        let mut bad_wire = wire.clone();
        bad_wire[start] = 0x00; // InvalidKind
        let e_one = read_stream_proto(&bad_wire, form, expect_preface, &[bad_wire.len()]);
        let e_byte = read_stream_proto(&bad_wire, form, expect_preface, &vec![1; bad_wire.len()]);
        assert_eq!(e_one, Err(FrameError::InvalidKind));
        assert_eq!(e_byte, e_one);

        // Over-limit length varint (MAX_BODY + 1 = 16385) must reject identically in 1-byte chunks
        let _ = first_hdr;
        let mut too_long = Vec::new();
        if expect_preface {
          too_long.extend_from_slice(&[0x00, 0x67, 0x72, 0x70]);
        }
        too_long.push(Kind::Item.to_raw());
        if form == Form::Pipe {
          encode_varint(2, &mut too_long);
        }
        encode_varint((MAX_BODY as u64) + 1, &mut too_long);
        let tl_one = read_stream_proto(&too_long, form, expect_preface, &[too_long.len()]);
        let tl_byte = read_stream_proto(&too_long, form, expect_preface, &vec![1; too_long.len()]);
        assert_eq!(tl_one, Err(FrameError::TooLong));
        assert_eq!(tl_byte, tl_one);
      }
    }
  }
}

// ---------------------------------------------------------------------------
// Test 4: Broken inputs (every prefix, single-octet flips, lying lengths,
//         nesting, duplicates, unknown fields/kinds, boundary varints)
// ---------------------------------------------------------------------------

#[test]
fn broken_inputs_prefixes_flips_lying_lengths_duplicates_unknowns_and_nesting() {
  let mut rng = Rng::new(0x7777_8888_9999_aaaa);

  // Build a rich corpus of valid encoded frames & records first.
  let mut corpus: Vec<Vec<u8>> = Vec::new();
  corpus.push(vec![0x00, 0x67, 0x72, 0x70]);
  for _ in 0..40 {
    for form in [Form::Pipe, Form::Stream] {
      corpus.push(gen_model_header(&mut rng, form, 64).encode());
      corpus.push(gen_model_topic_body(&mut rng, form).encode());
    }
    corpus.push(gen_model_hello(&mut rng, Side::Client).encode());
    corpus.push(gen_model_hello(&mut rng, Side::Server).encode());
    corpus.push(gen_model_head(&mut rng).encode());
    corpus.push(gen_model_step(&mut rng).encode());
    corpus.push(gen_model_hole(&mut rng).encode());
    corpus.push(gen_model_failure(&mut rng).encode());
    corpus.push(gen_model_away_words(&mut rng).encode());
  }

  // A. Every strict prefix AND every single-octet bit/value flip on the entire corpus.
  for item in &corpus {
    for cut in 0..=item.len() {
      assert_all_decoders_agree(&item[..cut]);
    }
    for i in 0..item.len() {
      for delta in [0x01u8, 0x80, 0xff] {
        let mut flipped = item.clone();
        flipped[i] ^= delta;
        assert_all_decoders_agree(&flipped);
      }
      // Also zeroing and setting to 0x80 (dangling continuation bit)
      for replacement in [0x00u8, 0x80] {
        let mut mutated = item.clone();
        mutated[i] = replacement;
        assert_all_decoders_agree(&mutated);
      }
    }
  }

  // B. Lying lengths: length field claims far more octets than available (up to u32::MAX),
  //    or claims 0 with trailing garbage, inside headers, records, steps, holes, and WS messages.
  let lying_lengths: &[u64] = &[
    1,
    2,
    127,
    128,
    16_384,
    16_385,
    32_768,
    65_536,
    u32::MAX as u64,
  ];
  for &claimed in lying_lengths {
    // Lying length in Pipe & Stream headers
    for form in [Form::Pipe, Form::Stream] {
      let mut h = vec![Kind::Item.to_raw()];
      if form == Form::Pipe {
        encode_varint(2, &mut h);
      }
      encode_varint(claimed, &mut h);
      assert_all_decoders_agree(&h);
      h.push(0xaa);
      assert_all_decoders_agree(&h);
    }

    // Lying length inside a record bytes field (e.g. Hello flavor, Head for_whom/step, Fail text)
    for tag in [1u32, 4, 6, 10, 11, 64, 65] {
      let mut rec = Vec::new();
      encode_varint(((tag as u64) << 3) | 2, &mut rec);
      encode_varint(claimed, &mut rec);
      assert_all_decoders_agree(&rec);
      rec.extend_from_slice(&[1, 2, 3]);
      assert_all_decoders_agree(&rec);

      // Same behind HELLO version 1
      let mut hello_rec = vec![1];
      hello_rec.extend_from_slice(&rec);
      assert_all_decoders_agree(&hello_rec);
    }
  }

  // C. Duplicates, non-ascending tags, wrong wire types, tag 0, invalid bools (0, 2, u32::MAX),
  //    plus missing-word vs unknown-word precedence and side-rule vs unknown-word precedence.
  let mut adversarial: Vec<Vec<u8>> = Vec::new();

  // Hello: unknown tag < 64 combined with a side violation or minimum violation, and unknown
  // tag < 64 combined with a syntax error.
  {
    // Client HELLO with server-only tag 7 (request) AND unknown tag 50
    let mut c_side_and_unk = vec![1];
    encode_rec_varint(7, 65_536, &mut c_side_and_unk);
    encode_rec_varint(50, 1, &mut c_side_and_unk);
    adversarial.push(c_side_and_unk);

    // Server HELLO missing required flavor AND unknown tag 50
    let mut s_no_flavor_and_unk = vec![1];
    encode_rec_varint(50, 1, &mut s_no_flavor_and_unk);
    adversarial.push(s_no_flavor_and_unk);

    // Server HELLO with room below 65_536 AND unknown tag 50
    let mut s_min_and_unk = vec![1];
    encode_rec_bytes(1, b"groto/1", &mut s_min_and_unk);
    encode_rec_varint(3, 65_535, &mut s_min_and_unk);
    encode_rec_varint(50, 1, &mut s_min_and_unk);
    adversarial.push(s_min_and_unk);

    // Client HELLO with two flavors AND unknown tag 50
    let mut c_two_flavors_and_unk = vec![1];
    encode_rec_bytes(1, b"groto/1", &mut c_two_flavors_and_unk);
    encode_rec_bytes(1, b"json/1", &mut c_two_flavors_and_unk);
    encode_rec_varint(50, 1, &mut c_two_flavors_and_unk);
    adversarial.push(c_two_flavors_and_unk);

    // Client HELLO with valid flavor AND unknown tags 50 and 60 (lowest unknown = 50)
    let mut c_two_unk = vec![1];
    encode_rec_bytes(1, b"groto/1", &mut c_two_unk);
    encode_rec_varint(50, 1, &mut c_two_unk);
    encode_rec_varint(60, 2, &mut c_two_unk);
    adversarial.push(c_two_unk);

    // Step with missing method AND unknown tag 50 (standalone Step::read AND inside Head::read)
    let mut step_no_method_unk = Vec::new();
    encode_rec_varint(50, 1, &mut step_no_method_unk);
    adversarial.push(step_no_method_unk.clone());
    let mut head_step_no_method_unk = Vec::new();
    encode_rec_bytes(11, &step_no_method_unk, &mut head_step_no_method_unk);
    adversarial.push(head_step_no_method_unk);

    // Hole with missing fields / empty `into` AND unknown tag 40 (standalone AND inside Step/Head)
    let mut hole_empty_into_unk = Vec::new();
    encode_rec_bytes(1, &[], &mut hole_empty_into_unk);
    encode_rec_varint(2, 0, &mut hole_empty_into_unk);
    encode_rec_bytes(3, &[], &mut hole_empty_into_unk);
    encode_rec_varint(40, 1, &mut hole_empty_into_unk);
    adversarial.push(hole_empty_into_unk.clone());

    let mut hole_missing_step_unk = Vec::new();
    encode_rec_bytes(1, &[1], &mut hole_missing_step_unk);
    encode_rec_varint(40, 1, &mut hole_missing_step_unk);
    adversarial.push(hole_missing_step_unk.clone());

    // Head with conflicting subjects (method + blobOf) AND unknown tag 50
    let mut head_conflict_unk = Vec::new();
    encode_rec_varint(1, 4, &mut head_conflict_unk);
    encode_rec_varint(8, 2, &mut head_conflict_unk);
    encode_rec_varint(50, 1, &mut head_conflict_unk);
    adversarial.push(head_conflict_unk);

    // Head with unknown tag 50 in step 0 AND malformed path in step 1 (syntax error in step 1
    // must beat UnknownWord in step 0!)
    let mut bad_path_hole = Vec::new();
    encode_rec_bytes(1, &[0], &mut bad_path_hole); // tag 0 in path -> Protocol!
    encode_rec_varint(2, 0, &mut bad_path_hole);
    encode_rec_bytes(3, &[], &mut bad_path_hole);
    let step_with_bad_hole = ModelStep {
      method: 4,
      silent: false,
      holes: vec![bad_path_hole],
    }
    .encode();
    let mut head_unk0_bad1 = Vec::new();
    encode_rec_bytes(11, &step_no_method_unk, &mut head_unk0_bad1);
    encode_rec_bytes(11, &step_with_bad_hole, &mut head_unk0_bad1);
    adversarial.push(head_unk0_bad1);

    // Head with unknown tag 50 in head AND unknown tag 40 in step 0 -> head wins!
    let mut step_with_unk40 = Vec::new();
    encode_rec_varint(1, 4, &mut step_with_unk40);
    encode_rec_varint(40, 1, &mut step_with_unk40);
    let mut head_unk50_step_unk40 = Vec::new();
    encode_rec_bytes(11, &step_with_unk40, &mut head_unk50_step_unk40);
    encode_rec_varint(50, 1, &mut head_unk50_step_unk40);
    adversarial.push(head_unk50_step_unk40);

    // Step with unknown tag 50 in step AND unknown tag 40 in hole 0 -> step wins!
    let mut step_unk50_hole_unk40 = Vec::new();
    encode_rec_varint(1, 4, &mut step_unk50_hole_unk40);
    encode_rec_bytes(3, &hole_empty_into_unk, &mut step_unk50_hole_unk40);
    encode_rec_varint(50, 1, &mut step_unk50_hole_unk40);
    adversarial.push(step_unk50_hole_unk40);

    // Head with unknown tag >= 64 (64, 65, 1000, max 29-bit tag) in Hello, Head, Step, Hole,
    // Fail, End, AwayWords — must all be skipped cleanly!
    let mut high_tag_head = Vec::new();
    encode_rec_varint(1, 4, &mut high_tag_head);
    encode_rec_varint(65, u64::MAX, &mut high_tag_head);
    encode_rec_bytes(1000, b"ignored", &mut high_tag_head);
    encode_rec_varint((1 << 29) - 1, 0, &mut high_tag_head);
    adversarial.push(high_tag_head);

    // AwayWords: valid fields followed by unknown fields, followed by truncated / descending
    // / bad-type records (must preserve decoded prefix before first unreadable record).
    let mut away_partial = Vec::new();
    encode_rec_varint(3, 500, &mut away_partial);
    encode_rec_varint(5, 99, &mut away_partial); // unknown tag 5 skipped
    encode_rec_varint(6, 42, &mut away_partial);
    encode_rec_bytes(10, b"draining", &mut away_partial);
    encode_rec_bytes(11, b"groto/1", &mut away_partial);
    encode_rec_bytes(11, b"json/1", &mut away_partial);
    // Append a descending tag 3 after tag 11: must stop here and keep all preceding fields
    let mut away_desc = away_partial.clone();
    encode_rec_varint(3, 1, &mut away_desc);
    adversarial.push(away_desc);
    // Append a truncated bytes record after valid fields
    let mut away_trunc = away_partial;
    encode_varint((12 << 3) | 2, &mut away_trunc);
    encode_varint(100, &mut away_trunc);
    away_trunc.extend_from_slice(b"short");
    adversarial.push(away_trunc);

    // Failure with unknown tag < 64 (must be skipped, NOT UnknownWord!)
    let mut fail_unk_low = Vec::new();
    encode_rec_varint(1, 2, &mut fail_unk_low);
    encode_rec_varint(50, u64::MAX, &mut fail_unk_low);
    encode_rec_bytes(51, b"future", &mut fail_unk_low);
    adversarial.push(fail_unk_low);

    // End with unknown tags < 64 and >= 64 (must be skipped cleanly!)
    let mut end_unk = Vec::new();
    encode_rec_varint(1, 0, &mut end_unk);
    encode_rec_bytes(63, b"future-low", &mut end_unk);
    encode_rec_varint(64, u64::MAX, &mut end_unk);
    adversarial.push(end_unk);

    // Hello with unknown version (0, 2, u32::MAX) followed by GARBAGE bytes: Version must win!
    for v in [0u64, 2, 99, u32::MAX as u64] {
      let mut bad_ver = Vec::new();
      encode_varint(v, &mut bad_ver);
      bad_ver.extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 0xff]);
      adversarial.push(bad_ver);
    }
  }

  // Duplicate non-list known tags in Hello, Head, Step, Hole, Failure, AwayWords
  {
    let mut dup_hello = vec![1];
    encode_rec_bytes(1, b"groto/1", &mut dup_hello);
    encode_rec_varint(2, 64, &mut dup_hello);
    encode_rec_varint(2, 64, &mut dup_hello);
    adversarial.push(dup_hello);

    let mut dup_head = Vec::new();
    encode_rec_varint(1, 4, &mut dup_head);
    encode_rec_varint(1, 4, &mut dup_head);
    adversarial.push(dup_head);

    let mut dup_fail = Vec::new();
    encode_rec_varint(1, 2, &mut dup_fail);
    encode_rec_varint(3, 10, &mut dup_fail);
    encode_rec_varint(3, 20, &mut dup_fail);
    adversarial.push(dup_fail);

    let mut dup_away = Vec::new();
    encode_rec_varint(3, 10, &mut dup_away);
    encode_rec_varint(3, 20, &mut dup_away);
    encode_rec_varint(6, 9, &mut dup_away);
    adversarial.push(dup_away);

    // Duplicate UNKNOWN tag (>= 64 and < 64) MUST be allowed syntactically (spec 5.1:
    // "of an unknown one nobody knows whether it is").
    let mut dup_unk_skip = Vec::new();
    encode_rec_varint(1, 4, &mut dup_unk_skip);
    encode_rec_varint(70, 1, &mut dup_unk_skip);
    encode_rec_varint(70, 2, &mut dup_unk_skip);
    adversarial.push(dup_unk_skip);

    let mut dup_unk_refuse = Vec::new();
    encode_rec_varint(1, 4, &mut dup_unk_refuse);
    encode_rec_varint(50, 1, &mut dup_unk_refuse);
    encode_rec_varint(50, 2, &mut dup_unk_refuse);
    adversarial.push(dup_unk_refuse);

    // Duplicate unknown tag with mixed wire types (0 then 2) — still allowed by spec 5.1!
    let mut dup_unk_mixed = Vec::new();
    encode_rec_varint(1, 4, &mut dup_unk_mixed);
    encode_rec_varint(80, 99, &mut dup_unk_mixed);
    encode_rec_bytes(80, b"hi", &mut dup_unk_mixed);
    adversarial.push(dup_unk_mixed);
  }

  // Invalid yes-values (0, 2, u32::MAX) on boolean tags
  for bad_yes in [0u64, 2, 128, u32::MAX as u64] {
    let mut h = Vec::new();
    encode_rec_varint(1, 4, &mut h);
    encode_rec_varint(3, bad_yes, &mut h);
    adversarial.push(h);

    let mut f = Vec::new();
    encode_rec_varint(1, 2, &mut f);
    encode_rec_varint(2, bad_yes, &mut f);
    adversarial.push(f);
  }

  // Descending tags, tag 0, forbidden wire types (1, 3, 4, 5, 6, 7), wrong wire type for known tag
  for wt in 0u64..8 {
    let mut zero_tag = Vec::new();
    encode_varint(wt, &mut zero_tag);
    zero_tag.push(1);
    adversarial.push(zero_tag);

    let mut bad_wt = Vec::new();
    encode_varint((1 << 3) | wt, &mut bad_wt);
    bad_wt.push(1);
    adversarial.push(bad_wt);
  }

  // Unknown tag < 64 vs syntax error precedence, and nested Step -> Hole unknown words & nesting
  {
    // Head has unknown tag 50 AND a trailing truncated record -> Protocol must beat UnknownWord!
    let mut unk_then_trunc = Vec::new();
    encode_rec_varint(1, 4, &mut unk_then_trunc);
    encode_rec_varint(50, 7, &mut unk_then_trunc);
    encode_varint((65 << 3) | 2, &mut unk_then_trunc);
    encode_varint(10, &mut unk_then_trunc); // truncated!
    adversarial.push(unk_then_trunc);

    // Head has unknown tag 50 AND missing method -> UnknownWord(50) beats missing-method Protocol!
    let mut unk_no_method = Vec::new();
    encode_rec_varint(50, 7, &mut unk_no_method);
    adversarial.push(unk_no_method);

    // Nested chain: step 0 clean, step 1 has hole 0 clean and hole 1 with unknown tag 42
    let clean_hole = ModelHole {
      into: vec![1, 2],
      step: 0,
      from: vec![3],
    }
    .encode();
    let mut unk_hole = clean_hole.clone();
    encode_rec_varint(42, 1, &mut unk_hole);

    let step0 = ModelStep {
      method: 4,
      silent: false,
      holes: vec![],
    }
    .encode();
    let step1 = ModelStep {
      method: 8,
      silent: true,
      holes: vec![clean_hole, unk_hole],
    }
    .encode();
    let mut chain_unk_hole = Vec::new();
    encode_rec_bytes(11, &step0, &mut chain_unk_hole);
    encode_rec_bytes(11, &step1, &mut chain_unk_hole);
    adversarial.push(chain_unk_hole);

    // Deeply nested / large-count chains: 20 steps and 70 holes (section 7 limits are 16 & 64 at
    // connection/execution layer, while record codec reads arbitrary valid steps/holes under 16 KiB).
    let tiny_hole = ModelHole {
      into: vec![1],
      step: 0,
      from: vec![],
    }
    .encode();
    let big_step = ModelStep {
      method: 4,
      silent: false,
      holes: vec![tiny_hole; 70],
    }
    .encode();
    adversarial.push(big_step.clone());

    let mut twenty_steps = Vec::new();
    for _ in 0..20 {
      encode_rec_bytes(11, &step0, &mut twenty_steps);
    }
    adversarial.push(twenty_steps);

    // Self-nested bytes inside unknown tag >= 64 (multiple levels of length-prefixed records)
    let mut nested = vec![0x01, 0x02];
    for depth in 0..32u32 {
      let mut outer = Vec::new();
      encode_rec_bytes(64 + depth, &nested, &mut outer);
      nested = outer;
    }
    adversarial.push(nested);
  }

  // Unknown kinds with/without pass-over bit and non-canonical varints at every bit width
  for raw_kind in [0x00u8, 0x80, 0x81, 0x91, 0x12, 0x7f, 0x92, 0xff] {
    // Non-canonical zero (0x80, 0x00) in number and length positions
    adversarial.push(vec![raw_kind, 0x80, 0x00, 0x00]);
    adversarial.push(vec![raw_kind, 0x00, 0x80, 0x00]);
    // 62-bit overflow (1 << 62) in pipe number
    adversarial.push(vec![
      raw_kind, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x40, 0x00,
    ]);
    // 32-bit overflow (1 << 32) in length
    adversarial.push(vec![raw_kind, 0x00, 0x80, 0x80, 0x80, 0x80, 0x10]);
  }

  for case in &adversarial {
    assert_all_decoders_agree(case);
  }

  // D. Seeded pure-random broken inputs (0..=128 bytes)
  for case in 0..2_000 {
    let len = case % 129;
    let bytes: Vec<u8> = (0..len).map(|_| rng.next_u8()).collect();
    assert_all_decoders_agree(&bytes);
  }
}

// ---------------------------------------------------------------------------
// Test 5: Counting-allocator memory bounds on codecs and Pieces reassembly
// ---------------------------------------------------------------------------

#[test]
fn codecs_allocate_zero_heap_and_pieces_respects_counting_allocator_budget() {
  let mut rng = Rng::new(0x0000_abcd_ef01_2345);

  // Build valid inputs and broken inputs up front before measuring decoder allocations.
  let valid_hello_c = proto_encode_hello(&gen_model_hello(&mut rng, Side::Client), Side::Client);
  let valid_hello_s = proto_encode_hello(&gen_model_hello(&mut rng, Side::Server), Side::Server);
  let valid_head = proto_encode_head(&gen_model_head(&mut rng));
  let valid_fail = proto_encode_failure(&gen_model_failure(&mut rng));
  let valid_away = proto_encode_away_words(&gen_model_away_words(&mut rng));
  let valid_hdr = gen_model_header(&mut rng, Form::Pipe, 512).encode();
  let broken_lying: Vec<u8> = {
    let mut b = vec![1];
    encode_varint((11 << 3) | 2, &mut b);
    encode_varint(u32::MAX as u64, &mut b);
    b.extend_from_slice(&[0xde, 0xad, 0xbe, 0xef]);
    b
  };
  let over_ws = vec![0u8; MAX_MESSAGE_LEN + 1];

  // Zero-allocation law: every frame & record decoder borrows slices and must perform 0 heap
  // allocations, even on malformed or lying-length inputs.
  reset_thread_counters();
  set_tracking(true);
  for _ in 0..50 {
    let _ = read_pipe_preface(&valid_hdr);
    let _ = Header::read(&valid_hdr, Form::Pipe);
    let _ = Header::read(&valid_hdr, Form::Stream);
    let _ = Hello::read(&valid_hello_c, Side::Client);
    let _ = Hello::read(&valid_hello_s, Side::Server);
    let _ = Head::read(&valid_head);
    let _ = Failure::read(&valid_fail);
    let _ = AwayWords::read(&valid_away);
    let _ = read_end(&[]);
    let _ = Hello::read(&broken_lying, Side::Client);
    let _ = Head::read(&broken_lying);
    let _ = Failure::read(&broken_lying);
    let _ = AwayWords::read(&broken_lying);
    let _ = read_end(&broken_lying);
    assert_eq!(
      Messages::read(&over_ws).err(),
      Some(FrameError::MessageTooLong)
    );
  }
  set_tracking(false);
  assert_eq!(
    thread_allocs(),
    0,
    "frame/record decoders must not allocate on the heap (saw {} allocations)",
    thread_allocs()
  );

  // Budgeted Pieces reassembly: thread live/peak bytes stay bounded by budget, oversized items
  // return ItemTooLong before reserving memory, and memory refusal returns MemoryRefused cleanly
  // while leaving assembled octets intact.
  let piece_payloads: Vec<Vec<u8>> = (0..40)
    .map(|step| {
      let piece_len = if step % 9 == 0 {
        0
      } else {
        1 + rng.gen_range(96)
      };
      vec![0x42u8; piece_len]
    })
    .collect();

  for budget in [0usize, 16, 64, 512, 4096] {
    let limit = budget.saturating_add(128);
    let mut assembled = Vec::with_capacity(budget);
    let mut completed = false;

    reset_thread_counters();
    set_tracking(true);
    let mut pieces = Pieces::new(BudgetedBuffer::new(budget), limit);

    for (step, data) in piece_payloads.iter().enumerate() {
      let piece_len = data.len();
      let kind = if step % 11 == 10 {
        PieceKind::Final
      } else {
        PieceKind::More
      };
      let allocs_before = thread_allocs();
      let res = pieces.push(data, kind);
      let allocs_after = thread_allocs();

      if completed {
        assert_eq!(res, Err(FrameError::AlreadyComplete));
      } else if piece_len == 0 && kind == PieceKind::More {
        assert_eq!(res, Err(FrameError::EmptyPiece));
      } else if assembled.len() + piece_len > limit {
        assert_eq!(res, Err(FrameError::ItemTooLong));
        assert_eq!(pieces.as_slice(), assembled.as_slice());
        // ItemTooLong must check limit BEFORE calling try_reserve / allocating.
        assert_eq!(allocs_after, allocs_before);
      } else if assembled.len() + piece_len > budget {
        assert_eq!(res, Err(FrameError::MemoryRefused));
        assert!(res.unwrap_err().can_continue());
        assert_eq!(pieces.as_slice(), assembled.as_slice());
        assert_eq!(allocs_after, allocs_before);
      } else {
        set_tracking(false);
        assembled.extend_from_slice(data);
        set_tracking(true);
        if kind == PieceKind::Final {
          assert_eq!(res, Ok(PieceStatus::Complete));
          completed = true;
        } else {
          assert_eq!(res, Ok(PieceStatus::Incomplete));
        }
        assert_eq!(pieces.as_slice(), assembled.as_slice());
      }
      assert!(
        thread_live() <= budget,
        "live bytes {} exceeded budget {}",
        thread_live(),
        budget
      );
    }

    let inner = pieces.into_inner();
    assert!(
      inner.buf.capacity() <= budget,
      "Pieces buffer capacity {} exceeded budget {}",
      inner.buf.capacity(),
      budget
    );
    let peak = thread_peak();
    drop(inner);
    let live_after_drop = thread_live();
    set_tracking(false);
    assert!(
      peak <= budget,
      "peak heap bytes {peak} exceeded budget {budget}"
    );
    assert_eq!(live_after_drop, 0, "leaked {live_after_drop} bytes");
  }

  // Explicitly test limit < budget so an oversized piece MUST fail with ItemTooLong BEFORE
  // touching Buffer::try_reserve (0 heap allocations, 0 buffer growth).
  let big_piece = vec![0x5a_u8; 512];
  reset_thread_counters();
  set_tracking(true);
  let mut strict = Pieces::new(BudgetedBuffer::new(1024), 64);
  assert_eq!(
    strict.push(&big_piece, PieceKind::Final),
    Err(FrameError::ItemTooLong)
  );
  assert_eq!(
    thread_allocs(),
    0,
    "ItemTooLong must reject before calling Buffer::try_reserve"
  );
  assert_eq!(strict.into_inner().buf.capacity(), 0);
  set_tracking(false);
}

// ---------------------------------------------------------------------------
// Test 6: Numbers monotonicity, parity, jumps, and 62-bit ceiling
// ---------------------------------------------------------------------------

#[test]
fn hello_server_side_violation_with_unknown_word_precedence_documented() {
  // Server HELLO missing required flavor (tag 1) AND carrying unknown tag 50.
  let mut s_no_flavor_and_unk = vec![1];
  encode_rec_varint(50, 1, &mut s_no_flavor_and_unk);
  assert_eq!(
    Hello::read(&s_no_flavor_and_unk, Side::Server),
    Err(graphrpc_proto::record::RecordError::UnknownWord {
      word: 50,
      step: None,
      hole: None,
    })
  );

  // Client HELLO with server-only tag 7 (request) AND unknown tag 50.
  let mut c_side_and_unk = vec![1];
  encode_rec_varint(7, 65_536, &mut c_side_and_unk);
  encode_rec_varint(50, 1, &mut c_side_and_unk);
  assert_eq!(
    Hello::read(&c_side_and_unk, Side::Client),
    Err(graphrpc_proto::record::RecordError::UnknownWord {
      word: 50,
      step: None,
      hole: None,
    })
  );

  // Client HELLO with server-only tag 7 AND wrong wire type on tag 7 (syntax error beats
  // UnknownWord).
  let mut c_bad_wt_and_unk = vec![1];
  encode_rec_bytes(7, b"bad", &mut c_bad_wt_and_unk);
  encode_rec_varint(50, 1, &mut c_bad_wt_and_unk);
  assert_eq!(
    Hello::read(&c_bad_wt_and_unk, Side::Client),
    Err(graphrpc_proto::record::RecordError::Protocol)
  );
}

#[test]
fn step_with_empty_hole_and_unknown_word_reports_unknown_word() {
  // Step carrying an empty hole (tag 3, 0 bytes) followed by unknown mandatory tag 5 (varint 10):
  // both syntax and paths are valid, so UnknownWord(5) takes precedence over the empty hole's
  // missing required fields.
  let wire = [0x1a_u8, 0x00, 0x28, 0x0a];
  let expected = graphrpc_proto::record::RecordError::UnknownWord {
    word: 5,
    step: None,
    hole: None,
  };
  assert_eq!(Step::read(&wire), Err(expected));
  assert_eq!(ModelStep::decode(&wire), Err(expected));
}

#[test]
fn away_words_read_preserves_prefix_before_first_unreadable_record() {
  // Valid after=500, word=42, text="hi", flavor="groto/1", followed by descending tag 3.
  let mut wire = Vec::new();
  encode_rec_varint(3, 500, &mut wire);
  encode_rec_varint(6, 42, &mut wire);
  encode_rec_bytes(10, b"hi", &mut wire);
  encode_rec_bytes(11, b"groto/1", &mut wire);
  encode_rec_varint(3, 1, &mut wire);
  let proto = AwayWords::read(&wire);
  let model = ModelAwayWords::decode(&wire);
  assert_eq!(ModelAwayWords::from_proto(proto), model);
  assert_eq!(model.after, Some(500));
  assert_eq!(model.word, Some(42));
  assert_eq!(model.text.as_deref(), Some(b"hi".as_slice()));
  assert_eq!(model.flavors, vec![b"groto/1".to_vec()]);
}

#[test]
fn write_validation_and_no_room_leave_output_untouched() {
  use graphrpc_proto::record::{List, Method, WriteError};

  // Failure with code 0 -> WriteError::Protocol, output untouched.
  let mut out = [0xaa_u8; 32];
  assert_eq!(
    Failure::new(graphrpc_proto::record::Code::DONE).write(&mut out),
    Err(WriteError::Protocol)
  );
  assert_eq!(out, [0xaa_u8; 32]);

  // Valid failure into too-small buffer -> WriteError::NoRoom, output untouched.
  let fail = Failure::new(graphrpc_proto::record::Code::INTERNAL);
  let need = fail.encoded_len();
  let mut small = vec![0xbb_u8; need - 1];
  assert_eq!(fail.write(&mut small), Err(WriteError::NoRoom));
  assert!(small.iter().all(|&b| b == 0xbb));

  // Oversized (> MAX_BODY) record -> WriteError::TooLong, output untouched.
  let huge = vec![0x55_u8; (MAX_BODY as usize) + 1];
  let mut big_fail = Failure::new(graphrpc_proto::record::Code::ERROR);
  big_fail.error = Some(&huge);
  let mut big_out = vec![0xcc_u8; big_fail.encoded_len()];
  assert_eq!(big_fail.write(&mut big_out), Err(WriteError::TooLong));
  assert!(big_out.iter().all(|&b| b == 0xcc));

  // Client Hello with two flavors -> WriteError::Protocol, output untouched.
  let flavors: [&[u8]; 2] = [b"groto/1", b"json/1"];
  let bad_hello = Hello {
    flavors: List::of(&flavors),
    calls: None,
    room: None,
    room_of_all: None,
    room_of_blob: None,
    item: None,
    request: None,
    blobs: None,
    topics: None,
    can: None,
    who: None,
    until: None,
    schema: None,
  };
  let mut hbuf = vec![0xdd_u8; bad_hello.encoded_len()];
  assert_eq!(
    bad_hello.write(Side::Client, &mut hbuf),
    Err(WriteError::Protocol)
  );
  assert!(hbuf.iter().all(|&b| b == 0xdd));

  // Head with lenient && one_way -> WriteError::Protocol, output untouched.
  let mut bad_head = Head::of(Method::from_raw(4));
  bad_head.lenient = true;
  bad_head.one_way = true;
  let mut head_buf = vec![0xee_u8; bad_head.encoded_len()];
  assert_eq!(bad_head.write(&mut head_buf), Err(WriteError::Protocol));
  assert!(head_buf.iter().all(|&b| b == 0xee));

  // Away::write into too-small buffer -> FrameError::InvalidBody, output untouched.
  let away = Away::with_records(Number::CONNECTION, 32, b"abc");
  let mut away_buf = vec![0x77_u8; away.encoded_len() - 1];
  assert_eq!(away.write(&mut away_buf), Err(FrameError::InvalidBody));
  assert!(away_buf.iter().all(|&b| b == 0x77));

  // Header::pipe / Header::stream length > MAX_BODY -> FrameError::TooLong.
  assert_eq!(
    Header::pipe(Kind::Item, RawNumber::ZERO, MAX_BODY + 1),
    Err(FrameError::TooLong)
  );
  assert_eq!(
    Header::stream(Kind::Item, MAX_BODY + 1),
    Err(FrameError::TooLong)
  );
}

#[test]
fn numbers_model_matches_parity_order_and_ceiling() {
  let mut rng = Rng::new(0x1122_3344_5566_7788);
  for side in [Side::Client, Side::Server] {
    let mut nums = Numbers::new(side);
    let mut model_highest: Option<u64> = None;

    for _ in 0..500 {
      let raw = rng.gen_u64_interesting(62);
      let num = Number::new(raw).unwrap();
      let right_side = match side {
        Side::Client => raw != 0 && raw % 2 == 0,
        Side::Server => raw % 2 == 1,
      };
      if !right_side {
        assert_eq!(nums.check(num), Err(FrameError::InvalidNumber));
        assert_eq!(nums.accept(num), Err(FrameError::InvalidNumber));
      } else {
        let above = model_highest.is_none_or(|h| raw > h);
        let expected_order = if above {
          graphrpc_proto::frame::NumberOrder::AboveHighest
        } else {
          graphrpc_proto::frame::NumberOrder::NotAboveHighest
        };
        assert_eq!(nums.check(num), Ok(expected_order));
        if above {
          // Only jump halfway so we keep testing growth without immediately saturating.
          if raw <= (1u64 << 58) {
            assert_eq!(nums.accept(num), Ok(()));
            model_highest = Some(raw);
            assert_eq!(nums.highest().map(Number::get), model_highest);
          }
        } else {
          assert_eq!(nums.accept(num), Err(FrameError::NumberNotGrowing));
        }
      }
    }

    // Confirm sequential allocation advances by 2 and stops cleanly at MAX_NUMBER.
    let mut near_top = Numbers::new(side);
    let max_for_side = match side {
      Side::Client => RawNumber::MAX.get() - 1, // even: 2^62 - 2
      Side::Server => RawNumber::MAX.get(),     // odd:  2^62 - 1
    };
    near_top
      .accept(Number::new(max_for_side - 2).unwrap())
      .unwrap();
    assert_eq!(near_top.next_number().unwrap().get(), max_for_side);
    assert_eq!(near_top.next_number(), Err(FrameError::NumberExhausted));
  }
}
