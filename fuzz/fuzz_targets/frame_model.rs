#![no_main]

//! Differential fuzz target for `graphrpc-proto`'s `frame` codec against the independent reference
//! model, covering arbitrary single-slice decoding, encode/decode equivalence, chunked streaming
//! splits (1-byte and input-derived cuts), WebSocket message packing, and budgeted `Pieces`
//! reassembly.

#[path = "../../graphrpc-proto/tests/common/model.rs"]
mod model;

use graphrpc_proto::frame::{
  Away, Buffer, End, Form, FrameError, Header, MAX_BODY, MAX_MESSAGE_LEN, Messages, PackStatus,
  PieceKind, PieceStatus, Pieces, Ping, Pong, ReserveError, Room, Stop, TopicBody,
  read_pipe_preface, write_pipe_preface,
};
use libfuzzer_sys::fuzz_target;
use model::{
  ModelAwayFrame, ModelHeader, ModelTopicBody, model_decode_ping, model_decode_room,
  model_decode_stop, model_decode_ws_message, model_read_pipe_preface,
};

struct CappedBuf {
  buf: Vec<u8>,
  cap: usize,
}

impl CappedBuf {
  fn new(cap: usize) -> Self {
    Self {
      buf: Vec::new(),
      cap,
    }
  }
}

impl Buffer for CappedBuf {
  fn try_reserve(&mut self, additional: usize) -> Result<(), ReserveError> {
    let need = self.buf.len().checked_add(additional).ok_or(ReserveError)?;
    if need > self.cap {
      return Err(ReserveError);
    }
    self
      .buf
      .try_reserve_exact(additional)
      .map_err(|_| ReserveError)
  }

  fn extend_from_slice(&mut self, bytes: &[u8]) {
    assert!(self.buf.len() + bytes.len() <= self.cap);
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

fn feed_header_stream(
  wire: &[u8],
  form: Form,
  chunk_size: usize,
) -> Result<Vec<(ModelHeader, Vec<u8>)>, FrameError> {
  let step = chunk_size.max(1);
  let mut pending = Vec::new();
  let mut out = Vec::new();
  let mut active: Option<Header> = None;

  for chunk in wire.chunks(step) {
    pending.extend_from_slice(chunk);
    loop {
      if active.is_none() {
        match Header::read(&pending, form)? {
          None => break,
          Some((hdr, used)) => {
            pending.drain(..used);
            active = Some(hdr);
          }
        }
      }
      if let Some(hdr) = active {
        let need = hdr.length() as usize;
        if pending.len() < need {
          break;
        }
        let body: Vec<u8> = pending.drain(..need).collect();
        out.push((ModelHeader::from_proto(hdr), body));
        active = None;
      }
    }
  }
  Ok(out)
}

fuzz_target!(|data: &[u8]| {
  // 1. Pipe preface model agreement + round-trip
  let pref_proto = read_pipe_preface(data);
  assert_eq!(pref_proto, model_read_pipe_preface(data));
  if let Ok(Some(used)) = pref_proto {
    let mut out = [0u8; 4];
    assert_eq!(write_pipe_preface(&mut out), used);
    assert_eq!(&out[..used], &data[..used]);
  }

  // 2. Frame header model agreement, no-read-past-end, and streaming invariance (1-byte, 3-byte,
  //    and single-slice delivery must produce identical frame sequences or identical errors).
  for form in [Form::Pipe, Form::Stream] {
    let p = Header::read(data, form).map(|o| o.map(|(h, n)| (ModelHeader::from_proto(h), n)));
    let m = ModelHeader::decode(data, form);
    assert_eq!(p, m);
    if let Ok(Some((mh, used))) = p {
      assert_eq!(mh.encode(), &data[..used]);
      for cut in 0..used {
        assert_eq!(Header::read(&data[..cut], form), Ok(None));
      }
      let mut sentinel = data[..used].to_vec();
      sentinel.extend_from_slice(&[0xff, 0x00, 0xaa]);
      assert_eq!(
        Header::read(&sentinel, form).map(|o| o.map(|(h, n)| (ModelHeader::from_proto(h), n))),
        Ok(Some((mh, used)))
      );
    }

    // Cap streaming check length so fuzzer iterations stay fast on large inputs.
    let stream_slice = &data[..data.len().min(512)];
    let whole = feed_header_stream(stream_slice, form, stream_slice.len().max(1));
    let by_one = feed_header_stream(stream_slice, form, 1);
    let by_three = feed_header_stream(stream_slice, form, 3);
    assert_eq!(by_one, whole);
    assert_eq!(by_three, whole);
  }

  // 3. Plain-number bodies differential agreement
  assert_eq!(
    Ping::read(data).map(|p| p.payload()),
    model_decode_ping(data)
  );
  assert_eq!(
    Pong::read(data).map(|p| p.payload()),
    model_decode_ping(data)
  );
  assert_eq!(Stop::read(data).map(|s| s.code()), model_decode_stop(data));
  assert_eq!(
    Room::read(data).map(|r| r.octets()),
    model_decode_room(data)
  );
  for form in [Form::Pipe, Form::Stream] {
    assert_eq!(
      TopicBody::read(data, form).map(ModelTopicBody::from_proto),
      ModelTopicBody::decode(data, form)
    );
  }
  assert_eq!(
    Away::read(data).map(ModelAwayFrame::from_proto),
    ModelAwayFrame::decode(data)
  );
  assert_eq!(End::read(data).records(), data);

  // 4. WebSocket packed Messages differential agreement + re-pack round-trip
  let proto_ws = Messages::read(data).and_then(|iter| {
    iter
      .map(|r| r.map(|(h, b)| (ModelHeader::from_proto(h), b.to_vec())))
      .collect::<Result<Vec<_>, _>>()
  });
  assert_eq!(proto_ws, model_decode_ws_message(data));
  if let Ok(frames) = proto_ws {
    let mut out = vec![0u8; MAX_MESSAGE_LEN];
    let mut packer = Messages::new(&mut out);
    for (mh, body) in frames {
      assert!(mh.length <= MAX_BODY);
      assert_eq!(packer.push(mh.to_proto(), &body), Ok(PackStatus::Added));
    }
    assert_eq!(packer.as_bytes(), data);
  }

  // 5. Budgeted Pieces reassembly driven by fuzz bytes
  if data.len() >= 2 {
    let budget = (data[0] as usize) * 2;
    let limit = (data[1] as usize) * 2;
    let mut pieces = Pieces::new(CappedBuf::new(budget), limit);
    let mut expected = Vec::new();
    let mut done = false;
    let mut pos = 2;
    while pos < data.len() {
      let ctrl = data[pos];
      pos += 1;
      let kind = if (ctrl & 0x80) != 0 {
        PieceKind::Final
      } else {
        PieceKind::More
      };
      let len = ((ctrl & 0x7f) as usize).min(data.len() - pos);
      let slice = &data[pos..pos + len];
      pos += len;
      let res = pieces.push(slice, kind);
      if done {
        assert_eq!(res, Err(FrameError::AlreadyComplete));
      } else if len == 0 && kind == PieceKind::More {
        assert_eq!(res, Err(FrameError::EmptyPiece));
      } else if expected.len() + len > limit {
        assert_eq!(res, Err(FrameError::ItemTooLong));
      } else if expected.len() + len > budget {
        assert_eq!(res, Err(FrameError::MemoryRefused));
      } else {
        expected.extend_from_slice(slice);
        done = kind == PieceKind::Final;
        assert_eq!(
          res,
          Ok(if done {
            PieceStatus::Complete
          } else {
            PieceStatus::Incomplete
          })
        );
      }
      assert_eq!(pieces.as_slice(), expected.as_slice());
      assert!(pieces.len() <= budget);
    }
  }
});
