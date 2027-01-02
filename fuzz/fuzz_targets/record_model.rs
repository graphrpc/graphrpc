#![no_main]

//! Differential fuzz target for `graphrpc-proto`'s `record` codec against the independent
//! reference model, checking value equality, error equality, canonical re-encoding, and
//! written-length monotonicity (`encoded_len <= input.len()`).

#[path = "../../graphrpc-proto/tests/common/model.rs"]
mod model;

use graphrpc_proto::frame::{MAX_BODY, Side};
use graphrpc_proto::record::{
  AwayWords, Failure, Head, Hello, Hole, Path, Step, WriteError, read_end,
};
use libfuzzer_sys::fuzz_target;
use model::{
  ModelAwayWords, ModelFailure, ModelHead, ModelHello, ModelHole, ModelStep, model_decode_path,
  model_read_end,
};

fuzz_target!(|data: &[u8]| {
  for side in [Side::Client, Side::Server] {
    let p = Hello::read(data, side);
    let m = ModelHello::decode(data, side);
    assert_eq!(p.map(ModelHello::from_proto), m);
    if let Ok(hello) = p {
      let model = m.unwrap();
      let len = hello.encoded_len();
      assert!(len <= data.len());
      let model_bytes = model.encode();
      assert_eq!(model_bytes.len(), len);
      let mut buf = vec![0u8; len];
      match hello.write(side, &mut buf) {
        Ok(n) => {
          assert_eq!(n, len);
          assert_eq!(&buf[..n], model_bytes.as_slice());
          assert_eq!(Hello::read(&buf[..n], side), Ok(hello));
        }
        Err(WriteError::TooLong) => assert!(len > MAX_BODY as usize),
        Err(e) => panic!("unexpected Hello::write error: {e:?}"),
      }
    }
  }

  let p_head = Head::read(data);
  let m_head = ModelHead::decode(data);
  assert_eq!(p_head.map(ModelHead::from_proto), m_head);
  if let Ok(head) = p_head {
    let model = m_head.unwrap();
    let len = head.encoded_len();
    assert!(len <= data.len());
    let model_bytes = model.encode();
    assert_eq!(model_bytes.len(), len);
    let mut buf = vec![0u8; len];
    match head.write(&mut buf) {
      Ok(n) => {
        assert_eq!(n, len);
        assert_eq!(&buf[..n], model_bytes.as_slice());
        assert_eq!(Head::read(&buf[..n]), Ok(head));
      }
      Err(WriteError::TooLong) => assert!(len > MAX_BODY as usize),
      Err(e) => panic!("unexpected Head::write error: {e:?}"),
    }
  }

  let p_step = Step::read(data);
  let m_step = ModelStep::decode(data);
  assert_eq!(p_step.map(ModelStep::from_proto), m_step);
  if let Ok(step) = p_step {
    let model = m_step.unwrap();
    let len = step.encoded_len();
    assert!(len <= data.len());
    let model_bytes = model.encode();
    assert_eq!(model_bytes.len(), len);
    let mut buf = vec![0u8; len];
    match step.write(&mut buf) {
      Ok(n) => {
        assert_eq!(n, len);
        assert_eq!(&buf[..n], model_bytes.as_slice());
        assert_eq!(Step::read(&buf[..n]), Ok(step));
      }
      Err(WriteError::TooLong) => assert!(len > MAX_BODY as usize),
      Err(e) => panic!("unexpected Step::write error: {e:?}"),
    }
  }

  let p_hole = Hole::read(data);
  let m_hole = ModelHole::decode(data);
  assert_eq!(p_hole.map(ModelHole::from_proto), m_hole);
  if let Ok(hole) = p_hole {
    let model = m_hole.unwrap();
    let len = hole.encoded_len();
    assert!(len <= data.len());
    let model_bytes = model.encode();
    assert_eq!(model_bytes.len(), len);
    let mut buf = vec![0u8; len];
    match hole.write(&mut buf) {
      Ok(n) => {
        assert_eq!(n, len);
        assert_eq!(&buf[..n], model_bytes.as_slice());
        assert_eq!(Hole::read(&buf[..n]), Ok(hole));
      }
      Err(WriteError::TooLong) => assert!(len > MAX_BODY as usize),
      Err(e) => panic!("unexpected Hole::write error: {e:?}"),
    }
  }

  assert_eq!(
    Path::read(data).map(|p| p.iter().collect::<Vec<_>>()),
    model_decode_path(data)
  );

  let p_fail = Failure::read(data);
  let m_fail = ModelFailure::decode(data);
  assert_eq!(p_fail.map(ModelFailure::from_proto), m_fail);
  if let Ok(fail) = p_fail {
    let model = m_fail.unwrap();
    let len = fail.encoded_len();
    assert!(len <= data.len());
    let model_bytes = model.encode();
    assert_eq!(model_bytes.len(), len);
    let mut buf = vec![0u8; len];
    match fail.write(&mut buf) {
      Ok(n) => {
        assert_eq!(n, len);
        assert_eq!(&buf[..n], model_bytes.as_slice());
        assert_eq!(Failure::read(&buf[..n]), Ok(fail));
      }
      Err(WriteError::TooLong) => assert!(len > MAX_BODY as usize),
      Err(e) => panic!("unexpected Failure::write error: {e:?}"),
    }
  }

  let p_away = AwayWords::read(data);
  let m_away = ModelAwayWords::decode(data);
  assert_eq!(ModelAwayWords::from_proto(p_away), m_away);
  let len = p_away.encoded_len();
  assert!(len <= data.len());
  let model_bytes = m_away.encode();
  assert_eq!(model_bytes.len(), len);
  let mut buf = vec![0u8; len];
  match p_away.write(&mut buf) {
    Ok(n) => {
      assert_eq!(n, len);
      assert_eq!(&buf[..n], model_bytes.as_slice());
      assert_eq!(AwayWords::read(&buf[..n]), p_away);
    }
    Err(WriteError::TooLong) => assert!(len > MAX_BODY as usize),
    Err(e) => panic!("unexpected AwayWords::write error: {e:?}"),
  }

  assert_eq!(read_end(data), model_read_end(data));
});
