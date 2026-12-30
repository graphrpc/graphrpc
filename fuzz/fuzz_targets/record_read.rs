#![no_main]

use graphrpc_proto::frame::{MAX_BODY, Side};
use graphrpc_proto::record::{
  AwayWords, Failure, Head, Hello, Hole, Step, What, WriteError, read_end,
};
use libfuzzer_sys::fuzz_target;

macro_rules! check_round_trip {
  ($data:expr, $val:expr, $len:expr, |$out:ident| $write:expr, |$buf:ident| $read:expr, $allow_diff:expr) => {{
    let encoded_len = $len;
    let mut buf = vec![0u8; encoded_len];
    let write_res = {
      let $out = buf.as_mut_slice();
      $write
    };
    match write_res {
      Ok(n) => {
        assert_eq!(n, encoded_len);
        let $buf = &buf[..n];
        let reread = ($read).expect("written value reads back");
        assert_eq!(reread, $val);
        if !$allow_diff && n == $data.len() {
          assert_eq!(&buf[..n], $data);
        }
      }
      Err(WriteError::TooLong) => {
        assert!(encoded_len > MAX_BODY as usize);
      }
      Err(err) => panic!("unexpected write error: {err:?}"),
    }
  }};
}

fuzz_target!(|data: &[u8]| {
  for side in [Side::Client, Side::Server] {
    if let Ok(hello) = Hello::read(data, side) {
      let _ = hello.takes(side);
      let _ = hello.fingerprint();
      let len = hello.encoded_len();
      check_round_trip!(
        data,
        hello,
        len,
        |out| hello.write(side, out),
        |b| Hello::read(b, side),
        false
      );
    }
  }

  if let Ok(head) = Head::read(data) {
    let _ = head.trace();
    let len = head.encoded_len();
    let is_blob = matches!(head.what, What::Blob(_));
    check_round_trip!(
      data,
      head,
      len,
      |out| head.write(out),
      |b| Head::read(b),
      is_blob
    );
  }

  if let Ok(step) = Step::read(data) {
    let len = step.encoded_len();
    check_round_trip!(
      data,
      step,
      len,
      |out| step.write(out),
      |b| Step::read(b),
      false
    );
  }

  if let Ok(hole) = Hole::read(data) {
    let len = hole.encoded_len();
    check_round_trip!(
      data,
      hole,
      len,
      |out| hole.write(out),
      |b| Hole::read(b),
      false
    );
  }

  if let Ok(failure) = Failure::read(data) {
    let _ = failure.text();
    let len = failure.encoded_len();
    check_round_trip!(
      data,
      failure,
      len,
      |out| failure.write(out),
      |b| Failure::read(b),
      false
    );
  }

  let away = AwayWords::read(data);
  let _ = away.text();
  let len = away.encoded_len();
  let mut buf = vec![0u8; len];
  match away.write(&mut buf) {
    Ok(n) => {
      assert_eq!(n, len);
      assert_eq!(AwayWords::read(&buf[..n]), away);
      if n == data.len() {
        assert_eq!(&buf[..n], data);
      }
    }
    Err(WriteError::TooLong) => assert!(len > MAX_BODY as usize),
    Err(err) => panic!("unexpected AwayWords write error: {err:?}"),
  }

  let _ = read_end(data);
});
