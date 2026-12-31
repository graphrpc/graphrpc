#![no_main]

use graphrpc_proto::frame::{
  Away, End, Form, Header, MAX_MESSAGE_LEN, Messages, PackStatus, Ping, Pong, Room, Stop,
  TopicBody, read_pipe_preface, write_pipe_preface,
};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
  if let Ok(Some(consumed)) = read_pipe_preface(data) {
    let mut out = [0u8; 4];
    let written = write_pipe_preface(&mut out);
    assert_eq!(written, consumed);
    assert_eq!(&out[..written], &data[..consumed]);
  }

  for form in [Form::Pipe, Form::Stream] {
    if let Ok(Some((header, consumed))) = Header::read(data, form) {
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

  if let Ok(iter) = Messages::read(data) {
    let frames: Result<Vec<_>, _> = iter.collect();
    if let Ok(frames) = frames {
      let mut out = vec![0u8; MAX_MESSAGE_LEN];
      let mut packer = Messages::new(&mut out);
      for (header, body) in frames {
        assert_eq!(packer.push(header, body), Ok(PackStatus::Added));
      }
      assert_eq!(packer.as_bytes(), data);
    }
  }
});
