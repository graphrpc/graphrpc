//! Tests of calls, items, state tables, timers, *not begun*, and seeded simulation on a pipe.

use core::time::Duration;
use std::{vec, vec::Vec};

use crate::{
  Back, Budget, Client, ClientOptions, End, Ended, Ending, Event, Failed, Left, Limits, PipeKind,
  Plain, Refused, Server, ServerOptions, Taken, Then, When,
  call::{Answerer, Asker, Does, answerer, asker},
  connection::{marks::MARKS, owed::MOST_USELESS},
  frame::{Form, Header, Kind, MAX_BODY, MAX_MESSAGE_LEN, MAX_NUMBER, Number, UnknownKind},
  record::{AwayWords, Code, Failure, Head, Method, Root},
};

use super::{
  NANO, Refusing, SERVER_FIRST, Tried, all, at, client_options, has_ended, hex, new_client,
  open_client, open_server, open_server_with, plain, server_options,
};

pub(super) fn bytes(slice: &[u8]) -> packvec::Bytes {
  packvec::Bytes::try_copy_from_slice(slice).unwrap()
}

fn words() -> AwayWords<'static> {
  AwayWords::default()
}

pub(super) fn query_head(tag: u32, left: Option<u64>) -> Head<'static> {
  Head {
    left,
    ..Head::of(Method::new(tag, Root::Query).unwrap())
  }
}

pub(super) fn mutation_head(tag: u32, left: Option<u64>) -> Head<'static> {
  Head {
    left,
    ..Head::of(Method::new(tag, Root::Mutation).unwrap())
  }
}

pub(super) fn sub_head(tag: u32, left: Option<u64>) -> Head<'static> {
  Head {
    left,
    ..Head::of(Method::new(tag, Root::Subscription).unwrap())
  }
}

/// Transfers all pending output from client to server and back until quiet.
fn exchange(client: &mut Tried<Client>, server: &mut Tried<Server>, now: Duration) {
  for _ in 0..64 {
    let mut moved = false;
    let c = client.says(now);
    if !c.is_empty() {
      let _ = server.offer(now, &c);
      moved = true;
    }
    let s = server.says(now);
    if !s.is_empty() {
      let _ = client.offer(now, &s);
      moved = true;
    }
    if !moved {
      break;
    }
  }
}

/// Parses every pipe frame in `octets` (without preface) into `(Kind, number, body)`.
pub(super) fn parse_frames(mut rest: &[u8]) -> Vec<(Kind, u64, Vec<u8>)> {
  let mut out = vec![];
  while !rest.is_empty() {
    let (header, hlen) = Header::read(rest, Form::Pipe).unwrap().unwrap();
    let end = hlen + header.length() as usize;
    let body = rest[hlen..end].to_vec();
    out.push((header.kind(), header.number().unwrap().get(), body));
    rest = &rest[end..];
  }
  out
}

#[test]
fn the_tables() {
  let passed = Kind::Unknown(UnknownKind::new(0x92).unwrap());
  let kinds = [
    Kind::Hello,
    Kind::Open,
    Kind::ItemPiece,
    Kind::Item,
    Kind::ItemLast,
    Kind::End,
    Kind::Fail,
    Kind::Stop,
    Kind::Room,
    Kind::EventPiece,
    Kind::Event,
    Kind::Topic,
    Kind::BlobPiece,
    Kind::BlobLast,
    Kind::Ping,
    Kind::Pong,
    Kind::Away,
    passed,
  ];
  assert_eq!(kinds.len(), 18);

  use Asker::*;
  use Does::*;
  type AskerRow = (Asker, [(Kind, Asker, Does); 18]);
  let asker_rows: [AskerRow; 3] = [
    (
      Asking,
      [
        (Kind::Hello, Asking, Protocol),
        (Kind::Open, Asking, Protocol),
        (Kind::ItemPiece, Asking, Take),
        (Kind::Item, Asking, Take),
        (Kind::ItemLast, Over, TakeLast),
        (Kind::End, Over, End),
        (Kind::Fail, Over, Fail),
        (Kind::Stop, Waiting, Enough),
        (Kind::Room, Asking, More),
        (Kind::EventPiece, Asking, Protocol),
        (Kind::Event, Asking, Protocol),
        (Kind::Topic, Asking, Protocol),
        (Kind::BlobPiece, Asking, Protocol),
        (Kind::BlobLast, Asking, Protocol),
        (Kind::Ping, Asking, Protocol),
        (Kind::Pong, Asking, Protocol),
        (Kind::Away, Asking, Protocol),
        (passed, Asking, Protocol),
      ],
    ),
    (
      Waiting,
      [
        (Kind::Hello, Waiting, Protocol),
        (Kind::Open, Waiting, Protocol),
        (Kind::ItemPiece, Waiting, Take),
        (Kind::Item, Waiting, Take),
        (Kind::ItemLast, Over, TakeLast),
        (Kind::End, Over, End),
        (Kind::Fail, Over, Fail),
        (Kind::Stop, Waiting, Nothing),
        (Kind::Room, Waiting, Nothing),
        (Kind::EventPiece, Waiting, Protocol),
        (Kind::Event, Waiting, Protocol),
        (Kind::Topic, Waiting, Protocol),
        (Kind::BlobPiece, Waiting, Protocol),
        (Kind::BlobLast, Waiting, Protocol),
        (Kind::Ping, Waiting, Protocol),
        (Kind::Pong, Waiting, Protocol),
        (Kind::Away, Waiting, Protocol),
        (passed, Waiting, Protocol),
      ],
    ),
    (
      Over,
      [
        (Kind::Hello, Over, Protocol),
        (Kind::Open, Over, Protocol),
        (Kind::ItemPiece, Over, Drop),
        (Kind::Item, Over, Drop),
        (Kind::ItemLast, Over, Drop),
        (Kind::End, Over, Drop),
        (Kind::Fail, Over, Drop),
        (Kind::Stop, Over, Drop),
        (Kind::Room, Over, Drop),
        (Kind::EventPiece, Over, Protocol),
        (Kind::Event, Over, Protocol),
        (Kind::Topic, Over, Protocol),
        (Kind::BlobPiece, Over, Protocol),
        (Kind::BlobLast, Over, Protocol),
        (Kind::Ping, Over, Protocol),
        (Kind::Pong, Over, Protocol),
        (Kind::Away, Over, Protocol),
        (passed, Over, Protocol),
      ],
    ),
  ];
  for (state, rows) in asker_rows {
    for (kind, next, does) in rows {
      assert_eq!(
        asker(state, kind),
        (next, does),
        "asker({state:?}, {kind:?})"
      );
    }
  }

  use Answerer as A;
  type AnswererRow = (A, [(Kind, A, Does); 18]);
  let answerer_rows: [AnswererRow; 4] = [
    (
      A::Asked,
      [
        (Kind::Hello, A::Asked, Protocol),
        (Kind::Open, A::Asked, Protocol),
        (Kind::ItemPiece, A::Asked, Take),
        (Kind::Item, A::Asked, Take),
        (Kind::ItemLast, A::Whole, TakeLast),
        (Kind::End, A::Whole, End),
        (Kind::Fail, A::Asked, Protocol),
        (Kind::Stop, A::Over, GivenUp),
        (Kind::Room, A::Asked, More),
        (Kind::EventPiece, A::Asked, Protocol),
        (Kind::Event, A::Asked, Protocol),
        (Kind::Topic, A::Asked, Protocol),
        (Kind::BlobPiece, A::Asked, Protocol),
        (Kind::BlobLast, A::Asked, Protocol),
        (Kind::Ping, A::Asked, Protocol),
        (Kind::Pong, A::Asked, Protocol),
        (Kind::Away, A::Asked, Protocol),
        (passed, A::Asked, Protocol),
      ],
    ),
    (
      A::Whole,
      [
        (Kind::Hello, A::Whole, Protocol),
        (Kind::Open, A::Whole, Protocol),
        (Kind::ItemPiece, A::Whole, Protocol),
        (Kind::Item, A::Whole, Protocol),
        (Kind::ItemLast, A::Whole, Protocol),
        (Kind::End, A::Whole, Protocol),
        (Kind::Fail, A::Whole, Protocol),
        (Kind::Stop, A::Over, GivenUp),
        (Kind::Room, A::Whole, More),
        (Kind::EventPiece, A::Whole, Protocol),
        (Kind::Event, A::Whole, Protocol),
        (Kind::Topic, A::Whole, Protocol),
        (Kind::BlobPiece, A::Whole, Protocol),
        (Kind::BlobLast, A::Whole, Protocol),
        (Kind::Ping, A::Whole, Protocol),
        (Kind::Pong, A::Whole, Protocol),
        (Kind::Away, A::Whole, Protocol),
        (passed, A::Whole, Protocol),
      ],
    ),
    (
      A::Enough,
      [
        (Kind::Hello, A::Enough, Protocol),
        (Kind::Open, A::Enough, Protocol),
        (Kind::ItemPiece, A::Enough, Drop),
        (Kind::Item, A::Enough, Drop),
        (Kind::ItemLast, A::Enough, Drop),
        (Kind::End, A::Enough, Drop),
        (Kind::Fail, A::Enough, Protocol),
        (Kind::Stop, A::Over, GivenUp),
        (Kind::Room, A::Enough, More),
        (Kind::EventPiece, A::Enough, Protocol),
        (Kind::Event, A::Enough, Protocol),
        (Kind::Topic, A::Enough, Protocol),
        (Kind::BlobPiece, A::Enough, Protocol),
        (Kind::BlobLast, A::Enough, Protocol),
        (Kind::Ping, A::Enough, Protocol),
        (Kind::Pong, A::Enough, Protocol),
        (Kind::Away, A::Enough, Protocol),
        (passed, A::Enough, Protocol),
      ],
    ),
    (
      A::Over,
      [
        (Kind::Hello, A::Over, Protocol),
        (Kind::Open, A::Over, Protocol),
        (Kind::ItemPiece, A::Over, Drop),
        (Kind::Item, A::Over, Drop),
        (Kind::ItemLast, A::Over, Drop),
        (Kind::End, A::Over, Drop),
        (Kind::Fail, A::Over, Protocol),
        (Kind::Stop, A::Over, Drop),
        (Kind::Room, A::Over, Drop),
        (Kind::EventPiece, A::Over, Protocol),
        (Kind::Event, A::Over, Protocol),
        (Kind::Topic, A::Over, Protocol),
        (Kind::BlobPiece, A::Over, Protocol),
        (Kind::BlobLast, A::Over, Protocol),
        (Kind::Ping, A::Over, Protocol),
        (Kind::Pong, A::Over, Protocol),
        (Kind::Away, A::Over, Protocol),
        (passed, A::Over, Protocol),
      ],
    ),
  ];
  for (state, rows) in answerer_rows {
    for (kind, next, does) in rows {
      assert_eq!(
        answerer(state, kind),
        (next, does),
        "answerer({state:?}, {kind:?})"
      );
    }
  }
}

#[test]
fn a_small_call() {
  let mut client = open_client();
  let mut server = open_server();

  let req = hex("02 08 07 14");
  let call = client
    .conn
    .open(at(0), &query_head(1, Some(30_000)), bytes(&req), true)
    .unwrap();
  let to_server = client.says(at(0));
  assert_eq!(
    to_server,
    hex("02 02 06 08 04 10 b0 ea 01    05 02 04 02 08 07 14")
  );

  server.hears(at(0), &to_server);
  let events = server.events();
  let [Event::Opened(scall), Event::Something(scall2)] = events.as_slice() else {
    panic!("unexpected server events: {events:?}");
  };
  assert_eq!(scall, scall2);
  let scall = *scall;
  assert_eq!(server.conn.head(scall), Some(query_head(1, Some(30_000))));
  assert_eq!(server.conn.take(scall), Taken::Item(bytes(&req)));
  assert_eq!(server.conn.take(scall), Taken::End);
  assert_eq!(server.conn.take(scall), Taken::Nothing);

  assert!(server.conn.begin(scall));
  assert_eq!(server.conn.head(scall), None);
  let ans = hex("0a 07 12 03 41 64 61 20 01");
  server.conn.give(scall, bytes(&ans), true).unwrap();
  server.conn.over(scall);
  let to_client = server.says(at(0));
  assert_eq!(to_client, hex("05 02 09 0a 07 12 03 41 64 61 20 01"));

  client.hears(at(0), &to_client);
  assert_eq!(client.events(), [Event::Something(call)]);
  assert_eq!(client.conn.take(call), Taken::Item(bytes(&ans)));
  assert_eq!(client.conn.take(call), Taken::End);
  assert_eq!(client.conn.take(call), Taken::Nothing);
  assert_eq!(client.conn.life.table.active_count(), 0);
  assert_eq!(server.conn.life.table.active_count(), 0);

  // Cached answer via `give` without `begin` or `over` also frees the place cleanly.
  let call2 = client
    .conn
    .open(at(0), &query_head(1, Some(30_000)), bytes(&req), true)
    .unwrap();
  let wire = client.says(at(0));
  server.hears(at(0), &wire);
  let events = server.events();
  let Event::Opened(scall2) = events[0] else {
    panic!("expected Opened: {events:?}");
  };
  server.conn.give(scall2, bytes(&ans), true).unwrap();
  assert_eq!(server.conn.head(scall2), None);
  let back = server.says(at(0));
  client.hears(at(0), &back);
  assert_eq!(client.conn.take(call2), Taken::Item(bytes(&ans)));
  assert_eq!(client.conn.take(call2), Taken::End);
  assert_eq!(client.conn.life.table.active_count(), 0);
  assert_eq!(server.conn.life.table.active_count(), 0);
}

#[test]
fn a_report_first() {
  let mut client = open_client();
  let mut server = open_server();

  let head = Head {
    lenient: true,
    ..query_head(1, Some(30_000))
  };
  let req = hex("02 08 07 24");
  let call = client.conn.open(at(0), &head, bytes(&req), true).unwrap();
  let to_server = client.says(at(0));
  assert_eq!(
    to_server,
    hex("02 02 08 08 04 10 b0 ea 01 18 01    05 02 04 02 08 07 24")
  );

  server.hears(at(0), &to_server);
  let Event::Opened(scall) = server.events()[0] else {
    panic!("expected Opened");
  };
  assert!(server.conn.head(scall).unwrap().lenient);
  assert!(server.conn.begin(scall));
  let report = hex("20");
  let ans = hex("0a 05 12 03 41 64 61");
  server.conn.give(scall, bytes(&report), false).unwrap();
  server.conn.give(scall, bytes(&ans), true).unwrap();
  server.conn.over(scall);

  let to_client = server.says(at(0));
  assert_eq!(
    to_client,
    hex("04 02 01 20    05 02 07 0a 05 12 03 41 64 61")
  );

  client.hears(at(0), &to_client);
  assert_eq!(client.events(), [Event::Something(call)]);
  assert_eq!(client.conn.take(call), Taken::Item(bytes(&report)));
  assert_eq!(client.conn.take(call), Taken::Item(bytes(&ans)));
  assert_eq!(client.conn.take(call), Taken::End);
}

#[test]
fn before_and_after_a_handler_began() {
  let mut client = open_client();
  let mut server = open_server();
  // Advance call numbers so the next call is 6.
  client.conn.life.has_opened(Number::new(4).unwrap());
  server.conn.life.has_opened(Number::new(4).unwrap());

  // Before a handler began (call 6): caller passes `not_begun = false`, machine MUST set `true`.
  let call6 = client
    .conn
    .open(
      at(0),
      &mutation_head(1, Some(30_000)),
      bytes(&hex("00 01")),
      false,
    )
    .unwrap();
  let to_server = client.says(at(0));
  assert_eq!(
    to_server,
    hex("02 06 06 08 05 10 b0 ea 01    04 06 02 00 01")
  );
  server.hears(at(0), &to_server);
  let Event::Opened(scall6) = server.events()[0] else {
    panic!("expected Opened");
  };
  let mut busy = Failure::new(Code::BUSY);
  busy.not_begun = false; // deliberately wrong; machine must override to true
  busy.after = Some(200);
  server.conn.fail(scall6, &busy, When::Now);
  let to_client = server.says(at(0));
  assert_eq!(to_client, hex("07 06 07 08 0b 10 01 18 c8 01"));

  client.hears(at(0), &to_client);
  let Taken::Failed(failed) = client.conn.take(call6) else {
    panic!("expected Failed");
  };
  assert_eq!(failed.code(), Code::BUSY);
  assert!(failed.not_begun());
  assert_eq!(failed.failure().after, Some(200));
  assert!(failed.may_go_again(false));

  // After a handler began (call 8): caller passes `not_begun = true`, machine MUST set `false`.
  let call8 = client
    .conn
    .open(
      at(0),
      &mutation_head(1, Some(29_790)),
      bytes(&hex("00 01")),
      false,
    )
    .unwrap();
  client
    .conn
    .give(
      call8,
      bytes(&hex("0a 09 08 e2 09 10 80 e2 cf aa 06")),
      false,
    )
    .unwrap();
  let to_server = client.says(at(0));
  assert_eq!(
    to_server,
    hex(
      "02 08 06 08 05 10 de e8 01    04 08 02 00 01    04 08 0b 0a 09 08 e2 09 10 80 e2 cf aa 06"
    )
  );

  server.hears(at(0), &to_server);
  let Event::Opened(scall8) = server.events()[0] else {
    panic!("expected Opened");
  };
  assert!(server.conn.begin(scall8));
  let mut exh = Failure::new(Code::EXHAUSTED);
  exh.not_begun = true; // deliberately wrong; machine must override to false
  server.conn.fail(scall8, &exh, When::Now);
  server.conn.over(scall8);
  let to_client = server.says(at(0));
  assert_eq!(to_client, hex("07 08 02 08 0d"));

  client.hears(at(0), &to_client);
  let Taken::Failed(failed) = client.conn.take(call8) else {
    panic!("expected Failed");
  };
  assert_eq!(failed.code(), Code::EXHAUSTED);
  assert!(!failed.not_begun());
  assert!(!failed.may_go_again(false));
  assert!(failed.may_go_again(true));
}

#[test]
fn both_ways_at_once() {
  // Five items each way, both with `last = true` and with `finish()`.
  for use_finish in [false, true] {
    let mut client = open_client();
    let mut server = open_server();

    let call = client
      .conn
      .open(at(0), &query_head(1, None), bytes(b"req-0"), false)
      .unwrap();
    exchange(&mut client, &mut server, at(0));
    let Event::Opened(scall) = server.events()[0] else {
      panic!("expected Opened");
    };
    assert!(server.conn.begin(scall));
    assert_eq!(server.conn.take(scall), Taken::Item(bytes(b"req-0")));

    // Interleave 4 more items each way.
    for i in 1..5usize {
      let req = std::format!("req-{i}");
      let ans = std::format!("ans-{}", i - 1);
      client
        .conn
        .give(call, bytes(req.as_bytes()), !use_finish && i == 4)
        .unwrap();
      server
        .conn
        .give(scall, bytes(ans.as_bytes()), false)
        .unwrap();
      exchange(&mut client, &mut server, at(0));
      assert_eq!(server.conn.take(scall), Taken::Item(bytes(req.as_bytes())));
      assert_eq!(client.conn.take(call), Taken::Item(bytes(ans.as_bytes())));
    }
    if use_finish {
      client.conn.finish(call);
      let end_wire = client.says(at(0));
      assert_eq!(end_wire, hex("06 02 00"));
      server.hears(at(0), &end_wire);
    }
    assert_eq!(server.conn.take(scall), Taken::End);

    server
      .conn
      .give(scall, bytes(b"ans-4"), !use_finish)
      .unwrap();
    if use_finish {
      server.conn.finish(scall);
    }
    server.conn.over(scall);
    exchange(&mut client, &mut server, at(0));
    assert_eq!(client.conn.take(call), Taken::Item(bytes(b"ans-4")));
    assert_eq!(client.conn.take(call), Taken::End);
    assert_eq!(client.conn.life.table.active_count(), 0);
    assert_eq!(server.conn.life.table.active_count(), 0);
  }

  // Empty stream back (`finish` alone) and empty last item (`05 02 00`).
  let mut client = open_client();
  let mut server = open_server();
  let call = client
    .conn
    .open(at(0), &query_head(1, None), bytes(b""), true)
    .unwrap();
  let wire = client.says(at(0));
  assert!(wire.ends_with(&hex("05 02 00")));
  server.hears(at(0), &wire);
  let Event::Opened(scall) = server.events()[0] else {
    panic!("expected Opened");
  };
  assert_eq!(server.conn.take(scall), Taken::Item(bytes(b"")));
  assert_eq!(server.conn.take(scall), Taken::End);
  assert!(server.conn.begin(scall));
  server.conn.finish(scall);
  server.conn.over(scall);
  let back = server.says(at(0));
  assert_eq!(back, hex("06 02 00"));
  client.hears(at(0), &back);
  assert_eq!(client.conn.take(call), Taken::End);
}

#[test]
fn items_of_every_size() {
  let sizes = [0usize, 1, 16_383, 16_384, 16_385, 100_000];
  for size in sizes {
    let mut client = open_client();
    let mut server = open_server();
    let payload: Vec<u8> = (0..size)
      .map(|i| (i.wrapping_mul(31) & 0xff) as u8)
      .collect();

    let call = client
      .conn
      .open(at(0), &query_head(1, None), bytes(&payload), true)
      .unwrap();
    let wire = client.says(at(0));
    let frames = parse_frames(&wire);
    assert_eq!(frames[0].0, Kind::Open);
    let item_frames = &frames[1..];
    let expected_pieces = if size == 0 {
      vec![(Kind::ItemLast, 0usize)]
    } else {
      let mut exp = vec![];
      let mut left = size;
      while left > MAX_BODY as usize {
        exp.push((Kind::ItemPiece, MAX_BODY as usize));
        left -= MAX_BODY as usize;
      }
      exp.push((Kind::ItemLast, left));
      exp
    };
    let got_pieces: Vec<(Kind, usize)> = item_frames.iter().map(|f| (f.0, f.2.len())).collect();
    assert_eq!(got_pieces, expected_pieces, "client size {size}");

    // Feed in odd-sized cuts (17 bytes at a time) to exercise streaming assembly.
    for chunk in wire.chunks(17) {
      server.hears(at(0), chunk);
    }
    let Event::Opened(scall) = server.events()[0] else {
      panic!("expected Opened");
    };
    assert_eq!(server.conn.take(scall), Taken::Item(bytes(&payload)));
    assert_eq!(server.conn.take(scall), Taken::End);

    // Send same size back from server.
    assert!(server.conn.begin(scall));
    server.conn.give(scall, bytes(&payload), true).unwrap();
    server.conn.over(scall);
    let back = server.says(at(0));
    let back_frames = parse_frames(&back);
    let back_pieces: Vec<(Kind, usize)> = back_frames.iter().map(|f| (f.0, f.2.len())).collect();
    assert_eq!(back_pieces, expected_pieces, "server size {size}");
    for chunk in back.chunks(29) {
      client.hears(at(0), chunk);
    }
    assert_eq!(client.conn.take(call), Taken::Item(bytes(&payload)));
    assert_eq!(client.conn.take(call), Taken::End);
  }
}

#[test]
fn refused_at_the_head() {
  let mut server = open_server();
  // Send OPEN alone — zero octets of the request yet.
  server.hears(at(0), &hex("02 02 06 08 04 10 b0 ea 01"));
  let events = server.events();
  let [Event::Opened(call)] = events.as_slice() else {
    panic!("expected Opened alone: {events:?}");
  };
  let call = *call;
  assert_eq!(server.conn.head(call), Some(query_head(1, Some(30_000))));
  server
    .conn
    .fail(call, &Failure::new(Code::NO_RIGHT), When::Now);
  assert_eq!(server.conn.head(call), None);
  let wire = server.says(at(0));
  // FAIL(NO_RIGHT, not_begun = true).
  assert_eq!(wire, hex("07 02 04 08 09 10 01"));
  assert_eq!(server.conn.life.table.active_count(), 0);

  // Subsequent request items are dropped cleanly.
  server.hears(at(0), &hex("05 02 04 02 08 07 14"));
  assert_eq!(server.events(), []);
  assert_eq!(server.says(at(0)), []);
}

#[test]
fn begin_says_no() {
  // Four ways a call ends between `take` and `begin`:
  // 1. caller sends STOP
  {
    let mut server = open_server();
    server.hears(at(0), &hex("02 02 06 08 04 10 b0 ea 01   04 02 02 00 01"));
    let Event::Opened(call) = server.events()[0] else {
      panic!("expected Opened");
    };
    assert_eq!(server.conn.take(call), Taken::Item(bytes(&hex("00 01"))));
    // Re-arm `Something` by taking `Nothing` before STOP arrives.
    assert_eq!(server.conn.take(call), Taken::Nothing);
    server.hears(at(0), &hex("08 02 01 00"));
    assert_eq!(
      server.events(),
      [Event::Something(call), Event::Stopped(call, Code::DONE)]
    );
    assert!(!server.conn.begin(call));
    assert_eq!(server.conn.life.table.active_count(), 0);
  }

  // 2. call meets its TIME deadline (5 s left -> expires before 25 s silence PING)
  {
    let mut server = open_server();
    server.hears(at(0), &hex("02 02 05 08 04 10 88 27   05 02 02 00 01"));
    let Event::Opened(call) = server.events()[0] else {
      panic!("expected Opened");
    };
    assert_eq!(server.conn.take(call), Taken::Item(bytes(&hex("00 01"))));
    server.run(at(5));
    assert_eq!(server.events(), [Event::Stopped(call, Code::TIME)]);
    assert!(!server.conn.begin(call));
    assert_eq!(server.says(at(5)), hex("07 02 04 08 0f 10 01"));
    assert_eq!(server.conn.life.table.active_count(), 0);
  }

  // 3. connection is cut
  {
    let mut server = open_server();
    server.hears(at(0), &hex("02 02 06 08 04 10 b0 ea 01   05 02 02 00 01"));
    let Event::Opened(call) = server.events()[0] else {
      panic!("expected Opened");
    };
    let _ = server.conn.take(call);
    assert_eq!(server.hears_end(at(1)), Then::Never);
    assert_eq!(
      server.events(),
      [Event::Stopped(call, Code::CUT), Event::Closed(Code::CUT)]
    );
    assert!(!server.conn.begin(call));
    assert_eq!(server.conn.life.table.active_count(), 0);
  }

  // 4. server leaves (`away(DONE)` cuts subscriptions immediately, and queries at deadline)
  {
    let mut server = open_server();
    // Subscription method: tag 1, Root::Subscription (2) -> raw = 6.
    server.hears(at(0), &hex("02 02 02 08 06   05 02 02 00 01"));
    let Event::Opened(call) = server.events()[0] else {
      panic!("expected Opened");
    };
    let _ = server.conn.take(call);
    server.conn.away(at(1), at(31), Code::DONE, &words());
    assert_eq!(server.events(), [Event::Stopped(call, Code::AWAY)]);
    assert!(!server.conn.begin(call));
    assert_eq!(
      server.says(at(1)),
      all(&["11 00 02 02 00", "07 02 04 08 12 10 01"])
    );
    assert_eq!(server.conn.life.table.active_count(), 0);
  }

  // Same four ways BEHIND `begin`: no `not_begun` mark, `Stopped`, place stays until `over`.
  // Test `TIME` behind `begin`, plus `begin` called twice returns true twice, plus `end` -> `Later`.
  {
    let mut server = open_server();
    server.hears(at(0), &hex("02 02 05 08 04 10 88 27   05 02 02 00 01"));
    let Event::Opened(call) = server.events()[0] else {
      panic!("expected Opened");
    };
    assert!(server.conn.begin(call));
    assert!(server.conn.begin(call));
    server.run(at(5));
    assert_eq!(server.events(), [Event::Stopped(call, Code::TIME)]);
    // No `not_begun` mark!
    assert_eq!(server.says(at(5)), hex("07 02 02 08 0f"));
    assert_eq!(server.conn.life.table.active_count(), 1);
    assert_eq!(server.conn.end(at(5), End::Broken), Ended::Later);
    server.conn.over(call);
    assert_eq!(server.conn.life.table.active_count(), 0);
    assert_eq!(server.conn.end(at(5), End::Broken), Ended::Done);
  }

  // `over` without an end sends `FAIL(INTERNAL)` without `not_begun`.
  {
    let mut server = open_server();
    server.hears(at(0), &hex("02 02 06 08 04 10 b0 ea 01   05 02 02 00 01"));
    let Event::Opened(call) = server.events()[0] else {
      panic!("expected Opened");
    };
    assert!(server.conn.begin(call));
    server.conn.over(call);
    assert_eq!(server.says(at(0)), hex("07 02 02 08 02"));
    assert_eq!(server.conn.life.table.active_count(), 0);
  }
}

#[test]
fn begin_behind_an_end() {
  #[derive(Clone, Copy)]
  enum EndKind {
    FailBehind,
    FailNow,
    Finish,
    LastGive,
  }

  for kind in [
    EndKind::FailBehind,
    EndKind::FailNow,
    EndKind::Finish,
    EndKind::LastGive,
  ] {
    for behind_item in [false, true] {
      let mut client = open_client();
      let mut server = open_server();
      let ccall = client
        .conn
        .open(
          at(0),
          &mutation_head(1, Some(30_000)),
          bytes(&hex("00 01")),
          true,
        )
        .unwrap();
      let to_s = client.says(at(0));
      server.hears(at(0), &to_s);
      let Event::Opened(scall) = server.events()[0] else {
        panic!("expected Opened");
      };
      assert_eq!(server.conn.take(scall), Taken::Item(bytes(&hex("00 01"))));
      assert_eq!(server.conn.take(scall), Taken::End);

      if behind_item {
        server.conn.give(scall, bytes(&[0xaa]), false).unwrap();
      }

      match kind {
        EndKind::FailBehind => {
          server
            .conn
            .fail(scall, &Failure::new(Code::BUSY), When::Behind);
        }
        EndKind::FailNow => {
          server
            .conn
            .fail(scall, &Failure::new(Code::BUSY), When::Now);
        }
        EndKind::Finish => server.conn.finish(scall),
        EndKind::LastGive => {
          server.conn.give(scall, bytes(&[0xbb]), true).unwrap();
        }
      }

      // `begin` behind any end says no and changes nothing; `give` behind it says `Over`.
      assert!(
        !server.conn.begin(scall),
        "begin must say no behind end (behind_item={behind_item})"
      );
      assert_eq!(server.conn.life.table.running_handlers(), 0);
      assert_eq!(
        server.conn.give(scall, bytes(&[0xcc]), true),
        Err(Back {
          why: Refused::Over,
          octets: bytes(&[0xcc]),
        })
      );

      // Drain server output; place frees without calling `over` since no handler ran.
      let to_c = server.says(at(0));
      assert_eq!(server.conn.life.table.active_count(), 0);
      assert_eq!(server.conn.life.table.running_handlers(), 0);

      client.hears(at(0), &to_c);
      let _ = client.events();

      match kind {
        EndKind::FailBehind => {
          if behind_item {
            assert_eq!(client.conn.take(ccall), Taken::Item(bytes(&[0xaa])));
            let Taken::Failed(failed) = client.conn.take(ccall) else {
              panic!("expected Failed");
            };
            assert_eq!(failed.code(), Code::BUSY);
            assert!(!failed.not_begun());
            assert!(!failed.may_go_again(false));
            assert!(!failed.may_go_again(true));
          } else {
            let Taken::Failed(failed) = client.conn.take(ccall) else {
              panic!("expected Failed");
            };
            assert_eq!(failed.code(), Code::BUSY);
            assert!(failed.not_begun());
            assert!(failed.may_go_again(false));
            assert!(failed.may_go_again(true));
          }
        }
        EndKind::FailNow => {
          let Taken::Failed(failed) = client.conn.take(ccall) else {
            panic!("expected Failed");
          };
          assert_eq!(failed.code(), Code::BUSY);
          if behind_item {
            assert!(!failed.not_begun());
            assert!(!failed.may_go_again(false));
            assert!(!failed.may_go_again(true));
          } else {
            assert!(failed.not_begun());
            assert!(failed.may_go_again(false));
            assert!(failed.may_go_again(true));
          }
        }
        EndKind::Finish => {
          if behind_item {
            assert_eq!(client.conn.take(ccall), Taken::Item(bytes(&[0xaa])));
          }
          assert_eq!(client.conn.take(ccall), Taken::End);
        }
        EndKind::LastGive => {
          if behind_item {
            assert_eq!(client.conn.take(ccall), Taken::Item(bytes(&[0xaa])));
          }
          assert_eq!(client.conn.take(ccall), Taken::Item(bytes(&[0xbb])));
          assert_eq!(client.conn.take(ccall), Taken::End);
        }
      }
      assert_eq!(client.conn.take(ccall), Taken::Nothing);
      assert_eq!(client.conn.life.table.active_count(), 0);
    }
  }
}

#[test]
fn refused_fail_body_keeps_not_begun() {
  for (wire, expect_not_begun) in [("07 02 04 08 0b 10 01", true), ("07 02 02 08 0b", false)] {
    let budget = Budget::new(usize::MAX);
    let mut client = Tried::<Client, Refusing>::new(
      client_options(),
      PipeKind::Octets,
      Refusing::new(budget.clone(), None),
    )
    .unwrap();
    let _ = client.says(at(0));
    client.hears(at(0), &hex(SERVER_FIRST));
    assert_eq!(client.events(), [Event::Hello]);

    let call = client
      .conn
      .open(
        at(0),
        &query_head(1, Some(30_000)),
        bytes(&hex("00 01")),
        true,
      )
      .unwrap();
    let _ = client.says(at(0));

    // Refuse `store_octets(body)` inside `fail_has_come` for a small inline FAIL body.
    client.conn.life.own.parts().refuse_next();
    client.hears(at(0), &hex(wire));
    assert_eq!(client.events(), [Event::Something(call)]);

    let Taken::Failed(failed) = client.conn.take(call) else {
      panic!("expected Failed");
    };
    assert_eq!(failed.code(), Code::BUSY);
    assert_eq!(failed.not_begun(), expect_not_begun);
    let parsed = failed.failure();
    assert_eq!(parsed.code, Code::BUSY);
    assert_eq!(parsed.not_begun, expect_not_begun);
    assert_eq!(failed.may_go_again(false), expect_not_begun);
    assert_eq!(failed.may_go_again(true), expect_not_begun);
    assert_eq!(client.conn.take(call), Taken::Nothing);
    assert_eq!(client.conn.life.table.active_count(), 0);
    drop(client);
    assert_eq!(budget.taken(), 0);
  }
}

#[test]
fn behind_and_now() {
  // `Behind`: three items queued, then `fail(Behind)` -> all three items, then `Failed`.
  {
    let mut client = open_client();
    let mut server = open_server();
    let call = client
      .conn
      .open(at(0), &query_head(1, None), bytes(b"q"), true)
      .unwrap();
    exchange(&mut client, &mut server, at(0));
    let Event::Opened(scall) = server.events()[0] else {
      panic!("expected Opened");
    };
    assert!(server.conn.begin(scall));
    server.conn.give(scall, bytes(b"one"), false).unwrap();
    server.conn.give(scall, bytes(b"two"), false).unwrap();
    server.conn.give(scall, bytes(b"three"), false).unwrap();
    server
      .conn
      .fail(scall, &Failure::new(Code::ERROR), When::Behind);
    server.conn.over(scall);
    exchange(&mut client, &mut server, at(0));
    assert_eq!(client.conn.take(call), Taken::Item(bytes(b"one")));
    assert_eq!(client.conn.take(call), Taken::Item(bytes(b"two")));
    assert_eq!(client.conn.take(call), Taken::Item(bytes(b"three")));
    let Taken::Failed(f) = client.conn.take(call) else {
      panic!("expected Failed");
    };
    assert_eq!(f.code(), Code::ERROR);
    assert!(!f.not_begun());
  }

  // `Now`: three items queued, first octet of item 1 written, then `fail(Now)`:
  // item 1 finishes writing whole, items 2 and 3 are dropped, then `FAIL`.
  {
    let mut client = open_client();
    let mut server = open_server();
    let call = client
      .conn
      .open(at(0), &query_head(1, None), bytes(b"q"), true)
      .unwrap();
    exchange(&mut client, &mut server, at(0));
    let Event::Opened(scall) = server.events()[0] else {
      panic!("expected Opened");
    };
    assert!(server.conn.begin(scall));
    server
      .conn
      .give(scall, bytes(b"first-item"), false)
      .unwrap();
    server
      .conn
      .give(scall, bytes(b"second-item"), false)
      .unwrap();
    server
      .conn
      .give(scall, bytes(b"third-item"), false)
      .unwrap();

    // Write only 1 octet of item 1 so it is half-written.
    let (mut wire, left) = server.output(at(0), 1);
    assert_eq!(wire.len(), 1);
    assert_eq!(left, Left::More);

    server
      .conn
      .fail(scall, &Failure::new(Code::INTERNAL), When::Now);
    server.conn.over(scall);
    wire.extend(server.says(at(0)));

    let frames = parse_frames(&wire);
    assert_eq!(frames.len(), 2, "only item 1 and FAIL: {frames:?}");
    assert_eq!(frames[0].0, Kind::Item);
    assert_eq!(frames[0].2, b"first-item");
    assert_eq!(frames[1].0, Kind::Fail);

    client.hears(at(0), &wire);
    assert_eq!(client.conn.take(call), Taken::Item(bytes(b"first-item")));
    let Taken::Failed(f) = client.conn.take(call) else {
      panic!("expected Failed");
    };
    assert_eq!(f.code(), Code::INTERNAL);
  }
}

#[test]
fn a_failure_that_does_not_fit() {
  let mut server = open_server();
  server.hears(at(0), &hex("02 02 06 08 04 10 b0 ea 01   05 02 02 00 01"));
  let Event::Opened(call) = server.events()[0] else {
    panic!("expected Opened");
  };
  assert!(server.conn.begin(call));
  let huge = vec![b'e'; MAX_BODY as usize];
  let mut failure = Failure::new(Code::ERROR);
  failure.error = Some(&huge);
  server.conn.fail(call, &failure, When::Now);
  server.conn.over(call);
  assert_eq!(server.says(at(0)), hex("07 02 02 08 02"));

  // Code 0 (`DONE`) is invalid in `FAIL` -> falls back to `INTERNAL` alone too.
  let mut server = open_server();
  server.hears(at(0), &hex("02 02 06 08 04 10 b0 ea 01   05 02 02 00 01"));
  let Event::Opened(call) = server.events()[0] else {
    panic!("expected Opened");
  };
  assert!(server.conn.begin(call));
  server.conn.fail(call, &Failure::new(Code::DONE), When::Now);
  server.conn.over(call);
  assert_eq!(server.says(at(0)), hex("07 02 02 08 02"));
}

#[test]
fn enough() {
  let mut client = open_client();
  let mut server = open_server();

  let call = client
    .conn
    .open(at(0), &query_head(1, None), bytes(b"req-0"), false)
    .unwrap();
  let first = client.says(at(0));
  server.hears(at(0), &first);
  let Event::Opened(scall) = server.events()[0] else {
    panic!("expected Opened");
  };
  assert!(server.conn.begin(scall));
  assert_eq!(server.conn.take(scall), Taken::Item(bytes(b"req-0")));

  // Client sends item 1 onto the wire AND queues item 2 in its outgoing queue.
  client.conn.give(call, bytes(b"in-flight"), false).unwrap();
  let in_flight = client.says(at(0));
  client.conn.give(call, bytes(b"queued"), false).unwrap();

  // Server stops reading request items, then still answers.
  server.conn.stop(scall, Code::DONE);
  let stop_wire = server.says(at(0));
  assert_eq!(stop_wire, hex("08 02 01 00"));

  // In-flight item arrives at server in `Enough`: dropped cleanly.
  server.hears(at(0), &in_flight);
  assert_eq!(server.conn.take(scall), Taken::Nothing);

  // Client receives `STOP` -> `Enough`, queued item dropped, `give` returns `Over`.
  client.hears(at(0), &stop_wire);
  assert_eq!(client.events(), [Event::Enough(call, Code::DONE)]);
  assert_eq!(client.says(at(0)), []);
  assert_eq!(
    client.conn.give(call, bytes(b"more"), false),
    Err(Back {
      why: Refused::Over,
      octets: bytes(b"more"),
    })
  );

  // Server still sends its answer.
  server.conn.give(scall, bytes(b"answer"), true).unwrap();
  server.conn.over(scall);
  let ans_wire = server.says(at(0));
  client.hears(at(0), &ans_wire);
  assert_eq!(client.conn.take(call), Taken::Item(bytes(b"answer")));
  assert_eq!(client.conn.take(call), Taken::End);
}

#[test]
fn both_give_up_at_once() {
  let mut client = open_client();
  let mut server = open_server();

  let call = client
    .conn
    .open(at(0), &query_head(1, None), bytes(b"req"), true)
    .unwrap();
  exchange(&mut client, &mut server, at(0));
  let Event::Opened(scall) = server.events()[0] else {
    panic!("expected Opened");
  };
  assert!(server.conn.begin(scall));

  // Client stops while server fails — frames cross on the wire.
  client.conn.stop(call, Code::DONE);
  server
    .conn
    .fail(scall, &Failure::new(Code::TIME), When::Now);
  let c_wire = client.says(at(0));
  let s_wire = server.says(at(0));
  assert_eq!(c_wire, hex("08 02 01 00"));
  assert_eq!(s_wire, hex("07 02 02 08 0f"));

  let c_pat = client.conn.life.patience_left();
  let s_pat = server.conn.life.patience_left();
  client.hears(at(0), &s_wire);
  server.hears(at(0), &c_wire);

  // Each drops what has crossed its own end, and nobody pays for it.
  assert_eq!(client.conn.life.patience_left(), c_pat);
  assert_eq!(server.conn.life.patience_left(), s_pat);
  assert_eq!(client.conn.life.table.active_count(), 0);
  // Server place stays until `over`.
  assert_eq!(server.conn.life.table.active_count(), 1);
  server.conn.over(scall);
  assert_eq!(server.conn.life.table.active_count(), 0);
}

#[test]
fn a_place_is_free_when_its_handler_has_ended() {
  let mut server = open_server();
  let mut scalls = vec![];

  // Open 256 calls, begin every handler, and let the caller STOP all 256.
  for n in 1..=256u64 {
    let mut open_frame = vec![0x02];
    let mut num = 2 * n;
    while num > 0x7f {
      open_frame.push(num as u8 | 0x80);
      num >>= 7;
    }
    open_frame.push(num as u8);
    open_frame.extend(hex("02 08 04"));
    server.hears(at(0), &open_frame);
    let Event::Opened(scall) = server.events()[0] else {
      panic!("expected Opened for {n}");
    };
    assert!(server.conn.begin(scall));
    scalls.push(scall);

    let mut stop_frame = vec![0x08];
    let mut num = 2 * n;
    while num > 0x7f {
      stop_frame.push(num as u8 | 0x80);
      num >>= 7;
    }
    stop_frame.push(num as u8);
    stop_frame.extend(hex("01 00"));
    server.hears(at(0), &stop_frame);
    assert_eq!(
      server.events(),
      [Event::Something(scall), Event::Stopped(scall, Code::DONE)]
    );
  }
  assert_eq!(server.conn.life.table.active_count(), 256);

  // 257th call (514) is refused with BUSY, not begun.
  let open_514 = hex("02 82 04 02 08 04");
  server.hears(at(0), &open_514);
  assert_eq!(server.events(), []);
  assert_eq!(server.says(at(0)), hex("07 82 04 04 08 0b 10 01"));

  // One `over`, and the 258th call (516) is taken!
  server.conn.over(scalls[0]);
  assert_eq!(server.conn.life.table.active_count(), 255);
  let open_516 = hex("02 84 04 02 08 04");
  server.hears(at(0), &open_516);
  let events = server.events();
  assert!(matches!(events.as_slice(), [Event::Opened(_)]));
  assert_eq!(server.conn.life.table.active_count(), 256);
}

#[test]
fn arguments_that_were_cut() {
  // 1. Caller sends STOP in the middle of a request stream (and mid-ITEM_PIECE).
  {
    let mut server = open_server();
    server.hears(at(0), &hex("02 02 02 08 04   04 02 02 00 01"));
    let events = server.events();
    let Event::Opened(call) = events[0] else {
      panic!("expected Opened: {events:?}");
    };
    server.hears(at(0), &hex("03 02 02 aa bb   08 02 01 00"));
    assert_eq!(server.conn.take(call), Taken::Item(bytes(&hex("00 01"))));
    assert_eq!(server.conn.take(call), Taken::Cut(Code::DONE));
    assert_eq!(server.conn.take(call), Taken::Nothing);
  }

  // 2. Connection breaks mid-stream (`Input::End`).
  {
    let mut server = open_server();
    server.hears(at(0), &hex("02 02 02 08 04   04 02 02 00 01"));
    let Event::Opened(call) = server.events()[0] else {
      panic!("expected Opened");
    };
    assert!(server.conn.begin(call));
    let _ = server.hears_end(at(1));
    assert_eq!(server.conn.take(call), Taken::Item(bytes(&hex("00 01"))));
    assert_eq!(server.conn.take(call), Taken::Cut(Code::CUT));
    assert_eq!(server.conn.take(call), Taken::Nothing);
    server.conn.over(call);
  }

  // 3. Call hits its TIME deadline mid-stream.
  {
    let mut server = open_server();
    server.hears(at(0), &hex("02 02 02 08 04   04 02 02 00 01"));
    let Event::Opened(call) = server.events()[0] else {
      panic!("expected Opened");
    };
    assert!(server.conn.begin(call));
    server.run(at(30));
    assert_eq!(server.conn.take(call), Taken::Item(bytes(&hex("00 01"))));
    assert_eq!(server.conn.take(call), Taken::Cut(Code::TIME));
    assert_eq!(server.conn.take(call), Taken::Nothing);
    server.conn.over(call);
  }
}

#[test]
fn time() {
  // Client `left`: expires at exact instant, not 1 ns before; writes STOP(TIME).
  {
    let mut client = open_client();
    let call = client
      .conn
      .open(at(0), &query_head(1, Some(5_000)), bytes(b"q"), true)
      .unwrap();
    let _ = client.says(at(0));
    assert_eq!(client.conn.due(), Some(at(5)));
    client.run(at(5) - NANO);
    assert_eq!(client.says(at(5) - NANO), []);
    assert_eq!(client.conn.take(call), Taken::Nothing);

    client.run(at(5));
    assert_eq!(client.says(at(5)), hex("08 02 01 0f"));
    let Taken::Failed(f) = client.conn.take(call) else {
      panic!("expected Failed(TIME)");
    };
    assert_eq!(f.code(), Code::TIME);
    assert!(!f.not_begun());
    assert!(!f.may_go_again(true));
  }

  // Client without `left` and client subscription with `left`: neither has a client call timer.
  {
    let mut client = open_client();
    let q = client
      .conn
      .open(at(0), &query_head(1, None), bytes(b"q"), true)
      .unwrap();
    let s = client
      .conn
      .open(at(0), &sub_head(1, Some(5_000)), bytes(b"s"), true)
      .unwrap();
    let _ = client.says(at(0));
    assert_eq!(client.conn.due(), Some(at(25))); // only silence PING, no call timer
    client.run(at(10));
    assert_eq!(client.conn.take(q), Taken::Nothing);
    assert_eq!(client.conn.take(s), Taken::Nothing);
  }

  // Server `left == 0`: refused by ring with `TIME`, `not_begun`.
  {
    let mut server = open_server();
    server.hears(at(0), &hex("02 02 04 08 04 10 00"));
    assert_eq!(server.events(), []);
    assert_eq!(server.says(at(0)), hex("07 02 04 08 0f 10 01"));
  }

  // Server takes `min(limits.time, head.left)`: 5s < 30s -> expires at 5s, not 5s - 1ns.
  {
    let mut server = open_server();
    // Query 1, left = 5,000 ms (88 27).
    server.hears(at(0), &hex("02 02 05 08 04 10 88 27"));
    let Event::Opened(call) = server.events()[0] else {
      panic!("expected Opened");
    };
    assert_eq!(server.conn.due(), Some(at(5)));
    server.run(at(5) - NANO);
    assert_eq!(server.says(at(5) - NANO), []);
    server.run(at(5));
    assert_eq!(server.says(at(5)), hex("07 02 04 08 0f 10 01"));
    assert_eq!(
      server.events(),
      [Event::Something(call), Event::Stopped(call, Code::TIME)]
    );
  }

  // Server subscription: expires before `begin`, lives on after `begin`!
  {
    let mut server = open_server();
    // Subscription 1 (raw 6), left = 5,000 ms (88 27).
    server.hears(at(0), &hex("02 02 05 08 06 10 88 27   05 02 01 00"));
    let Event::Opened(sub) = server.events()[0] else {
      panic!("expected Opened");
    };
    assert!(server.conn.begin(sub));
    server.run(at(5));
    assert_eq!(server.says(at(5)), []);
    assert_eq!(server.events(), []);
    // Still alive past server default 30 s too (keep connection alive with a PING).
    server.hears(at(20), &hex("0f 00 08 01 00 00 00 00 00 00 00"));
    let _ = server.says(at(20));
    server.run(at(35));
    assert_eq!(server.events(), []);
    server.conn.give(sub, bytes(b"tick"), true).unwrap();
    server.conn.over(sub);
    assert!(!server.says(at(35)).is_empty());
  }
}

#[test]
fn may_it_go_again() {
  use crate::record::GoesAgain;
  let codes = [
    (Code::BUSY, GoesAgain::NotBegun),
    (Code::RATE, GoesAgain::NotBegun),
    (Code::EXHAUSTED, GoesAgain::ByRule),
    (Code::CUT, GoesAgain::ByRule),
    (Code::AWAY, GoesAgain::NotBegunOrByRule),
    (Code::ERROR, GoesAgain::Never),
    (Code::INTERNAL, GoesAgain::Never),
    (Code::TIME, GoesAgain::Never),
    (Code::TOO_LONG, GoesAgain::Never),
    (Code::SLOW, GoesAgain::Never),
    (Code::UNKNOWN_METHOD, GoesAgain::Never),
    (Code::from_raw(999), GoesAgain::Never),
  ];

  for (code, policy) in codes {
    for not_begun in [false, true] {
      for never_left in [false, true] {
        for has_taken in [false, true] {
          for repeatable in [false, true] {
            let f = Failed::<Plain>::local(code, not_begun, never_left).with_taken(has_taken);
            let expected = if never_left {
              true
            } else {
              match policy {
                GoesAgain::Never => false,
                GoesAgain::NotBegun => not_begun,
                GoesAgain::ByRule => repeatable && !has_taken,
                GoesAgain::NotBegunOrByRule => not_begun || (repeatable && !has_taken),
              }
            };
            assert_eq!(
              f.may_go_again(repeatable),
              expected,
              "code={code:?} not_begun={not_begun} never_left={never_left} has_taken={has_taken} repeatable={repeatable}"
            );
          }
        }
      }
    }
  }

  // End-to-end check: taking an item before `FAIL(EXHAUSTED)` flips `may_go_again(true)` to false!
  for take_first_item in [false, true] {
    let mut client = open_client();
    let mut server = open_server();
    let call = client
      .conn
      .open(at(0), &query_head(1, None), bytes(b"q"), true)
      .unwrap();
    exchange(&mut client, &mut server, at(0));
    let Event::Opened(scall) = server.events()[0] else {
      panic!("expected Opened");
    };
    assert!(server.conn.begin(scall));
    if take_first_item {
      server.conn.give(scall, bytes(b"part"), false).unwrap();
    }
    server
      .conn
      .fail(scall, &Failure::new(Code::EXHAUSTED), When::Behind);
    server.conn.over(scall);
    exchange(&mut client, &mut server, at(0));
    if take_first_item {
      assert_eq!(client.conn.take(call), Taken::Item(bytes(b"part")));
    }
    let Taken::Failed(failed) = client.conn.take(call) else {
      panic!("expected Failed");
    };
    assert_eq!(failed.may_go_again(true), !take_first_item);
    assert!(!failed.may_go_again(false));
  }
}

#[test]
fn leaving_with_calls() {
  // 1. Calls 38 and 40 run, 42 is on its way: AWAY names 40; 42 dropped with items at server,
  //    Failed(AWAY, not_begun) at client; 38 and 40 finish; then connection ends cleanly.
  {
    let mut client = open_client();
    let mut server = open_server();
    client.conn.life.has_opened(Number::new(36).unwrap());
    server.conn.life.has_opened(Number::new(36).unwrap());

    let c38 = client
      .conn
      .open(at(0), &query_head(1, None), bytes(b"38"), true)
      .unwrap();
    let c40 = client
      .conn
      .open(at(0), &query_head(1, None), bytes(b"40"), true)
      .unwrap();
    let wire_38_40 = client.says(at(0));
    server.hears(at(0), &wire_38_40);
    let sevents = server.events();
    let (Event::Opened(s38), Event::Opened(s40)) = (sevents[0], sevents[2]) else {
      panic!("expected Opened 38, 40: {sevents:?}");
    };
    assert!(server.conn.begin(s38));
    assert!(server.conn.begin(s40));

    // Call 42 is on its way when server calls `away(DONE)`.
    let c42 = client
      .conn
      .open(at(0), &query_head(1, None), bytes(b"42"), true)
      .unwrap();
    let wire_42 = client.says(at(0));
    server.conn.away(at(1), at(31), Code::DONE, &words());
    let away_wire = server.says(at(1));
    assert_eq!(away_wire, hex("11 00 02 28 00")); // AWAY(40, DONE)

    // Call 42 arrives behind server's AWAY -> dropped without a word, and further frames dropped.
    server.hears(at(1), &wire_42);
    server.hears(at(1), &hex("04 2a 01 00"));
    assert_eq!(server.events(), []);
    assert_eq!(server.says(at(1)), []);

    // Client hears AWAY(40, DONE) -> 42 is immediately Failed(AWAY, not_begun), 38 & 40 go on.
    client.hears(at(1), &away_wire);
    let Taken::Failed(f42) = client.conn.take(c42) else {
      panic!("expected Failed(AWAY) for 42");
    };
    assert_eq!(f42.code(), Code::AWAY);
    assert!(f42.not_begun());
    assert!(f42.may_go_again(false));
    assert_eq!(client.conn.take(c38), Taken::Nothing);
    assert_eq!(client.conn.take(c40), Taken::Nothing);

    // 38 and 40 finish, then server ends cleanly.
    server.conn.give(s38, bytes(b"a38"), true).unwrap();
    server.conn.over(s38);
    server.conn.give(s40, bytes(b"a40"), true).unwrap();
    server.conn.over(s40);
    let (ans_wire, left) = server.says_until(at(2));
    assert_eq!(left, Left::End(Ending::Linger));
    assert_eq!(server.events(), [Event::Closed(Code::DONE)]);
    client.hears(at(2), &ans_wire);
    assert_eq!(client.conn.take(c38), Taken::Item(bytes(b"a38")));
    assert_eq!(client.conn.take(c38), Taken::End);
    assert_eq!(client.conn.take(c40), Taken::Item(bytes(b"a40")));
    assert_eq!(client.conn.take(c40), Taken::End);
  }

  // 2. Call 38 does not end before `away`'s deadline -> FAIL(AWAY) at `until`.
  {
    let mut server = open_server();
    server.conn.life.has_opened(Number::new(36).unwrap());
    server.hears(at(0), &hex("02 26 02 08 04   05 26 01 00"));
    let Event::Opened(s38) = server.events()[0] else {
      panic!("expected Opened 38");
    };
    assert!(server.conn.begin(s38));
    server.conn.away(at(1), at(10), Code::DONE, &words());
    assert_eq!(server.says(at(1)), hex("11 00 02 26 00"));
    server.run(at(10));
    assert_eq!(server.events(), [Event::Stopped(s38, Code::AWAY)]);
    let (wire, left) = server.says_until(at(10));
    assert_eq!(wire, hex("07 26 02 08 12"));
    assert_eq!(left, Left::End(Ending::Linger));
    assert_eq!(server.events(), [Event::Closed(Code::DONE)]);
    server.conn.over(s38);
  }

  // 3. Call 40 has ALREADY ended at server (answer queued, not yet written) when `away` is said:
  //    AWAY STILL names 40, and a second AWAY that cuts STILL names 40!
  {
    let mut server = open_server();
    server.conn.life.has_opened(Number::new(38).unwrap());
    server.hears(at(0), &hex("02 28 02 08 04   05 28 01 00"));
    let Event::Opened(s40) = server.events()[0] else {
      panic!("expected Opened 40");
    };
    assert!(server.conn.begin(s40));
    server.conn.give(s40, bytes(b"ok"), true).unwrap();
    server.conn.over(s40);
    // Do NOT flush yet — answer waits, call 40 is Over once ITEM_LAST begins, or already `send_closed`.
    server.conn.away(at(1), at(31), Code::DONE, &words());
    // Write first AWAY (priority 1), then cut with a second AWAY before answer goes.
    assert_eq!(server.output(at(1), 5).0, hex("11 00 02 28 00"));
    server.conn.away(at(1), at(1), Code::INTERNAL, &words());
    let (wire, left) = server.says_until(at(1));
    assert_eq!(wire, hex("11 00 02 28 02"));
    assert_eq!(left, Left::End(Ending::Linger));
  }

  // 4. Hand-written server: AWAY(40, DONE) then AWAY(38, INTERNAL) -> PROTOCOL, call 40 is
  //    Failed(CUT) and NEVER `not_begun`; same with 42 behind 40; AWAY 44 and 41 -> PROTOCOL.
  for bad_second in ["11 00 02 26 02", "11 00 02 2a 02"] {
    let mut client = open_client();
    client.conn.life.has_opened(Number::new(36).unwrap());
    let c38 = client
      .conn
      .open(at(0), &query_head(1, None), bytes(b"38"), true)
      .unwrap();
    let c40 = client
      .conn
      .open(at(0), &query_head(1, None), bytes(b"40"), true)
      .unwrap();
    let c42 = client
      .conn
      .open(at(0), &query_head(1, None), bytes(b"42"), true)
      .unwrap();
    let _ = client.says(at(0));

    client.hears(at(1), &hex("11 00 02 28 00")); // AWAY(40, DONE)
    let Taken::Failed(f42) = client.conn.take(c42) else {
      panic!("expected 42 failed AWAY");
    };
    assert_eq!(f42.code(), Code::AWAY);
    assert!(f42.not_begun());

    assert_eq!(client.offer(at(2), &hex(bad_second)).then, Then::Never);
    assert_eq!(client.says(at(2)), hex("11 00 02 00 20")); // PROTOCOL
    for c in [c38, c40] {
      let Taken::Failed(f) = client.conn.take(c) else {
        panic!("expected Failed(CUT)");
      };
      assert_eq!(f.code(), Code::CUT);
      assert!(!f.not_begun());
      assert!(!f.may_go_again(false));
    }
  }

  for bad_first in ["11 00 02 2c 00", "11 00 02 29 00"] {
    let mut client = open_client();
    client.conn.life.has_opened(Number::new(36).unwrap());
    let _ = client
      .conn
      .open(at(0), &query_head(1, None), bytes(b"38"), true)
      .unwrap();
    let _ = client
      .conn
      .open(at(0), &query_head(1, None), bytes(b"40"), true)
      .unwrap();
    let _ = client
      .conn
      .open(at(0), &query_head(1, None), bytes(b"42"), true)
      .unwrap();
    let _ = client.says(at(0));
    assert_eq!(client.offer(at(1), &hex(bad_first)).then, Then::Never);
    assert_eq!(client.says(at(1)), hex("11 00 02 00 20"));
  }

  // 5. Subscription on server ends immediately with `FAIL(AWAY)` when server calls `away(DONE)`.
  {
    let mut server = open_server();
    server.hears(at(0), &hex("02 02 02 08 06   05 02 01 00"));
    let Event::Opened(sub) = server.events()[0] else {
      panic!("expected Opened");
    };
    assert!(server.conn.begin(sub));
    server.conn.away(at(1), at(31), Code::DONE, &words());
    assert_eq!(server.events(), [Event::Stopped(sub, Code::AWAY)]);
    let (wire, left) = server.says_until(at(1));
    assert_eq!(wire, all(&["11 00 02 02 00", "07 02 02 08 12"]));
    assert_eq!(left, Left::End(Ending::Linger));
    server.conn.over(sub);
  }
}

#[test]
fn too_long() {
  let big_limits = Limits {
    room: 2_000_000,
    room_of_all: 4_000_000,
    request: 1_048_576,
    item: 1_048_576,
    ..Limits::SERVER
  };

  // 1. Request of 1,048,577 octets refused AT THE HEAD of the 65th frame (body never offered!).
  {
    let mut server = open_server_with(ServerOptions {
      limits: big_limits,
      ..server_options()
    });
    server.hears(at(0), &hex("02 02 02 08 04"));
    let Event::Opened(call) = server.events()[0] else {
      panic!("expected Opened");
    };
    let mut piece = hex("03 02 80 80 01");
    piece.resize(5 + MAX_BODY as usize, 0xaa);
    for _ in 0..64 {
      server.hears(at(0), &piece);
    }
    assert_eq!(server.events(), []);
    // Offer ONLY the 3-byte head of the 65th frame (`ITEM_LAST`, len = 1) — NOT its body!
    server.hears(at(0), &hex("05 02 01"));
    assert_eq!(
      server.events(),
      [Event::Something(call), Event::Stopped(call, Code::TOO_LONG)]
    );
    assert_eq!(server.says(at(0)), hex("07 02 04 08 0e 10 01"));
    // Offering the 1-byte body afterwards is dropped cleanly.
    server.hears(at(0), &[0xbb]);
    assert_eq!(server.says(at(0)), []);
  }

  // 2. Answer item of 1,048,577 octets at client refused AT THE HEAD -> STOP(TOO_LONG) + Failed.
  {
    let mut client = Tried::<Client>::new(
      ClientOptions {
        limits: Limits {
          room: 2_000_000,
          room_of_all: 4_000_000,
          item: 1_048_576,
          ..Limits::CLIENT
        },
        ..client_options()
      },
      PipeKind::Octets,
      plain(),
    )
    .unwrap();
    let _ = client.says(at(0));
    client.hears(at(0), &hex(SERVER_FIRST));
    assert_eq!(client.events(), [Event::Hello]);
    let call = client
      .conn
      .open(at(0), &query_head(1, None), bytes(b"q"), true)
      .unwrap();
    let _ = client.says(at(0));

    let mut piece = hex("03 02 80 80 01");
    piece.resize(5 + MAX_BODY as usize, 0xaa);
    for _ in 0..64 {
      client.hears(at(0), &piece);
    }
    client.hears(at(0), &hex("05 02 01"));
    assert_eq!(client.says(at(0)), hex("08 02 01 0e"));
    let Taken::Failed(f) = client.conn.take(call) else {
      panic!("expected Failed(TOO_LONG)");
    };
    assert_eq!(f.code(), Code::TOO_LONG);
    assert!(!f.may_go_again(true));
  }

  // 3. Local `open` and `give` reject items above peer's `request` / `item` with `TooLong`.
  {
    let mut client = open_client();
    let too_big_req = bytes(&vec![0u8; 1_048_577]);
    let err = client
      .conn
      .open(at(0), &query_head(1, None), too_big_req.clone(), true)
      .unwrap_err();
    assert_eq!(err.why, Refused::TooLong);
    assert_eq!(err.octets, too_big_req);
  }
}

#[test]
fn late_verbs_meet_nothing() {
  let mut client = open_client();
  let mut server = open_server();

  // Complete call 2 so its slot is freed, then open call 4 which reuses slot 0.
  let old_c = client
    .conn
    .open(at(0), &query_head(1, None), bytes(b"1"), true)
    .unwrap();
  exchange(&mut client, &mut server, at(0));
  let Event::Opened(old_s) = server.events()[0] else {
    panic!("expected Opened");
  };
  assert!(server.conn.begin(old_s));
  server.conn.give(old_s, bytes(b"a"), true).unwrap();
  server.conn.over(old_s);
  exchange(&mut client, &mut server, at(0));
  assert_eq!(client.conn.take(old_c), Taken::Item(bytes(b"a")));
  assert_eq!(client.conn.take(old_c), Taken::End);

  // Call 4 reuses the freed place on both sides.
  let new_c = client
    .conn
    .open(at(0), &query_head(1, None), bytes(b"2"), false)
    .unwrap();
  exchange(&mut client, &mut server, at(0));
  let Event::Opened(new_s) = server.events()[0] else {
    panic!("expected Opened");
  };
  assert_ne!(old_c, new_c);
  assert_ne!(old_s, new_s);

  // Every verb on the stale handles meets nothing and leaves call 4 untouched!
  assert_eq!(client.conn.head(old_c), None);
  assert_eq!(client.conn.take(old_c), Taken::Nothing);
  assert_eq!(
    client.conn.give(old_c, bytes(b"x"), true).unwrap_err().why,
    Refused::Over
  );
  client.conn.finish(old_c);
  client.conn.stop(old_c, Code::DONE);

  assert_eq!(server.conn.head(old_s), None);
  assert_eq!(server.conn.take(old_s), Taken::Nothing);
  assert_eq!(
    server.conn.give(old_s, bytes(b"x"), true).unwrap_err().why,
    Refused::Over
  );
  server.conn.finish(old_s);
  server.conn.stop(old_s, Code::DONE);
  assert!(!server.conn.begin(old_s));
  server
    .conn
    .fail(old_s, &Failure::new(Code::INTERNAL), When::Now);
  server.conn.over(old_s);

  // Call 4 is completely unaffected and completes normally.
  assert_eq!(server.conn.head(new_s), Some(query_head(1, None)));
  assert!(server.conn.begin(new_s));
  assert_eq!(server.conn.take(new_s), Taken::Item(bytes(b"2")));
  server.conn.give(new_s, bytes(b"b"), true).unwrap();
  server.conn.over(new_s);
  exchange(&mut client, &mut server, at(0));
  assert_eq!(client.conn.take(new_c), Taken::Item(bytes(b"b")));
  assert_eq!(client.conn.take(new_c), Taken::End);
}

#[test]
fn events_are_said_once() {
  // 1. `Something` fires once until `take` returns `Nothing`, then once again.
  {
    let mut server = open_server();
    server.hears(at(0), &hex("02 02 02 08 04   04 02 01 01   04 02 01 02"));
    let events = server.events();
    let [Event::Opened(call), Event::Something(c2)] = events.as_slice() else {
      panic!("expected Opened + single Something: {events:?}");
    };
    assert_eq!(call, c2);
    let call = *call;

    // A third item arrives before `take` has said `Nothing` -> NO second `Something`.
    server.hears(at(0), &hex("04 02 01 03"));
    assert_eq!(server.events(), []);

    assert_eq!(server.conn.take(call), Taken::Item(bytes(&[1])));
    assert_eq!(server.conn.take(call), Taken::Item(bytes(&[2])));
    assert_eq!(server.conn.take(call), Taken::Item(bytes(&[3])));
    // Still no `Nothing` returned yet -> another item does not trigger `Something`.
    server.hears(at(0), &hex("04 02 01 04"));
    assert_eq!(server.events(), []);
    assert_eq!(server.conn.take(call), Taken::Item(bytes(&[4])));
    // NOW `take` returns `Nothing` -> re-arms `Something`.
    assert_eq!(server.conn.take(call), Taken::Nothing);
    server.hears(at(0), &hex("05 02 01 05"));
    assert_eq!(server.events(), [Event::Something(call)]);
    assert_eq!(server.conn.take(call), Taken::Item(bytes(&[5])));
    assert_eq!(server.conn.take(call), Taken::End);
  }

  // 2. A call that comes and goes in one `input`: neither `Opened` nor `Stopped`.
  {
    let mut server = open_server();
    server.hears(at(0), &hex("02 02 02 08 04   08 02 01 00"));
    assert_eq!(server.events(), []);
    assert_eq!(server.conn.life.table.active_count(), 0);
  }

  // 3. `Free` emitted behind `Full`, and poll order: Hello -> calls -> Free -> Away -> Closed.
  {
    let mut client = new_client();
    let _ = client.says(at(0));
    let err = client
      .conn
      .open(at(0), &query_head(1, None), bytes(b"q"), true)
      .unwrap_err();
    assert_eq!(err.why, Refused::Full);
    client.hears(at(0), &hex(SERVER_FIRST));
    assert_eq!(client.events(), [Event::Hello, Event::Free]);
  }
}

#[test]
fn the_order_of_writing() {
  // Server owes at once: HELLO, AWAY, PONG, PING, refusal, call small frame (END), and item.
  // First verify priority on an open server: AWAY > PONG > PING > refusal > call small > Turns item.
  {
    let mut server = open_server_with(ServerOptions {
      limits: Limits {
        calls: 16,
        ..Limits::SERVER
      },
      ..server_options()
    });

    // Open 16 calls (2..=32) so the 17th (34) becomes a refusal!
    let mut scalls = vec![];
    for n in 1..=16u64 {
      let open = [0x02, (2 * n) as u8, 0x02, 0x08, 0x04];
      server.hears(at(0), &open);
      let Event::Opened(c) = server.events()[0] else {
        panic!("expected Opened");
      };
      assert!(server.conn.begin(c));
      scalls.push(c);
    }
    // Queue an item on call 2 (Turns), a small frame (END) on call 4 (call small), and a refusal on 34.
    server
      .conn
      .give(scalls[0], bytes(b"item-2"), false)
      .unwrap();
    server.conn.finish(scalls[1]);
    // 17th OPEN -> refusal for call 34.
    server.hears(at(0), &hex("02 22 02 08 04"));
    // Trigger PING at 25s, then receive a PING -> PONG, then call away(DONE).
    server.run(at(25));
    server.hears(at(25), &hex("0f 00 08 01 00 00 00 00 00 00 00"));
    server.conn.away(at(25), at(55), Code::DONE, &words());

    let wire = server.says(at(25));
    let frames = parse_frames(&wire);
    let summary: Vec<(Kind, u64)> = frames.iter().map(|f| (f.0, f.1)).collect();
    assert_eq!(
      summary,
      [
        (Kind::Away, 0),
        (Kind::Pong, 0),
        (Kind::Ping, 0),
        (Kind::Fail, 34), // refusal ring
        (Kind::End, 4),   // call small frame
        (Kind::Item, 2),  // Turns item
      ]
    );
  }

  // Client: OPENs go in oldest-mark order before any Turns item; Fair interleaves items 1-by-1.
  {
    let mut client = open_client();
    let c2 = client
      .conn
      .open(at(0), &query_head(1, None), bytes(b"a1"), false)
      .unwrap();
    let c4 = client
      .conn
      .open(at(0), &query_head(1, None), bytes(b"b1"), false)
      .unwrap();
    client.conn.give(c2, bytes(b"a2"), true).unwrap();
    client.conn.give(c4, bytes(b"b2"), true).unwrap();

    let wire = client.says(at(0));
    let frames = parse_frames(&wire);
    let summary: Vec<(Kind, u64)> = frames.iter().map(|f| (f.0, f.1)).collect();
    assert_eq!(
      summary,
      [
        (Kind::Open, 2),
        (Kind::Open, 4),
        (Kind::Item, 2),
        (Kind::Item, 4),
        (Kind::ItemLast, 2),
        (Kind::ItemLast, 4),
      ]
    );
  }

  // Messages mode checks 16,397-octet room before asking `Turns`, so no frame crosses a message.
  {
    let mut client = Tried::<Client>::new(client_options(), PipeKind::Messages, plain()).unwrap();
    let _ = client.says(at(0));
    client.hears(at(0), &hex(SERVER_FIRST)[4..]);
    assert_eq!(client.hears_border(at(0)), Then::More);
    let big = vec![b'z'; MAX_BODY as usize];
    let c2 = client
      .conn
      .open(at(0), &query_head(1, None), bytes(&big), false)
      .unwrap();
    client.conn.give(c2, bytes(&big), true).unwrap();
    let (msg1, left1) = client.output(at(0), MAX_MESSAGE_LEN);
    assert_eq!(left1, Left::More);
    assert!(msg1.len() <= MAX_MESSAGE_LEN);
    let f1 = parse_frames(&msg1);
    assert_eq!(f1[0].0, Kind::Open);
    assert_eq!(f1[1].0, Kind::Item);
    assert_eq!(f1.len(), 2); // second 16 KiB item waited for next message
    let (msg2, left2) = client.output(at(0), MAX_MESSAGE_LEN);
    assert_eq!(left2, Left::Nothing);
    let f2 = parse_frames(&msg2);
    assert_eq!(f2.len(), 1);
    assert_eq!(f2[0].0, Kind::ItemLast);
  }
}

#[test]
fn a_call_that_never_left() {
  // 1. `stop` before `OPEN` was written: nothing goes on the wire, number 2 is skipped.
  {
    let mut client = open_client();
    let c2 = client
      .conn
      .open(at(0), &query_head(1, None), bytes(b"q"), true)
      .unwrap();
    assert_eq!(c2.number().get(), 2);
    client.conn.stop(c2, Code::DONE);
    assert_eq!(client.says_until(at(0)), (vec![], Left::Nothing));
    assert_eq!(client.conn.life.table.active_count(), 0);

    let c4 = client
      .conn
      .open(at(0), &query_head(1, None), bytes(b"q2"), true)
      .unwrap();
    assert_eq!(c4.number().get(), 4);
    let frames = parse_frames(&client.says(at(0)));
    assert_eq!(frames[0].0, Kind::Open);
    assert_eq!(frames[0].1, 4);
  }

  // 2. Connection breaks before `OPEN` was written: `Failed(CUT)` with `never_left == true`.
  {
    let mut client = open_client();
    let c2 = client
      .conn
      .open(at(0), &mutation_head(1, None), bytes(b"m"), true)
      .unwrap();
    assert_eq!(client.hears_end(at(0)), Then::Never);
    let Taken::Failed(f) = client.conn.take(c2) else {
      panic!("expected Failed(CUT)");
    };
    assert_eq!(f.code(), Code::CUT);
    assert!(f.never_left());
    assert!(!f.not_begun());
    assert!(f.may_go_again(false));
    assert!(f.may_go_again(true));
  }
}

#[test]
fn the_last_number() {
  let last_even = MAX_NUMBER - 1; // 2^62 - 2
  let before_last = Number::new(last_even - 2).unwrap();

  let mut client = open_client();
  let mut server = open_server();
  client.conn.life.has_opened(before_last);
  server.conn.life.has_opened(before_last);

  let call = client
    .conn
    .open(at(0), &query_head(1, None), bytes(b"last"), true)
    .unwrap();
  assert_eq!(call.number().get(), last_even);

  // Opening one more behind 2^62 - 2 says `NoNumbers`.
  let err = client
    .conn
    .open(at(0), &query_head(1, None), bytes(b"overflow"), true)
    .unwrap_err();
  assert_eq!(err.why, Refused::NoNumbers);

  // Call 2^62 - 2 runs and finishes like any other.
  exchange(&mut client, &mut server, at(0));
  let Event::Opened(scall) = server.events()[0] else {
    panic!("expected Opened");
  };
  assert_eq!(scall.number().get(), last_even);
  assert!(server.conn.begin(scall));
  assert_eq!(server.conn.take(scall), Taken::Item(bytes(b"last")));
  assert_eq!(server.conn.take(scall), Taken::End);
  server.conn.give(scall, bytes(b"done"), true).unwrap();
  server.conn.over(scall);
  exchange(&mut client, &mut server, at(0));
  assert_eq!(client.conn.take(call), Taken::Item(bytes(b"done")));
  assert_eq!(client.conn.take(call), Taken::End);

  // At the server an OPEN behind 2^62 - 2 (either 2^62 - 2 again or 2^62 varint) is PROTOCOL.
  let mut s1 = open_server();
  s1.conn.life.has_opened(Number::new(last_even).unwrap());
  // 2^62 encoded as 9-byte varint overflows 62 bits -> PROTOCOL.
  let over_open = hex("02 80 80 80 80 80 80 80 80 40 02 08 04");
  assert_eq!(s1.offer(at(0), &over_open).then, Then::Never);
  assert_eq!(s1.says(at(0)), hex("11 00 02 00 20"));
  has_ended(&mut s1, at(0), Ending::Linger, Code::PROTOCOL);

  // 2^62 - 2 a second time is not above highest -> PROTOCOL.
  let mut s2 = open_server();
  s2.conn.life.has_opened(Number::new(last_even).unwrap());
  let dup_open = hex("02 fe ff ff ff ff ff ff ff 3f 02 08 04");
  assert_eq!(s2.offer(at(0), &dup_open).then, Then::Never);
  assert_eq!(s2.says(at(0)), hex("11 00 02 00 20"));
  has_ended(&mut s2, at(0), Ending::Linger, Code::PROTOCOL);
}

#[test]
fn every_asking_refused() {
  fn run_three_streams(
    refuse_client: Option<usize>,
    refuse_server: Option<usize>,
    budget: &Budget,
  ) -> (usize, usize) {
    let c_parts = Refusing::new(budget.clone(), refuse_client);
    let s_parts = Refusing::new(budget.clone(), refuse_server);
    let Ok(mut client) =
      Tried::<Client, Refusing>::new(client_options(), PipeKind::Octets, c_parts)
    else {
      return (1, 0);
    };
    let Ok(mut server) =
      Tried::<Server, Refusing>::new(server_options(), PipeKind::Octets, s_parts)
    else {
      drop(client);
      return (0, 1);
    };

    let pump = |client: &mut Tried<Client, Refusing>, server: &mut Tried<Server, Refusing>| {
      for _ in 0..32 {
        let mut moved = false;
        let c = client.says(at(0));
        if !c.is_empty() {
          for chunk in c.chunks(19) {
            let _ = server.offer(at(0), chunk);
          }
          moved = true;
        }
        let s = server.says(at(0));
        if !s.is_empty() {
          for chunk in s.chunks(19) {
            let _ = client.offer(at(0), chunk);
          }
          moved = true;
        }
        if !moved {
          break;
        }
      }
    };

    pump(&mut client, &mut server);
    for event in server.events() {
      if event == Event::Hello {
        server.conn.accept(at(0), None);
      }
    }
    pump(&mut client, &mut server);
    let _ = client.events();

    let mut ccalls = vec![];
    let long_for = vec![b'f'; 40];
    let head = Head {
      for_whom: Some(&long_for),
      ..query_head(1, Some(30_000))
    };
    for i in 0..3u8 {
      let req = bytes(&[i; 40]);
      if let Ok(c) = client.conn.open(at(0), &head, req, false) {
        let _ = client.conn.give(c, bytes(&[i + 10; 45]), false);
        let _ = client.conn.give(c, bytes(&[i + 20; 50]), true);
        ccalls.push(c);
      }
    }
    pump(&mut client, &mut server);

    let mut scalls = vec![];
    for event in server.events() {
      if let Event::Opened(sc) = event {
        scalls.push(sc);
      }
    }
    for &sc in &scalls {
      while !matches!(server.conn.take(sc), Taken::Nothing) {}
      if server.conn.begin(sc) {
        let _ = server.conn.give(sc, bytes(&[0x55; 40]), false);
        let _ = server.conn.give(sc, bytes(&[0x66; 45]), true);
        server.conn.over(sc);
      }
    }
    pump(&mut client, &mut server);

    for &c in &ccalls {
      while !matches!(client.conn.take(c), Taken::Nothing) {}
    }

    let c_asked = client.conn.life.own.parts().asked();
    let s_asked = server.conn.life.own.parts().asked();

    let _ = client.conn.end(at(1), End::Closed);
    let _ = server.conn.end(at(1), End::Closed);
    for &c in &ccalls {
      while !matches!(client.conn.take(c), Taken::Nothing) {}
    }
    let _ = client.events();
    let _ = server.events();
    assert_eq!(client.conn.life.table.active_count(), 0);
    assert_eq!(server.conn.life.table.active_count(), 0);
    drop((client, server));
    (c_asked, s_asked)
  }

  let budget = Budget::new(usize::MAX);
  let (c_asks, s_asks) = run_three_streams(None, None, &budget);
  assert_eq!(budget.taken(), 0);
  assert!(c_asks > 5 && s_asks > 5, "asks=({c_asks}, {s_asks})");

  for k in 1..=c_asks {
    let _ = run_three_streams(Some(k), None, &budget);
    assert_eq!(budget.taken(), 0, "client asking {k} leaked budget");
  }
  for k in 1..=s_asks {
    let _ = run_three_streams(None, Some(k), &budget);
    assert_eq!(budget.taken(), 0, "server asking {k} leaked budget");
  }
}

#[test]
fn calls_from_a_seed() {
  struct SeedGuard(u64);
  impl Drop for SeedGuard {
    fn drop(&mut self) {
      if std::thread::panicking() {
        std::eprintln!("to see it again: GRAPHRPC_SEED={}", self.0);
      }
    }
  }

  let seeds = super::driven::call_seeds();
  let count = seeds.end.saturating_sub(seeds.start);
  let mut taken = vec![0u64; MARKS.len()];
  let mut total_opened_client = 0usize;
  let mut total_completed = 0usize;
  let mut total_checked_not_begun = 0usize;

  for seed in seeds {
    let _guard = SeedGuard(seed);
    let one = super::driven::run_calls_seed(seed, 40, false);
    for (bit, slot) in taken.iter_mut().enumerate() {
      *slot += (one.marks >> bit & 1) as u64;
    }
    total_opened_client += one.opened_client;
    total_completed += one.completed_clean;
    total_checked_not_begun += one.checked_not_begun;

    // Determinism check: identical seed produces bit-identical final digests and counts.
    if seed % 32 == 0 {
      let other = super::driven::run_calls_seed(seed, 40, false);
      assert_eq!(one, other, "non-deterministic run on seed {seed}");
    }
  }

  std::println!(
    "{count} seeds: {total_opened_client} client calls opened, {total_completed} completed cleanly, {total_checked_not_begun} may_go_again(false) verified not begun"
  );
  let not_taken = super::driven::ways_not_taken(&taken);
  if count >= 2_000 {
    assert!(total_opened_client > 10_000);
    assert!(total_completed > 5_000);
    assert!(total_checked_not_begun > 1_000);
    // Memory is refused here and never tight, and nobody says anything that is too long.
    assert_eq!(
      not_taken,
      [
        "an OPEN was refused because memory was tight",
        "an incoming item exceeded the negotiated limit",
        "fail fell back to bare code for size or memory",
        // Little is given here, and all of it is taken: `room.rs` is for these.
        "give said Full",
        "a call ended or was refused, since the connection keeps as much as it may",
        "a call ended because nothing of it could go for too long",
        "open said Full, since too much waits to be sent",
      ]
    );
  }
}

/// More `STOP`s cross the end of their call than one side bears frames without a use, and nobody is
/// cut for it.
#[test]
fn a_long_life_of_short_calls() {
  for seed in 0..3 {
    let one = super::driven::run_calls_seed(seed, 4_000, true);
    std::println!("{} `STOP`s have crossed", one.crossed);
    assert!(
      one.crossed > u64::from(MOST_USELESS),
      "seed {seed}: {one:?}"
    );
  }
}

#[test]
fn small_call_allocations_behind_the_hundredth() {
  let budget = Budget::new(usize::MAX);
  let mut client = Tried::<Client, Refusing>::new(
    client_options(),
    PipeKind::Octets,
    Refusing::new(budget.clone(), None),
  )
  .unwrap();
  let mut server = Tried::<Server, Refusing>::new(
    server_options(),
    PipeKind::Octets,
    Refusing::new(budget.clone(), None),
  )
  .unwrap();

  let hello_c = client.says(at(0));
  server.hears(at(0), &hello_c);
  assert_eq!(server.events(), [Event::Hello]);
  server.conn.accept(at(0), None);
  let hello_s = server.says(at(0));
  client.hears(at(0), &hello_s);
  assert_eq!(client.events(), [Event::Hello]);

  let head = query_head(1, Some(30_000));
  let req = hex("02 08 07 14");
  let ans = hex("0a 07 12 03 41 64 61 20 01");

  let run_one = |client: &mut Tried<Client, Refusing>, server: &mut Tried<Server, Refusing>| {
    let call = client.conn.open(at(0), &head, bytes(&req), true).unwrap();
    let to_s = client.says(at(0));
    server.hears(at(0), &to_s);
    let Event::Opened(scall) = server.events()[0] else {
      panic!("expected Opened");
    };
    assert_eq!(server.conn.take(scall), Taken::Item(bytes(&req)));
    assert_eq!(server.conn.take(scall), Taken::End);
    assert!(server.conn.begin(scall));
    server.conn.give(scall, bytes(&ans), true).unwrap();
    server.conn.over(scall);
    let to_c = server.says(at(0));
    client.hears(at(0), &to_c);
    let _ = client.events();
    assert_eq!(client.conn.take(call), Taken::Item(bytes(&ans)));
    assert_eq!(client.conn.take(call), Taken::End);
  };

  for _ in 0..100 {
    run_one(&mut client, &mut server);
  }

  client.conn.life.own.parts().reset_counts();
  server.conn.life.own.parts().reset_counts();
  run_one(&mut client, &mut server);

  let c_asks = client.conn.life.own.parts().asked();
  let c_octets = client.conn.life.own.parts().octets_asked();
  let s_asks = server.conn.life.own.parts().asked();
  let s_octets = server.conn.life.own.parts().octets_asked();
  std::println!(
    "small call behind 100th: client = {c_asks} asks ({c_octets} octets), server = {s_asks} asks ({s_octets} octets)"
  );
  assert!(c_asks <= 3, "client asked {c_asks} times (> 3)");
  assert!(s_asks <= 3, "server asked {s_asks} times (> 3)");
  drop((client, server));
  assert_eq!(budget.taken(), 0);
}
