//! Room that is used, comes back, or never comes, and the other bounds of what waits: each rule at its
//! edge.

use core::time::Duration;
use std::{vec, vec::Vec};

use crate::{
  Budget, Call, Client, Event, Limits, PipeKind, Plain, Refused, Role, Server, ServerOptions,
  Taken, When,
  frame::{Kind, Room},
  record::{Code, Failure, Head},
};

use super::{
  Refusing, Tried, at,
  calls::{bytes, parse_frames, query_head, sub_head},
  client_options,
  edges::{frame, opened},
  hex,
  life::{open, varint},
  open_server_with, server_options,
};

const ITEM_PIECE: u8 = 3;
const ITEM: u8 = 4;
const ITEM_LAST: u8 = 5;
const END: u8 = 6;
const STOP: u8 = 8;
const ROOM: u8 = 9;
const EVENT_PIECE: u8 = 0x0a;
const EVENT: u8 = 0x0b;

const LEAST: u32 = 65_536;
const FULL: &[u8] = &[7; 16_384];
/// What a frame with the longest body costs.
const COST: u32 = 16_416;

const LEAST_ROOMS: Limits = Limits {
  room: LEAST,
  room_of_all: LEAST,
  ..Limits::SERVER
};

fn with(limits: Limits) -> ServerOptions {
  ServerOptions {
    limits,
    ..server_options()
  }
}

/// A server whose windows are the least.
fn least_server() -> Tried<Server> {
  open_server_with(with(LEAST_ROOMS))
}

/// The `ROOM`s among these octets: for whom, and how much.
fn rooms(said: &[u8]) -> Vec<(u64, u32)> {
  let frames = parse_frames(said).into_iter();
  frames
    .filter(|(kind, ..)| *kind == Kind::Room)
    .map(|(_, number, body)| (number, Room::read(&body).unwrap().octets().get()))
    .collect()
}

fn kinds(said: &[u8]) -> Vec<(Kind, u64)> {
  let frames = parse_frames(said).into_iter();
  frames.map(|(kind, number, _)| (kind, number)).collect()
}

fn room(call: u64, octets: u32) -> Vec<u8> {
  frame(ROOM, call, &varint(u64::from(octets)))
}

/// Sends `frames`, each of them many times over the room of the connection, and reads its `ROOM`s.
/// Gives how much came back in all.
fn goes_on<R: Role>(tried: &mut Tried<R>, frames: &[Vec<u8>]) -> u32 {
  let mut back = 0;
  for frame in frames {
    tried.hears(at(0), frame);
    let given = rooms(&tried.says(at(0))).into_iter();
    back += given
      .filter(|(call, _)| *call == 0)
      .map(|(_, octets)| octets)
      .sum::<u32>();
  }
  back
}

/// Two sides that are open. Nothing makes them speak but what the test does.
fn pair(client: Limits, server: Limits) -> (Tried<Client>, Tried<Server>) {
  let plain = || Plain::new(Budget::new(usize::MAX));
  let mut options = client_options();
  options.limits = client;
  let mut client = Tried::<Client>::new(options, PipeKind::Octets, plain()).unwrap();
  let mut server = Tried::<Server>::new(with(server), PipeKind::Octets, plain()).unwrap();
  server.hears(at(0), &client.says(at(0)));
  server.conn.accept(at(0), None);
  client.hears(at(0), &server.says(at(0)));
  let _ = (client.events(), server.events());
  (client, server)
}

const QUIET: Limits = Limits {
  quiet: Duration::from_secs(1_000_000),
  ..LEAST_ROOMS
};

const QUIET_CLIENT: Limits = Limits {
  quiet: Duration::from_secs(1_000_000),
  room: LEAST,
  room_of_all: LEAST,
  ..Limits::CLIENT
};

/// A server call without time of its own, with a handler.
fn subscribed(client: &mut Tried<Client>, server: &mut Tried<Server>) -> (Call, Call) {
  let of_client = client
    .conn
    .open(at(0), &sub_head(1, None), bytes(b"ask"), true);
  server.hears(at(0), &client.says(at(0)));
  let call = opened(server);
  assert!(server.conn.begin(call));
  let _ = (server.conn.take(call), server.conn.take(call));
  (of_client.unwrap(), call)
}

// ---- what comes back

#[test]
fn the_room_of_the_connection_comes_back_whatever_becomes_of_a_frame() {
  let many = |kind: u8, call: u64| vec![frame(kind, call, FULL); 20];
  let all = 20 * COST;
  let least = all - LEAST / 2;

  // The items of a call that is there are stored.
  let mut server = least_server();
  server.hears(at(0), &open(2));
  let call = opened(&mut server);
  let back = goes_on(&mut server, &many(ITEM_PIECE, 2));
  assert!(back > least, "stored: {back}");

  // Nobody reads them any more: this side has said `STOP`.
  server.conn.stop(call, Code::DONE);
  let back = goes_on(&mut server, &many(ITEM_PIECE, 2));
  assert!(back > least, "told STOP: {back}");

  // The call is over.
  server
    .conn
    .fail(call, &Failure::new(Code::ERROR), When::Now);
  let back = goes_on(&mut server, &many(ITEM, 2));
  assert!(back > least, "over: {back}");

  // `over` has been said, and the end of the answer has not gone.
  let mut server = least_server();
  server.hears(at(0), &open(2));
  let call = opened(&mut server);
  assert!(server.conn.begin(call));
  let large = bytes(&[1; 300_000]);
  server.conn.give(call, large, true).unwrap();
  let _ = server.says(at(0));
  server.conn.over(call);
  assert!(!server.conn.life.table.slot(0).unwrap().state.is_over());
  let back = goes_on(&mut server, &many(ITEM_PIECE, 2));
  assert!(back > least, "behind over: {back}");

  // An item is too long, and its call ends by it, again and again.
  let mut limits = LEAST_ROOMS;
  limits.request = LEAST;
  let mut server = open_server_with(with(limits));
  let mut back = 0;
  for call in 1..=4 {
    server.hears(at(0), &open(2 * call));
    back += goes_on(&mut server, &vec![frame(ITEM_PIECE, 2 * call, FULL); 5]);
    let _ = server.events();
  }
  assert!(back > least, "too long: {back}");

  // Memory is refused, at the head of a frame.
  let budget = Budget::new(usize::MAX);
  let parts = Refusing::new(budget, None);
  let mut server = Tried::<Server, _>::new(with(LEAST_ROOMS), PipeKind::Octets, parts).unwrap();
  server.hears(at(0), &hex(super::CLIENT_FIRST));
  let _ = server.events();
  server.conn.accept(at(0), None);
  let _ = server.says(at(0));
  let mut back = 0;
  for call in 1..=20 {
    server.hears(at(0), &open(2 * call));
    server.conn.life.own.parts().refuse_next();
    server.hears(at(0), &frame(ITEM, 2 * call, FULL));
    let said = server.says(at(0));
    assert!(kinds(&said).contains(&(Kind::Fail, 2 * call)));
    back += rooms(&said).iter().map(|(_, octets)| octets).sum::<u32>();
    let _ = server.events();
  }
  assert!(back > least, "no memory: {back}");
}

#[test]
fn an_event_that_is_passed_over_costs_room_and_gives_it_back() {
  let mut options = client_options();
  options.limits = QUIET_CLIENT;
  let (mut client, _) = pair(options.limits, QUIET);
  let frames: Vec<_> = (0..20)
    .map(|at| frame([EVENT_PIECE, EVENT][at % 2], 7, FULL))
    .collect();
  let back = goes_on(&mut client, &frames);
  assert_eq!(back, 20 * COST);

  // Each costs it at its head, and two are half a window.
  let (mut client, _) = pair(QUIET_CLIENT, QUIET);
  client.hears(at(0), &frames[0][..5]);
  assert_eq!(client.conn.life.window.open(), LEAST - COST);
  client.hears(at(0), &[&frames[0][5..], &frames[1]].concat());
  assert_eq!(client.conn.life.window.open(), LEAST);
}

#[test]
fn room_goes_in_steps_of_half_a_window_and_a_second_grant_joins_the_first() {
  let mut server = least_server();
  server.hears(at(0), &open(2));
  let _ = opened(&mut server);

  server.hears(at(0), &frame(ITEM_PIECE, 2, FULL));
  assert_eq!(rooms(&server.says(at(0))), []);
  server.hears(at(0), &frame(ITEM_PIECE, 2, FULL));
  assert_eq!(rooms(&server.says(at(0))), [(0, 2 * COST), (2, 2 * COST)]);

  // Two steps before an octet goes are one `ROOM` for each. They are all that the peer may send.
  let quarter = &[7; 16_352];
  server.hears(at(0), &open(4));
  for _ in 0..4 {
    server.hears(at(0), &frame(ITEM_PIECE, 2, quarter));
  }
  // Of the first one an octet goes: what is granted behind it is the next one's.
  let (mut said, _) = server.output(at(0), 1);
  for _ in 0..2 {
    server.hears(at(0), &frame(ITEM_PIECE, 4, quarter));
  }
  said.extend(server.says(at(0)));
  assert_eq!(
    rooms(&said),
    [(0, LEAST), (0, LEAST / 2), (2, LEAST), (4, LEAST / 2)]
  );
}

/// The body of the last frame that a window of the least size has room for behind three whole ones.
const LAST_THAT_FITS: usize = (LEAST - 3 * COST - 32) as usize;

/// Frames of this kind use up a window of the least size at a side that `new` has just opened.
fn overdraws<R: Role>(new: impl Fn() -> Tried<R>, kind: u8) {
  let three = frame(kind, 2, FULL).repeat(3);
  let fits = frame(kind, 2, &FULL[..LAST_THAT_FITS]);
  let one_more = frame(kind, 2, &FULL[..LAST_THAT_FITS + 1]);
  let is_cut = |mut tried: Tried<R>, octets: &[u8]| {
    let _ = tried.offer(at(0), octets);
    let _ = tried.says(at(0));
    let events = tried.events();
    assert_eq!(events.last(), Some(&Event::Closed(Code::PROTOCOL)));
  };

  // Before the first octet of the `ROOM` the last octet fits, and one more does not.
  let mut tried = new();
  tried.hears(at(0), &three);
  tried.hears(at(0), &fits);
  is_cut(tried, &frame(kind, 2, b"x"));
  let mut tried = new();
  tried.hears(at(0), &three);
  is_cut(tried, &one_more);

  // Behind it both do.
  let mut tried = new();
  tried.hears(at(0), &three);
  let (said, _) = tried.output(at(0), 1);
  assert_eq!(said, [ROOM]);
  tried.hears(at(0), &one_more);
  tried.hears(at(0), &frame(kind, 2, b"x"));
}

#[test]
fn room_that_has_not_begun_to_go_is_none() {
  // Of the connection: no call has a part in an event.
  overdraws(|| pair(QUIET_CLIENT, QUIET).0, EVENT);

  // Of a call, beside which the connection has more than enough.
  let new = || {
    let mut limits = LEAST_ROOMS;
    limits.room_of_all = 1 << 20;
    let mut server = open_server_with(with(limits));
    server.hears(at(0), &open(2));
    server
  };
  overdraws(new, ITEM_PIECE);
}

#[test]
fn room_has_its_place_in_the_order_of_writing() {
  let mut limits = LEAST_ROOMS;
  limits.calls = 16;
  let mut server = open_server_with(with(limits));
  server.hears(at(0), &[open(2), open(4)].concat());
  let events = server.events();
  let [Event::Opened(two), Event::Opened(four)] = events[..] else {
    panic!("{events:?}");
  };
  assert!(server.conn.begin(two));
  server.conn.give(two, bytes(b"item"), false).unwrap();
  server.hears(at(0), &frame(ITEM_PIECE, 4, FULL));
  server.hears(at(0), &frame(ITEM_PIECE, 4, FULL));
  server
    .conn
    .fail(four, &Failure::new(Code::ERROR), When::Behind);
  server.hears(at(20), &frame(0x0f, 0, &[1; 8]));
  // Its failure ends the answer, and the room of its request goes in front as long as it has use.
  let said = server.says(at(21));
  assert_eq!(
    kinds(&said),
    [
      (Kind::Pong, 0),
      (Kind::Room, 0),
      (Kind::Room, 4),
      (Kind::Fail, 4),
      (Kind::Item, 2),
    ]
  );
}

#[test]
fn no_room_goes_to_a_direction_that_has_ended() {
  let two = [frame(ITEM_PIECE, 2, FULL), frame(ITEM_PIECE, 2, FULL)].concat();
  // By the last item, by `END`, by a `STOP` of either side, and by a failure: none says it any more.
  let ends: [(&str, &[u8]); 2] = [
    ("ITEM_LAST", &frame(ITEM_LAST, 2, b"")),
    ("STOP", &frame(STOP, 2, &[0])),
  ];
  for (what, end) in ends {
    let mut server = least_server();
    server.hears(at(0), &[open(2), two.clone(), end.to_vec()].concat());
    assert_eq!(rooms(&server.says(at(0))), [(0, 2 * COST)], "{what}");
  }

  let mut server = least_server();
  let item = [two.clone(), frame(ITEM, 2, b""), frame(END, 2, b"")].concat();
  server.hears(at(0), &[open(2), item].concat());
  assert_eq!(rooms(&server.says(at(0))), [(0, 2 * COST)], "END");

  for (what, ends) in [
    (
      "stop",
      (|server: &mut Tried<Server>, call| server.conn.stop(call, Code::DONE)) as fn(&mut _, _),
    ),
    ("fail", |server, call| {
      server
        .conn
        .fail(call, &Failure::new(Code::ERROR), When::Now);
    }),
    ("over", |server, call| {
      assert!(server.conn.begin(call));
      server.conn.over(call);
    }),
  ] {
    let mut server = least_server();
    server.hears(at(0), &[open(2), two.clone()].concat());
    let call = opened(&mut server);
    ends(&mut server, call);
    assert_eq!(rooms(&server.says(at(0))), [(0, 2 * COST)], "{what}");
  }

  // The last frame gives nothing back by itself, where its call had gone half the way.
  let mut server = least_server();
  let last = [frame(ITEM_PIECE, 2, FULL), frame(ITEM_LAST, 2, FULL)].concat();
  let octets = [open(2), last].concat();
  let (head, rest) = octets.split_at(octets.len() - 1);
  server.hears(at(0), head);
  assert_eq!(rooms(&server.says(at(0))), [(0, 2 * COST)]);
  server.hears(at(0), rest);
  assert_eq!(rooms(&server.says(at(0))), []);
}

#[test]
fn who_leaves_gives_room_as_long_as_a_call_is_open() {
  let two = [frame(ITEM_PIECE, 2, FULL), frame(ITEM_PIECE, 2, FULL)].concat();
  let words = Default::default();
  let mut server = least_server();
  server.hears(at(0), &open(2));
  server.conn.away(at(0), at(9), Code::DONE, &words);
  server.hears(at(0), &two);
  let said = server.says(at(0));
  assert_eq!(rooms(&said), [(0, 2 * COST), (2, 2 * COST)]);

  // With the last call the use of it ends, and the connection with both.
  server.hears(at(0), &two);
  let end = server.offer(at(0), &frame(STOP, 2, &[0]));
  assert_eq!(end.octets, 4);
  assert_eq!(rooms(&server.says(at(0))), []);
  let events = server.events();
  assert_eq!(
    events.last(),
    Some(&Event::Closed(Code::DONE)),
    "{events:?}"
  );
}

#[test]
fn what_stands_behind_the_first_item_keeps_its_room_until_it_is_the_first() {
  let mut server = least_server();
  server.hears(at(0), &open(2));
  let call = opened(&mut server);
  // The first item is longer than the window, and comes through without a word of the program.
  let mut back = 0;
  for _ in 0..8 {
    server.hears(at(0), &frame(ITEM_PIECE, 2, FULL));
    let said = rooms(&server.says(at(0))).into_iter();
    back += said
      .filter(|(number, _)| *number == 2)
      .map(|(_, octets)| octets)
      .sum::<u32>();
  }
  assert_eq!(back, 8 * COST);
  server.hears(at(0), &frame(ITEM, 2, b""));

  // Behind it stand a whole one and one that grows, and all of both stays.
  server.hears(at(0), &frame(ITEM, 2, FULL));
  server.hears(at(0), &frame(ITEM_PIECE, 2, FULL));
  server.hears(at(0), &frame(ITEM_PIECE, 2, FULL));
  let said = rooms(&server.says(at(0)));
  assert!(said.iter().all(|(number, _)| *number == 0), "{said:?}");

  // With the first, the second gives back its own alone; with the second, the third.
  assert!(matches!(server.conn.take(call), Taken::Item(item) if item.as_ref().len() == 8 * 16_384));
  assert_eq!(rooms(&server.says(at(0))), []);
  assert!(matches!(server.conn.take(call), Taken::Item(_)));
  assert_eq!(rooms(&server.says(at(0))), [(2, 32 + 3 * COST)]);
  // From here on that one is the first, and holds nothing.
  for _ in 0..8 {
    server.hears(at(0), &frame(ITEM_PIECE, 2, FULL));
    let _ = server.says(at(0));
  }
  server.conn.check().unwrap();
}

#[test]
fn a_peer_that_goes_on_without_room_of_its_call_breaks_a_rule() {
  let mut limits = LEAST_ROOMS;
  limits.room_of_all = 1 << 20;
  let mut server = open_server_with(with(limits));
  server.hears(at(0), &[open(2), frame(ITEM, 2, b"")].concat());
  for _ in 0..3 {
    server.hears(at(0), &frame(ITEM, 2, FULL));
  }
  // So much is left of 65,536 behind them, and the empty item has cost 32.
  let left = (LEAST - 32 - 3 * COST - 32) as usize;
  server.hears(at(0), &frame(ITEM, 2, &FULL[..left]));
  let _ = server.offer(at(0), &frame(ITEM, 2, b""));
  let _ = server.says(at(0));
  let events = server.events();
  assert_eq!(events.last(), Some(&Event::Closed(Code::PROTOCOL)));
}

// ---- `Full` and `Again`

/// Limits of what may wait to be sent.
fn giving(given: u32, given_of_all: u32) -> Limits {
  Limits {
    given,
    given_of_all,
    ..QUIET
  }
}

#[test]
fn who_was_told_full_is_told_again_when_less_waits_of_its_call() {
  let (mut client, mut server) = pair(QUIET_CLIENT, giving(1_000, 1 << 20));
  let (_, call) = subscribed(&mut client, &mut server);
  // As long as less than 1,000 waits one goes in, however long it is. Each counts 32 more.
  let give = |server: &mut Tried<Server>, len: usize| {
    let given = server.conn.give(call, bytes(&vec![1; len]), false);
    server.conn.check().unwrap();
    given.map_err(|back| (back.why, back.octets.as_ref().len()))
  };
  assert_eq!(give(&mut server, 967), Ok(()));
  assert_eq!(give(&mut server, 40_000), Ok(()));
  assert_eq!(give(&mut server, 5), Err((Refused::Full, 5)));
  assert_eq!(server.events(), []);

  // The first item goes, and a piece of the second. All of the rest still waits.
  let (said, _) = server.output(at(0), 17_500);
  assert!(said.len() > 17_000);
  assert_eq!(server.events(), []);
  let _ = server.says(at(0));
  assert_eq!(server.events(), [Event::Again(call)]);
  assert_eq!(give(&mut server, 5), Ok(()));
  assert_eq!(server.events(), []);
}

#[test]
fn everybody_who_waits_for_the_sum_is_told_whoever_s_octets_went() {
  let (mut client, mut server) = pair(QUIET_CLIENT, giving(1_000, 2_000));
  let calls: Vec<Call> = (0..4)
    .map(|_| subscribed(&mut client, &mut server).1)
    .collect();
  let _ = (server.says(at(0)), server.events());
  server
    .conn
    .give(calls[0], bytes(&[1; 4_000]), false)
    .unwrap();
  // Each empty call may always give one item; the second item hits the shared sum.
  for &call in &calls[1..] {
    server.conn.give(call, bytes(b"first"), false).unwrap();
  }
  for &call in &calls {
    let back = server.conn.give(call, bytes(b"small"), false).unwrap_err();
    assert_eq!(back.why, Refused::Full);
    server.conn.check().unwrap();
  }
  let _ = server.says(at(0));
  let told: Vec<Event> = server.events();
  assert_eq!(told.len(), 4);
  assert!(calls.iter().all(|&call| told.contains(&Event::Again(call))));

  // So it is when the octets go because their call is given up.
  server
    .conn
    .give(calls[0], bytes(&[1; 4_000]), false)
    .unwrap();
  server.conn.give(calls[1], bytes(b"first"), false).unwrap();
  let _ = server
    .conn
    .give(calls[1], bytes(b"small"), false)
    .unwrap_err();
  let _ = server
    .conn
    .give(calls[0], bytes(b"small"), false)
    .unwrap_err();
  let failure = Failure::new(Code::ERROR);
  server.conn.fail(calls[0], &failure, When::Now);
  server.conn.check().unwrap();
  assert_eq!(server.events(), [Event::Again(calls[1])]);
}

#[test]
fn nobody_is_told_again_who_can_give_nothing_more() {
  let (mut client, mut server) = pair(QUIET_CLIENT, giving(100, 1 << 20));
  for ends in [
    (|server: &mut Tried<Server>, call| server.conn.finish(call)) as fn(&mut _, _),
    |server, call| {
      let failure = Failure::new(Code::ERROR);
      server.conn.fail(call, &failure, When::Behind);
    },
    |server, call| server.conn.over(call),
  ] {
    let (_, call) = subscribed(&mut client, &mut server);
    server.conn.give(call, bytes(&[1; 400]), false).unwrap();
    let back = server.conn.give(call, bytes(b"small"), false).unwrap_err();
    assert_eq!(back.why, Refused::Full);
    ends(&mut server, call);
    server.conn.check().unwrap();
    let _ = server.says(at(0));
    assert_eq!(server.events(), []);
  }
}

#[test]
fn refused_give_keeps_nothing_and_begins_nothing() {
  let mut client_limits = QUIET_CLIENT;
  client_limits.item = LEAST;
  let (mut client, mut server) = pair(client_limits, giving(100, 200));
  let (_, call) = subscribed(&mut client, &mut server);
  server.conn.give(call, bytes(&[1; 400]), false).unwrap();
  let before = server.conn.life.table.waiting();
  let back = server.conn.give(call, bytes(b"small"), false).unwrap_err();
  assert_eq!(
    (back.why, back.octets.as_ref()),
    (Refused::Full, &b"small"[..])
  );
  assert_eq!(server.conn.life.table.waiting(), before);

  client
    .conn
    .open(at(0), &query_head(1, None), bytes(b"ask"), true)
    .unwrap();
  server.hears(at(0), &client.says(at(0)));
  let other = opened(&mut server);
  let too_long = bytes(&vec![2; LEAST as usize + 1]);
  let back = server.conn.give(other, too_long, true).unwrap_err();
  assert_eq!(back.why, Refused::TooLong);
  server
    .conn
    .fail(other, &Failure::new(Code::BUSY), When::Now);
  let said = parse_frames(&server.says(at(0)));
  let fail = said.iter().find(|(kind, ..)| *kind == Kind::Fail).unwrap();
  assert!(Failure::read(&fail.2).unwrap().not_begun);
}

#[test]
fn open_says_full_while_too_much_waits_and_free_when_it_does_not() {
  let limits = Limits {
    given_of_all: 1_000,
    ..QUIET_CLIENT
  };
  let (mut client, _) = pair(limits, QUIET);
  let head = query_head(1, None);
  let ask = |client: &mut Tried<Client>, len: usize| {
    let opened = client
      .conn
      .open(at(0), &head, bytes(&vec![1; len]), true)
      .map(|_| ());
    client.conn.check().unwrap();
    opened.map_err(|back| back.why)
  };
  assert_eq!(ask(&mut client, 40_000), Ok(()));
  assert_eq!(ask(&mut client, 1), Err(Refused::Full));
  // Of 40,000 octets the first 16,384 go, and too much still waits.
  let (said, _) = client.output(at(0), 17_500);
  assert!(said.len() > 16_384);
  assert_eq!(client.events(), []);
  let _ = client.says(at(0));
  assert_eq!(client.events(), [Event::Free]);
  assert_eq!(ask(&mut client, 1), Ok(()));
}

// ---- nobody waits for ever

/// A client call whose request is larger than all rooms of a peer that gives none back.
fn starving(client: &mut Tried<Client>, now: Duration, head: &Head<'_>) -> Call {
  let call = client.conn.open(now, head, bytes(&[1; 300_000]), false);
  let said = client.says(now);
  assert!(said.len() > 65_000);
  call.unwrap()
}

fn ends_at(client: &mut Tried<Client>, call: Call, moment: Duration, code: Code) {
  let before = moment - super::NANO;
  client.run(before);
  assert_eq!(client.conn.take(call), Taken::Nothing);
  client.run(moment);
  assert!(client.conn.due().is_none_or(|due| due > moment));
  match client.conn.take(call) {
    Taken::Failed(failed) => assert_eq!(failed.code(), code),
    other => panic!("{other:?}"),
  }
  let stop = parse_frames(&client.says(moment));
  let code = code.raw() as u8;
  assert!(
    stop.contains(&(Kind::Stop, call.number().get(), vec![code])),
    "{stop:?}"
  );
}

#[test]
fn a_call_without_time_waits_30_s_for_room_and_one_with_time_as_long_as_it_has() {
  let (mut client, _) = pair(QUIET_CLIENT, QUIET);
  let call = starving(&mut client, at(5), &query_head(1, None));
  assert_eq!(client.conn.due(), Some(at(35)));
  ends_at(&mut client, call, at(35), Code::SLOW);

  let (mut client, _) = pair(QUIET_CLIENT, QUIET);
  let call = starving(&mut client, at(5), &query_head(1, Some(100_000)));
  ends_at(&mut client, call, at(105), Code::TIME);

  // At a server the caller is told, and the handler.
  let (mut client, mut server) = pair(QUIET_CLIENT, QUIET);
  let (_, call) = subscribed(&mut client, &mut server);
  server.conn.give(call, bytes(&[1; 300_000]), true).unwrap();
  let _ = server.says(at(3));
  server.run(at(33) - super::NANO);
  assert_eq!(server.events(), []);
  server.run(at(33));
  assert_eq!(server.events(), [Event::Stopped(call, Code::SLOW)]);
  assert_eq!(kinds(&server.says(at(33))), [(Kind::Fail, 2)]);
}

#[test]
fn each_octet_that_goes_begins_the_30_s_anew() {
  let (mut client, _) = pair(QUIET_CLIENT, QUIET);
  let call = starving(&mut client, at(0), &query_head(1, None));
  // Room for the connection alone changes nothing for a call that has none of its own. Then a frame
  // goes at 20 s.
  client.hears(at(10), &room(0, 200_000));
  assert!(client.says(at(10)).is_empty());
  client.hears(at(20), &room(2, 20_000));
  assert!(!client.says(at(20)).is_empty());
  ends_at(&mut client, call, at(50), Code::SLOW);

  // Less than a frame needs is no room.
  let (mut client, _) = pair(QUIET_CLIENT, QUIET);
  let call = starving(&mut client, at(0), &query_head(1, None));
  let left = client.conn.life.send_conn_room;
  client.hears(
    at(20),
    &[room(0, 1_055 - left), room(2, 1_055 - left)].concat(),
  );
  assert!(client.says(at(20)).is_empty());
  ends_at(&mut client, call, at(30), Code::SLOW);
}

#[test]
fn who_has_room_of_its_own_waits_for_that_of_the_connection_from_when_it_began_to() {
  let (mut client, _) = pair(QUIET_CLIENT, QUIET);
  let first = starving(&mut client, at(0), &query_head(1, None));
  // Its own room is whole, and that of the connection has been out for 20 s.
  let second = client
    .conn
    .open(at(20), &query_head(1, None), bytes(&[1; 40]), true);
  let second = second.unwrap();
  assert_eq!(kinds(&client.says(at(20))), [(Kind::Open, 4)]);
  ends_at(&mut client, first, at(30), Code::SLOW);
  ends_at(&mut client, second, at(50), Code::SLOW);
}

#[test]
fn a_wait_for_the_carrier_is_none_for_room() {
  let (mut client, mut server) = pair(QUIET_CLIENT, QUIET);
  let calls: Vec<Call> = (0..4)
    .map(|_| subscribed(&mut client, &mut server).1)
    .collect();
  for &call in &calls {
    server.conn.give(call, bytes(&[1; 300_000]), false).unwrap();
  }
  // A frame of the first goes. Then the carrier takes nothing for 20 s, and the others have the rest
  // of the room.
  let (said, _) = server.output(at(0), 16_384 + 5);
  assert_eq!(kinds(&said), [(Kind::ItemPiece, 2)]);
  let said = server.says(at(20));
  let turns = [4, 6, 8].map(|number| (Kind::ItemPiece, number));
  assert_eq!(kinds(&said), turns);
  server.run(at(50) - super::NANO);
  assert_eq!(server.events(), []);
  server.run(at(50));
  assert_eq!(
    server.events(),
    [0, 1, 2, 3].map(|at| Event::Stopped(calls[at], Code::SLOW))
  );
}

#[test]
fn an_item_that_was_given_without_a_word_of_the_time_waits_from_the_next_one() {
  let (mut client, mut server) = pair(QUIET_CLIENT, QUIET);
  let (_, first) = subscribed(&mut client, &mut server);
  let (_, second) = subscribed(&mut client, &mut server);
  server
    .conn
    .give(first, bytes(&[1; 300_000]), false)
    .unwrap();
  let _ = server.says(at(0));
  // The last time that was said lies 25 s back.
  server.conn.give(second, bytes(b"item"), false).unwrap();
  server.conn.check().unwrap();
  let _ = server.says(at(25));
  server.run(at(30));
  assert_eq!(server.events(), [Event::Stopped(first, Code::SLOW)]);
  server.run(at(55) - super::NANO);
  assert_eq!(server.events(), []);
  server.run(at(55));
  assert_eq!(server.events(), [Event::Stopped(second, Code::SLOW)]);
}

#[test]
fn who_has_nothing_to_send_is_never_slow() {
  let (mut client, mut server) = pair(QUIET_CLIENT, QUIET);
  let (_, first) = subscribed(&mut client, &mut server);
  let (_, quiet) = subscribed(&mut client, &mut server);
  server
    .conn
    .give(first, bytes(&[1; 300_000]), false)
    .unwrap();
  let _ = server.says(at(0));
  server.run(at(500));
  assert_eq!(server.events(), [Event::Stopped(first, Code::SLOW)]);
  assert!(server.conn.give(quiet, bytes(b"item"), false).is_ok());
}

// ---- what is kept has a bound

#[test]
fn an_item_beyond_the_memory_of_the_connection_ends_its_call_alone() {
  let limits = Limits {
    memory: 40_000,
    ..Limits::SERVER
  };
  let mut server = open_server_with(with(limits));
  server.hears(at(0), &[open(2), open(4), open(6)].concat());
  let events = server.events();
  let [Event::Opened(two), Event::Opened(four), Event::Opened(six)] = events[..] else {
    panic!("{events:?}");
  };
  // The heads count until the call begins, 6 octets each.
  assert_eq!(server.conn.life.table.octets(), 18);
  assert!(server.conn.begin(four));
  assert!(server.conn.begin(six));
  server.hears(at(0), &frame(ITEM, 4, FULL));
  server.hears(at(0), &frame(ITEM_PIECE, 6, FULL));
  let left = 40_000 - 6 - 2 * 16_384;
  server.hears(at(0), &frame(ITEM_PIECE, 2, &FULL[..left]));
  assert_eq!(server.conn.life.table.octets(), 40_000);

  // One octet more: who has not begun may be called again, and who has may not.
  let _ = server.says(at(0));
  server.hears(at(0), &frame(ITEM, 2, b"x"));
  let said = parse_frames(&server.says(at(0)));
  let failed = Failure::read(&said[0].2).unwrap();
  assert_eq!(
    (said.len(), failed.code, failed.not_begun),
    (1, Code::BUSY, true)
  );
  assert_eq!(
    server.events().last(),
    Some(&Event::Stopped(two, Code::BUSY))
  );
  server.hears(at(0), &frame(ITEM_PIECE, 6, FULL));
  let said = parse_frames(&server.says(at(0)));
  let failed = Failure::read(&said[0].2).unwrap();
  assert_eq!(
    (said.len(), failed.code, failed.not_begun),
    (1, Code::EXHAUSTED, false)
  );

  // The third goes on, and what was dropped is free for others.
  assert_eq!(server.conn.life.table.octets(), 16_384);
  server.hears(at(0), &frame(ITEM_LAST, 4, FULL));
  assert!(matches!(server.conn.take(four), Taken::Item(_)));
  assert!(matches!(server.conn.take(four), Taken::Item(_)));
  assert_eq!(server.conn.take(four), Taken::End);
  assert_eq!(server.conn.life.table.octets(), 0);
}

#[test]
fn a_call_whose_head_passes_the_memory_is_refused() {
  let limits = Limits {
    memory: 10,
    ..Limits::SERVER
  };
  let mut server = open_server_with(with(limits));
  server.hears(at(0), &[open(2), open(4)].concat());
  let said = parse_frames(&server.says(at(0)));
  let failed = Failure::read(&said[0].2).unwrap();
  assert_eq!((said[0].0, said[0].1, said.len()), (Kind::Fail, 4, 1));
  assert_eq!((failed.code, failed.not_begun), (Code::BUSY, true));
}

#[test]
fn an_answer_beyond_the_memory_ends_its_call_at_the_client() {
  let limits = Limits {
    memory: 20_000,
    ..QUIET_CLIENT
  };
  let (mut client, _) = pair(limits, QUIET);
  let head = query_head(1, None);
  let call = client.conn.open(at(0), &head, bytes(b"ask"), true).unwrap();
  let other = client.conn.open(at(0), &head, bytes(b"ask"), true).unwrap();
  let _ = client.says(at(0));
  client.hears(at(0), &frame(ITEM_PIECE, 2, FULL));
  client.hears(at(0), &frame(ITEM, 2, FULL));
  assert_eq!(
    kinds(&client.says(at(0))),
    [(Kind::Room, 0), (Kind::Stop, 2)]
  );
  let Taken::Failed(failed) = client.conn.take(call) else {
    panic!()
  };
  assert_eq!(failed.code(), Code::EXHAUSTED);
  client.hears(at(0), &frame(ITEM_LAST, 4, FULL));
  assert!(matches!(client.conn.take(other), Taken::Item(_)));
}

#[test]
fn the_limits_that_cannot_be_nothing_are_raised() {
  let limits = Limits {
    given: 0,
    given_of_all: 0,
    ..QUIET
  };
  let (mut client, mut server) = pair(QUIET_CLIENT, limits);
  let (_, call) = subscribed(&mut client, &mut server);
  assert!(server.conn.give(call, bytes(b"item"), false).is_ok());

  // Nor is an item free that has no octets.
  let (mut client, mut server) = pair(QUIET_CLIENT, giving(100, 1 << 20));
  let (_, call) = subscribed(&mut client, &mut server);
  for _ in 0..4 {
    server.conn.give(call, bytes(b""), false).unwrap();
  }
  let back = server.conn.give(call, bytes(b""), false).unwrap_err();
  assert_eq!(back.why, Refused::Full);
}

#[test]
fn a_slow_reader_who_takes_all_the_time_is_not_ended() {
  for (count, len, every) in [
    (1_000usize, 1_000usize, Duration::from_millis(300)),
    (1_000, 1_000, Duration::from_millis(230)),
    (3_000, 200, Duration::from_millis(60)),
    (40, 30_000, Duration::from_secs(10)),
  ] {
    let (mut client, mut server) = pair(Limits::CLIENT, Limits::SERVER);
    let (c_call, s_call) = subscribed(&mut client, &mut server);
    let payload = bytes(&vec![7; len]);
    let mut sent = 0usize;
    let give_more = |server: &mut Tried<Server>, sent: &mut usize| {
      while *sent < count {
        let last = *sent + 1 == count;
        match server.conn.give(s_call, payload.clone(), last) {
          Ok(()) => *sent += 1,
          Err(back) => {
            assert_eq!(back.why, Refused::Full);
            break;
          }
        }
      }
    };
    let exchange = |client: &mut Tried<Client>, server: &mut Tried<Server>, now: Duration| loop {
      let c_out = client.says(now);
      let s_out = server.says(now);
      if c_out.is_empty() && s_out.is_empty() {
        break;
      }
      if !c_out.is_empty() {
        server.hears(now, &c_out);
      }
      if !s_out.is_empty() {
        client.hears(now, &s_out);
      }
    };

    let mut now = Duration::ZERO;
    let mut next_take = every;
    let mut taken = 0usize;
    let mut ended = false;
    give_more(&mut server, &mut sent);
    exchange(&mut client, &mut server, now);
    while !ended {
      for event in server.events() {
        match event {
          Event::Again(call) if call == s_call => give_more(&mut server, &mut sent),
          Event::Stopped(call, code) if call == s_call => {
            panic!(
              "row ({count}, {len}, {every:?}): server stopped at {now:?} with {code:?} behind {taken}/{count}"
            );
          }
          _ => {}
        }
      }
      let _ = client.events();
      exchange(&mut client, &mut server, now);
      let due = [client.conn.due(), server.conn.due()]
        .into_iter()
        .flatten()
        .min();
      let target = due.map_or(next_take, |d| d.min(next_take));
      now = target.max(now);
      client.run(now);
      server.run(now);
      exchange(&mut client, &mut server, now);
      if now >= next_take {
        match client.conn.take(c_call) {
          Taken::Item(item) => {
            assert_eq!(item.as_ref().len(), len);
            taken += 1;
            next_take = now + every;
          }
          Taken::End => ended = true,
          Taken::Failed(failed) => {
            panic!(
              "row ({count}, {len}, {every:?}): client failed at {now:?} with {:?} behind {taken}/{count}",
              failed.code()
            );
          }
          Taken::Nothing => next_take = now + every,
          other => panic!("unexpected {other:?}"),
        }
        exchange(&mut client, &mut server, now);
      }
    }
    assert_eq!(taken, count, "row ({count}, {len}, {every:?})");
    assert_eq!(sent, count, "row ({count}, {len}, {every:?})");
    server.conn.over(s_call);
    client.conn.check().unwrap();
    server.conn.check().unwrap();
  }
}

#[test]
fn over_before_request_end_sends_stop_done_so_caller_reads_whole_answer() {
  let (mut client, mut server) = pair(Limits::CLIENT, Limits::SERVER);
  let exchange = |client: &mut Tried<Client>, server: &mut Tried<Server>, now: Duration| loop {
    let c_out = client.says(now);
    let s_out = server.says(now);
    if c_out.is_empty() && s_out.is_empty() {
      break;
    }
    if !c_out.is_empty() {
      server.hears(now, &c_out);
    }
    if !s_out.is_empty() {
      client.hears(now, &s_out);
    }
  };

  let c_call = client
    .conn
    .open(at(0), &sub_head(1, None), bytes(b"ask"), false)
    .unwrap();
  client
    .conn
    .give(c_call, bytes(&vec![1; 1_024 * 1_024]), false)
    .unwrap();
  exchange(&mut client, &mut server, Duration::ZERO);
  let s_call = opened(&mut server);
  assert!(server.conn.begin(s_call));

  let answer_item = bytes(&vec![9; 65_536]);
  let mut given = 0usize;
  let mut over_said = false;
  let give_more = |server: &mut Tried<Server>, given: &mut usize, over_said: &mut bool| {
    while *given < 10 {
      let last = *given + 1 == 10;
      match server.conn.give(s_call, answer_item.clone(), last) {
        Ok(()) => *given += 1,
        Err(back) => {
          assert_eq!(back.why, Refused::Full);
          break;
        }
      }
    }
    if *given == 10 && !*over_said {
      server.conn.over(s_call);
      *over_said = true;
    }
  };

  let every = Duration::from_secs(6);
  let mut now = Duration::ZERO;
  let mut next_take = every;
  let mut taken = 0usize;
  let mut ended = false;
  give_more(&mut server, &mut given, &mut over_said);
  exchange(&mut client, &mut server, now);
  while !ended {
    for event in server.events() {
      if event == Event::Again(s_call) {
        give_more(&mut server, &mut given, &mut over_said);
      }
    }
    let _ = client.events();
    exchange(&mut client, &mut server, now);
    let due = [client.conn.due(), server.conn.due()]
      .into_iter()
      .flatten()
      .min();
    let target = due.map_or(next_take, |d| d.min(next_take));
    now = target.max(now);
    client.run(now);
    server.run(now);
    exchange(&mut client, &mut server, now);
    if now >= next_take {
      match client.conn.take(c_call) {
        Taken::Item(item) => {
          assert_eq!(item.as_ref().len(), 65_536);
          taken += 1;
          next_take = now + every;
        }
        Taken::End => ended = true,
        Taken::Failed(failed) => {
          panic!(
            "client failed at {now:?} with {:?} behind {taken}/10 (over_said={over_said})",
            failed.code()
          );
        }
        Taken::Nothing => next_take = now + every,
        other => panic!("unexpected {other:?}"),
      }
      exchange(&mut client, &mut server, now);
    }
  }
  assert!(over_said);
  assert_eq!(given, 10);
  assert_eq!(taken, 10);
  client.conn.check().unwrap();
  server.conn.check().unwrap();
}

#[test]
fn sixty_four_unread_subscriptions_do_not_block_a_query_answer() {
  let (mut client, mut server) = pair(Limits::CLIENT, Limits::SERVER);
  let exchange = |client: &mut Tried<Client>, server: &mut Tried<Server>, now: Duration| loop {
    let c_out = client.says(now);
    let s_out = server.says(now);
    if c_out.is_empty() && s_out.is_empty() {
      break;
    }
    if !c_out.is_empty() {
      server.hears(now, &c_out);
    }
    if !s_out.is_empty() {
      client.hears(now, &s_out);
    }
  };

  let mut subs = Vec::with_capacity(64);
  for _ in 0..64 {
    let (_, s_call) = subscribed(&mut client, &mut server);
    subs.push(s_call);
  }
  let chunk = bytes(&vec![3; 16_384]);
  for &sub in &subs {
    loop {
      match server.conn.give(sub, chunk.clone(), false) {
        Ok(()) => exchange(&mut client, &mut server, Duration::ZERO),
        Err(back) => {
          assert_eq!(back.why, Refused::Full);
          break;
        }
      }
    }
  }
  assert!(
    server.conn.life.table.waiting() >= u64::from(Limits::SERVER.given_of_all),
    "sum should be at or above given_of_all: {}",
    server.conn.life.table.waiting()
  );
  let _ = (client.events(), server.events());

  // At 1 s a query arrives beside the 64 unread subscriptions and must be answered at once.
  let c_query = client
    .conn
    .open(at(1), &query_head(1, Some(20_000)), bytes(b"ask"), true)
    .unwrap();
  exchange(&mut client, &mut server, at(1));
  let s_query = opened(&mut server);
  server
    .conn
    .give(s_query, bytes(&[5; 100]), true)
    .expect("empty call must accept one item even while given_of_all is full");
  exchange(&mut client, &mut server, at(1));
  match client.conn.take(c_query) {
    Taken::Item(item) => assert_eq!(item.as_ref(), &[5; 100]),
    other => panic!("expected query answer item, got {other:?}"),
  }
  assert_eq!(client.conn.take(c_query), Taken::End);

  // A call told `Full` on its second item is told `Again` when its own queue empties, even while
  // the sum across all calls is still full.
  let (c_stream, s_stream) = subscribed(&mut client, &mut server);
  let _ = (client.events(), server.events());
  server
    .conn
    .give(s_stream, bytes(&[6; 100]), false)
    .expect("first item on empty queue succeeds");
  let back = server
    .conn
    .give(s_stream, bytes(&[6; 100]), false)
    .unwrap_err();
  assert_eq!(back.why, Refused::Full);
  exchange(&mut client, &mut server, at(1));
  assert!(server.conn.life.table.waiting() >= u64::from(Limits::SERVER.given_of_all));
  assert_eq!(server.events(), [Event::Again(s_stream)]);
  assert!(matches!(client.conn.take(c_stream), Taken::Item(_)));
  server.conn.give(s_stream, bytes(&[6; 100]), true).unwrap();
  exchange(&mut client, &mut server, at(1));
  assert!(matches!(client.conn.take(c_stream), Taken::Item(_)));
  assert_eq!(client.conn.take(c_stream), Taken::End);

  server.conn.over(s_stream);
  client.conn.check().unwrap();
  server.conn.check().unwrap();
}

#[test]
fn given_of_all_zero_and_one_never_forget_a_waiting_call() {
  for given_of_all in [0u32, 1u32] {
    let limits = Limits {
      given: 10_000,
      given_of_all,
      ..QUIET
    };
    let (mut client, mut server) = pair(QUIET_CLIENT, limits);
    let mut pairs = Vec::new();
    for _ in 0..4 {
      pairs.push(subscribed(&mut client, &mut server));
    }
    let _ = (client.events(), server.events());

    // Each call gives one item (allowed on empty queue) and hits `Full` on the second by the sum.
    for &(_, s_call) in &pairs {
      server.conn.give(s_call, bytes(&[1; 100]), false).unwrap();
      let back = server
        .conn
        .give(s_call, bytes(&[2; 100]), false)
        .unwrap_err();
      assert_eq!(back.why, Refused::Full, "given_of_all={given_of_all}");
      server.conn.check().unwrap();
    }

    // Drain in small pieces; every waiting call must hear `Again` and finish.
    let mut woken = vec![false; pairs.len()];
    loop {
      let (out, _) = server.output(at(0), 200);
      server.conn.check().unwrap();
      if !out.is_empty() {
        client.hears(at(0), &out);
      }
      for event in server.events() {
        if let Event::Again(call) = event
          && let Some(pos) = pairs.iter().position(|&(_, s)| s == call)
        {
          woken[pos] = true;
          server.conn.give(call, bytes(&[2; 100]), true).unwrap();
        }
      }
      let back = client.says(at(0));
      if !back.is_empty() {
        server.hears(at(0), &back);
      }
      if out.is_empty() && back.is_empty() {
        break;
      }
    }
    assert!(
      woken.iter().all(|&w| w),
      "given_of_all={given_of_all}: woken={woken:?}"
    );
    for &(c_call, s_call) in &pairs {
      assert!(matches!(client.conn.take(c_call), Taken::Item(_)));
      assert!(matches!(client.conn.take(c_call), Taken::Item(_)));
      assert_eq!(client.conn.take(c_call), Taken::End);
      server.conn.over(s_call);
    }
    client.conn.check().unwrap();
    server.conn.check().unwrap();
  }
}

#[test]
fn sum_wakes_all_only_at_three_quarters() {
  // `given_of_all = 40_000`, so the sum wakes waiting calls only below `30_000`.
  let (mut client, mut server) = pair(QUIET_CLIENT, giving(100_000, 40_000));
  let (_, a) = subscribed(&mut client, &mut server);
  let (_, b) = subscribed(&mut client, &mut server);
  let _ = (client.events(), server.events());
  server.conn.give(a, bytes(&[1; 25_000]), false).unwrap();
  server.conn.give(b, bytes(&[2; 25_000]), false).unwrap();
  let back = server.conn.give(b, bytes(&[3; 100]), false).unwrap_err();
  assert_eq!(back.why, Refused::Full);
  server.conn.check().unwrap();

  // One 16 KiB piece of `a` brings `waiting` to 33,680: below 40,000, still above 30,000.
  let (said, _) = server.output(at(0), 16_384);
  assert_eq!(said.len(), 16_384);
  assert!(server.conn.life.table.waiting() < 40_000);
  assert!(server.conn.life.table.waiting() >= 30_000);
  server.conn.check().unwrap();
  assert_eq!(
    server.events(),
    [],
    "must not wake before waiting drops below three quarters of given_of_all"
  );

  // One more piece drops `waiting` below 30,000 and wakes `b`.
  let (said, _) = server.output(at(0), 16_384);
  assert!(!said.is_empty());
  assert!(server.conn.life.table.waiting() < 30_000);
  server.conn.check().unwrap();
  assert_eq!(server.events(), [Event::Again(b)]);
}

#[test]
fn one_thousand_twenty_four_streams_do_not_wake_all_on_every_16k_output() {
  let server_limits = Limits {
    calls: 1_024,
    quiet: Duration::from_secs(1_000_000),
    ..Limits::SERVER
  };
  let client_limits = Limits {
    quiet: Duration::from_secs(1_000_000),
    ..Limits::CLIENT
  };
  let (mut client, mut server) = pair(client_limits, server_limits);
  let mut calls = Vec::with_capacity(1_024);
  for _ in 0..1_024 {
    let c_call = client
      .conn
      .open(at(0), &sub_head(1, None), bytes(b"ask"), true)
      .unwrap();
    let out = client.says(at(0));
    server.hears(at(0), &out);
    let s_call = opened(&mut server);
    assert!(server.conn.begin(s_call));
    let _ = (server.conn.take(s_call), server.conn.take(s_call));
    calls.push((c_call, s_call));
  }
  let _ = (client.events(), server.events());

  let item = bytes(&[7; 1_000]);
  // Fill round-robin so every call queues ~16 items right up to `given_of_all` (16 MiB) and all
  // 1,024 stand waiting for `Again`.
  loop {
    let mut any = false;
    for &(_, s_call) in &calls {
      match server.conn.give(s_call, item.clone(), false) {
        Ok(()) => any = true,
        Err(back) => assert_eq!(back.why, Refused::Full),
      }
    }
    if !any {
      break;
    }
  }
  assert!(server.conn.life.table.waiting() >= u64::from(Limits::SERVER.given_of_all));

  const OUTPUTS: usize = 300;
  let mut agains = 0usize;
  for _ in 0..OUTPUTS {
    let (out, _) = server.output(at(0), 16_384);
    assert!(!out.is_empty());
    client.hears(at(0), &out);
    for event in client.events() {
      if let Event::Something(c_call) = event {
        while matches!(client.conn.take(c_call), Taken::Item(_)) {}
      }
    }
    let back = client.says(at(0));
    if !back.is_empty() {
      server.hears(at(0), &back);
    }
    for event in server.events() {
      if let Event::Again(s_call) = event {
        agains += 1;
        loop {
          match server.conn.give(s_call, item.clone(), false) {
            Ok(()) => {}
            Err(back) => {
              assert_eq!(back.why, Refused::Full);
              break;
            }
          }
        }
      }
    }
  }
  assert!(agains > 0, "streaming calls must keep refilling");
  assert!(
    agains < OUTPUTS * 64,
    "expected << 1,024 Agains per 16 KiB output, got {agains} across {OUTPUTS} outputs ({:.1}/output)",
    agains as f64 / OUTPUTS as f64
  );
  client.conn.check().unwrap();
  server.conn.check().unwrap();
}
