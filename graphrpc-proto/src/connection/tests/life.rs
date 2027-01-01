//! One machine against octets that stand here as they stand on the wire.

use core::time::Duration;
use std::{vec, vec::Vec};

use crate::{
  Budget, Client, ClientOptions, Connection, End, Ended, Ending, Event, Left, Limits, PipeKind,
  Plain, Role, Server, ServerOptions, Then, Took,
  connection::owed::{MOST_PONGS, MOST_REFUSALS, MOST_USELESS},
  frame::{Kind, MAX_BODY, MAX_MESSAGE_LEN, Messages, Number, Side},
  record::{AwayWords, Code, List},
};

use super::{
  BUSY_2, CLIENT_FIRST, FLAVORS, NANO, OPEN_2, Refusing, SCHEMA, SERVER_FIRST,
  SERVER_FIRST_FOR_AN_HOUR, Tried, all, at, client_options, has_ended, hex, new_client, new_server,
  open_client, open_server, open_server_with, plain, server_options, tight_plain, tight_server,
  tight_server_with,
};

const PING: &str = "0f0008 0100000000000000";
const PONG: &str = "100008 0100000000000000";

/// An `AWAY` with nothing but its two numbers.
pub(super) fn away(code: Code) -> Vec<u8> {
  vec![0x11, 0, 2, 0, code.raw() as u8]
}

fn words() -> AwayWords<'static> {
  AwayWords::default()
}

pub(super) fn open(call: u64) -> Vec<u8> {
  let mut octets = vec![2];
  octets.extend(varint(call));
  octets.extend(hex("06 080410b0ea01"));
  octets
}

pub(super) fn busy(call: u64) -> Vec<u8> {
  let mut octets = vec![7];
  octets.extend(varint(call));
  octets.extend(hex("04 080b1001"));
  octets
}

pub(super) fn varint(mut number: u64) -> Vec<u8> {
  let mut octets = vec![];
  while number > 0x7f {
    octets.push(number as u8 | 0x80);
    number >>= 7;
  }
  octets.push(number as u8);
  octets
}

#[test]
fn the_first_octets() {
  let mut client = new_client();
  let mut server = new_server();
  assert_eq!(client.says_until(at(0)), (hex(CLIENT_FIRST), Left::Nothing));
  assert_eq!(client.events(), []);

  server.hears(at(0), &hex(CLIENT_FIRST));
  assert_eq!(server.events(), [Event::Hello]);
  let hello = server.conn.hello().unwrap();
  assert_eq!(hello.flavors, List::of(&[b"groto/1"]));
  assert_eq!(hello.who, Some(&b"t0k3n"[..]));
  assert_eq!(hello.room, Some(262_144));

  // Not an octet before the program has said yes.
  assert_eq!(server.says_until(at(0)), (vec![], Left::Nothing));
  server.conn.accept(at(0), None);
  assert_eq!(server.conn.hello(), None);
  assert_eq!(server.says_until(at(0)), (hex(SERVER_FIRST), Left::Nothing));

  client.hears(at(0), &hex(SERVER_FIRST));
  assert_eq!(client.events(), [Event::Hello]);
  let hello = client.conn.hello().unwrap();
  assert_eq!(hello.flavors, List::of(FLAVORS));
  assert_eq!(hello.calls, Some(256));
  assert_eq!(hello.request, Some(1_048_576));
  assert_eq!(hello.fingerprint(), Some(SCHEMA));
  assert_eq!(hello.until, None);

  // Whole seconds, rounded down.
  for until in [at(3_600), at(3_600) + Duration::from_millis(999)] {
    let mut server = new_server();
    server.hears(at(0), &hex(CLIENT_FIRST));
    server.conn.accept(at(0), Some(until));
    assert_eq!(server.says(at(0)), hex(SERVER_FIRST_FOR_AN_HOUR));
  }
}

#[test]
fn limits_are_raised_to_the_least() {
  let limits = Limits {
    calls: 1,
    room: 0,
    room_of_all: 65_535,
    item: 7,
    request: 0,
    quiet: Duration::ZERO,
    ..Limits::SERVER
  };
  let mut server = Tried::<Server>::new(
    ServerOptions {
      limits,
      ..server_options()
    },
    PipeKind::Octets,
    plain(),
  )
  .unwrap();
  server.hears(at(0), &hex(CLIENT_FIRST));
  server.conn.accept(at(0), None);
  let least = "00677270 01002f 01 0a0767726f746f2f31 0a066a736f6e2f31 1010 18808004 20808004
               30808004 38808004 8204085d3a91c07be2f416";
  assert_eq!(server.says(at(0)), hex(least));
  // Nobody asks more often than once a second.
  assert_eq!(server.conn.due(), Some(at(1)));
}

/// What the program of a server hears and says, whatever the cuts: `octets` come in these pieces.
fn told_to_a_server(pieces: &[&[u8]]) -> (Vec<Event>, Vec<u8>, Left) {
  let mut server = Tried::new(server_options(), PipeKind::Octets, tight_plain()).unwrap();
  let mut events = vec![];
  for piece in pieces {
    let took = server.offer(at(0), piece);
    if took.then != Then::Never {
      assert_eq!(took.octets, piece.len());
    }
    for event in server.events() {
      if event == Event::Hello {
        server.conn.accept(at(0), None);
      }
      events.push(event);
    }
  }
  let (said, left) = server.says_until(at(0));
  events.extend(server.events());
  (events, said, left)
}

fn told_to_a_client(pieces: &[&[u8]]) -> (Vec<Event>, Vec<u8>, Left) {
  let mut client = new_client();
  let mut said = client.says(at(0));
  for piece in pieces {
    let _ = client.offer(at(0), piece);
  }
  let (more, left) = client.says_until(at(0));
  said.extend(more);
  (client.events(), said, left)
}

#[test]
fn every_cut_of_the_handshake() {
  // Behind its `HELLO`: a `PING`; a call with an item; a kind that is passed over; and one that is
  // not.
  let to_server = all(&[
    CLIENT_FIRST,
    PING,
    OPEN_2,
    "050204 02080714",
    "920703 010203",
    "12",
  ]);
  let whole = told_to_a_server(&[&to_server]);
  assert_eq!(
    whole,
    (
      vec![Event::Hello, Event::Closed(Code::PROTOCOL)],
      all(&["00677270 1100020020"]),
      Left::End(Ending::Linger)
    )
  );
  // Without the last octet nothing is broken.
  let to_server = &to_server[..to_server.len() - 1];
  let whole = told_to_a_server(&[to_server]);
  assert_eq!(
    whole,
    (
      vec![Event::Hello],
      all(&[SERVER_FIRST, PONG, BUSY_2]),
      Left::Nothing
    )
  );
  for cut in 0..=to_server.len() {
    let (front, behind) = to_server.split_at(cut);
    assert_eq!(told_to_a_server(&[front, behind]), whole, "cut at {cut}");
  }
  let octets: Vec<&[u8]> = to_server.chunks(1).collect();
  assert_eq!(told_to_a_server(&octets), whole);

  // Behind the server's: a `PING`, and an `AWAY` whose text makes its body longer than 32 octets.
  let mut to_client = all(&[SERVER_FIRST, PING, "11002c 0000 5228"]);
  to_client.extend(b"a server that would like to say goodbye!");
  let whole = told_to_a_client(&[&to_client]);
  assert_eq!(
    whole,
    (
      vec![Event::Hello, Event::Away(Code::DONE)],
      all(&[CLIENT_FIRST, PONG]),
      Left::Nothing
    )
  );
  for cut in 0..=to_client.len() {
    let (front, behind) = to_client.split_at(cut);
    assert_eq!(told_to_a_client(&[front, behind]), whole, "cut at {cut}");
  }
  let octets: Vec<&[u8]> = to_client.chunks(1).collect();
  assert_eq!(told_to_a_client(&octets), whole);
}

#[test]
fn what_may_come_first() {
  // Each of the four octets is judged when it comes.
  for place in 0..4 {
    let mut first = hex("00677270");
    first[place] ^= 0x01;
    let mut server = new_server();
    assert_eq!(server.offer(at(0), &first[..=place]).then, Then::Never);
    assert_eq!(server.says(at(0)), all(&["00677270 1100020020"]));
    has_ended(&mut server, at(0), Ending::Linger, Code::PROTOCOL);

    let mut client = new_client();
    assert_eq!(client.says(at(0)), hex(CLIENT_FIRST));
    assert_eq!(client.offer(at(0), &first[..=place]).then, Then::Never);
    assert_eq!(client.says(at(0)), away(Code::PROTOCOL));
    has_ended(&mut client, at(0), Ending::Linger, Code::PROTOCOL);
  }

  // Every kind but `HELLO`; from a server an `AWAY` is right too. 0x92 may be passed over later on.
  for kind in (0..=0x13).chain([0x81, 0x92]) {
    if kind != 1 {
      let mut server = new_server();
      let _ = server.offer(at(0), &all(&["00677270", "1100020000"])[..4]);
      let _ = server.offer(at(0), &[kind, 0, 2, 0, 0]);
      assert_eq!(
        server.says(at(0)),
        all(&["00677270 1100020020"]),
        "{kind:#x}"
      );
    }
    if kind != 1 && kind != 0x11 {
      let mut client = new_client();
      let _ = client.says(at(0));
      let _ = client.offer(at(0), &hex("00677270"));
      let _ = client.offer(at(0), &[kind, 0, 2, 0, 0]);
      assert_eq!(client.says(at(0)), away(Code::PROTOCOL), "{kind:#x}");
    }
  }

  // A `HELLO` with a number, and a second one, before and behind the yes.
  let mut numbered = hex(CLIENT_FIRST);
  numbered[5] = 2;
  let mut server = new_server();
  let _ = server.offer(at(0), &numbered);
  assert_eq!(server.says(at(0)), all(&["00677270 1100020020"]));

  let mut server = new_server();
  let _ = server.offer(at(0), &hex(CLIENT_FIRST));
  let _ = server.offer(at(0), &hex(CLIENT_FIRST)[4..]);
  assert_eq!(server.says(at(0)), all(&["00677270 1100020020"]));
  has_ended(&mut server, at(0), Ending::Linger, Code::PROTOCOL);

  let mut server = open_server();
  let _ = server.offer(at(0), &hex(CLIENT_FIRST)[4..]);
  assert_eq!(server.says(at(0)), away(Code::PROTOCOL));

  let mut client = open_client();
  let _ = client.offer(at(0), &hex(SERVER_FIRST)[4..]);
  assert_eq!(client.says(at(0)), away(Code::PROTOCOL));
}

#[test]
fn a_handshake_that_is_refused() {
  const HELLO: &str = CLIENT_FIRST;
  type Case = (&'static str, &'static str, Code, fn(&mut Tried<Server>));
  let nothing: fn(&mut Tried<Server>) = |_| {};
  let cases: [Case; 11] = [
    (HELLO, "1100020000", Code::DONE, |server| {
      server.conn.refuse(at(0), Code::DONE, &words());
    }),
    (HELLO, "1100020008", Code::UNAUTHENTICATED, |server| {
      server.conn.refuse(at(0), Code::UNAUTHENTICATED, &words());
    }),
    (HELLO, "110005 000b 188827", Code::BUSY, |server| {
      let after = Some(5_000);
      let words = AwayWords { after, ..words() };
      server.conn.refuse(at(0), Code::BUSY, &words);
    }),
    // `away` says it as well, and it can be said before a single octet has come.
    (HELLO, "1100020000", Code::DONE, |server| {
      server.conn.away(at(0), at(30), Code::DONE, &words());
    }),
    ("", "110002000b", Code::BUSY, |server| {
      server.conn.away(at(0), at(0), Code::BUSY, &words());
    }),
    ("00677270 010001 02", "1100020021", Code::VERSION, nothing),
    ("00677270", "110002000f", Code::TIME, |server| {
      server.run(at(5));
    }),
    (
      "00677270 01000c 01 0a0767726f746f2f31 6a00",
      "110004 0007 300d",
      Code::UNKNOWN_WORD,
      nothing,
    ),
    (
      "00677270 010009 01 0a0663626f722f31",
      "110013 0022 5a0767726f746f2f31 5a066a736f6e2f31",
      Code::FLAVOR,
      nothing,
    ),
    (
      "00677270 010001 01",
      "110013 0022 5a0767726f746f2f31 5a066a736f6e2f31",
      Code::FLAVOR,
      nothing,
    ),
    ("00677270 010000", "1100020020", Code::PROTOCOL, nothing),
  ];

  for (first, said, code, then) in cases {
    let mut server = new_server();
    let _ = server.offer(at(0), &hex(first));
    then(&mut server);
    assert_eq!(server.conn.hello(), None);
    // Behind the four octets, and in place of the `HELLO`.
    let expected = all(&["00677270", said]);
    let end = Left::End(Ending::Linger);
    assert_eq!(server.says_until(at(5)), (expected.clone(), end));
    // The program is asked only about a `HELLO` that is right, and what it is told last is the end.
    let mut told = server.events();
    assert_eq!(told.pop(), Some(Event::Closed(code)));
    let asked = if first == HELLO {
      &[Event::Hello][..]
    } else {
      &[]
    };
    assert_eq!(told, asked, "{first}");
    assert_eq!(server.offer(at(5), &hex(OPEN_2)).then, Then::Never);
    assert_eq!(server.output(at(5), 64), (vec![], end));

    let mut client = new_client();
    let _ = client.says(at(0));
    let took = client.offer(at(0), &expected);
    assert_eq!((took.octets, took.then), (expected.len(), Then::Never));
    let theirs = client.conn.their_away().unwrap();
    match code {
      Code::BUSY => assert!(matches!(theirs.after, None | Some(5_000))),
      Code::UNKNOWN_WORD => assert_eq!(theirs.word, Some(13)),
      Code::FLAVOR => assert_eq!(theirs.flavors, List::of(FLAVORS)),
      _ => assert_eq!(theirs, words()),
    }
    assert_eq!(client.events(), [Event::Away(code), Event::Closed(code)]);
    assert_eq!(client.output(at(0), 64), (vec![], Left::End(Ending::Close)));
  }

  // A call that came before the answer was never taken: the number is 0, and nothing is said of it.
  let mut server = new_server();
  server.hears(at(0), &all(&[CLIENT_FIRST, OPEN_2, "040203 010203"]));
  server.conn.refuse(at(0), Code::UNAUTHENTICATED, &words());
  assert_eq!(server.says(at(0)), all(&["00677270 1100020008"]));

  // The answer is given once.
  let mut server = new_server();
  server.hears(at(0), &hex(CLIENT_FIRST));
  server.conn.refuse(at(0), Code::NO_RIGHT, &words());
  server.conn.accept(at(0), None);
  server.conn.refuse(at(0), Code::BUSY, &words());
  assert_eq!(server.says(at(0)), all(&["00677270 1100020009"]));

  let mut server = open_server();
  server.conn.refuse(at(0), Code::BUSY, &words());
  server.conn.accept(at(0), Some(at(1)));
  assert_eq!(server.says_until(at(0)), (vec![], Left::Nothing));
  assert_eq!(server.conn.due(), Some(at(25)));
}

#[test]
fn nothing_runs_before_the_yes() {
  let mut server = new_server();
  // The yes does nothing before the `HELLO` is there.
  server.conn.accept(at(0), None);
  let (front, last) = {
    let mut first = hex(CLIENT_FIRST);
    let last = first.pop().unwrap();
    (first, last)
  };
  server.hears(at(0), &front);
  server.conn.accept(at(0), None);
  assert_eq!(server.says_until(at(0)), (vec![], Left::Nothing));
  server.hears(at(0), &[last]);
  assert_eq!(server.events(), [Event::Hello]);

  // An early call with its request, and a `PING`: the program hears of nothing, and nobody is
  // answered.
  server.hears(at(1), &all(&[OPEN_2, "050204 02080714", PING]));
  assert_eq!(server.events(), []);
  assert_eq!(server.says_until(at(1)), (vec![], Left::Nothing));
  // However long the program takes.
  assert_eq!(server.conn.due(), None);
  server.run(at(100_000));
  assert_eq!(server.says_until(at(100_000)), (vec![], Left::Nothing));

  server.conn.accept(at(100_000), None);
  assert_eq!(server.says(at(100_000)), all(&[SERVER_FIRST, PONG, BUSY_2]));
}

#[test]
fn greeting_has_its_time() {
  let mut server = new_server();
  let (front, last) = {
    let first = hex(CLIENT_FIRST);
    (first[..first.len() - 1].to_vec(), first[first.len() - 1])
  };
  server.hears(at(4), &front);
  assert_eq!(server.conn.due(), Some(at(5)));
  server.run(at(5) - NANO);
  assert_eq!(server.says_until(at(5) - NANO), (vec![], Left::Nothing));
  server.run(at(5));
  assert_eq!(server.says(at(5)), all(&["00677270 110002000f"]));
  assert_eq!(server.offer(at(5), &[last]).then, Then::Never);
  has_ended(&mut server, at(5), Ending::Linger, Code::TIME);

  let mut client = new_client();
  let _ = client.says(at(0));
  assert_eq!(client.conn.due(), Some(at(10)));
  client.run(at(10) - NANO);
  assert_eq!(client.says_until(at(10) - NANO), (vec![], Left::Nothing));
  client.run(at(10));
  assert_eq!(client.says(at(10)), away(Code::TIME));
  has_ended(&mut client, at(10), Ending::Linger, Code::TIME);
}

#[test]
fn a_client_that_has_said_nothing_goes_without_a_word() {
  // An `AWAY` in place of a `HELLO` is a refusal, and a client can refuse nobody.
  let mut client = new_client();
  client.conn.away(at(0), at(0), Code::DONE, &words());
  has_ended(&mut client, at(0), Ending::Close, Code::DONE);

  let mut client = new_client();
  assert_eq!(client.output(at(0), 0), (vec![], Left::More));
  client.run(at(10));
  has_ended(&mut client, at(10), Ending::Close, Code::TIME);

  // With one octet gone it says both.
  let mut client = new_client();
  let (mut said, _) = client.output(at(0), 1);
  client.conn.away(at(0), at(0), Code::DONE, &words());
  said.extend(client.says(at(0)));
  assert_eq!(said, all(&[CLIENT_FIRST, "1100020000"]));
  has_ended(&mut client, at(0), Ending::Linger, Code::DONE);
}

#[test]
fn a_hello_that_does_not_fit() {
  // The version, the flavor and the three numbers have 24 octets, and the head of `who` three.
  let longest = MAX_BODY as usize - 24 - 3;
  let budget = Budget::new(usize::MAX);
  for (len, fits) in [(longest, true), (longest + 1, false)] {
    let who = vec![b'x'; len];
    let options = ClientOptions {
      who: Some(&who),
      ..client_options()
    };
    let parts = Plain::new(budget.clone());
    let mut client = Tried::<Client>::new(options, PipeKind::Octets, parts).unwrap();
    if fits {
      let said = client.says(at(0));
      assert_eq!(said.len(), 4 + 5 + MAX_BODY as usize);
      let mut server = new_server();
      server.hears(at(0), &said);
      assert_eq!(server.conn.hello().unwrap().who, Some(&who[..]));
    } else {
      assert_eq!(budget.taken(), 0);
      has_ended(&mut client, at(0), Ending::Close, Code::TOO_LONG);
    }
  }
}

#[test]
fn credentials_end() {
  let hour = at(3_600);
  let start = |until| {
    let mut server = new_server();
    server.hears(at(0), &hex(CLIENT_FIRST));
    server.conn.accept(at(2), until);
    let _ = server.says(at(2));
    server
  };
  // Somebody who is never silent.
  let speak = |server: &mut Tried<Server>, until: Duration| {
    let mut now = at(2);
    while now < until {
      server.hears(now, &hex(PING));
      assert!(!server.says(now).is_empty());
      now += at(20);
    }
  };

  let mut server = start(Some(hour));
  speak(&mut server, hour);
  assert_eq!(server.conn.due(), Some(hour + at(2)));
  server.run(hour + at(2) - NANO);
  assert_eq!(server.says_until(hour + at(2) - NANO).1, Left::Nothing);
  server.run(hour + at(2));
  assert_eq!(server.says(hour + at(2)), away(Code::UNAUTHENTICATED));
  has_ended(
    &mut server,
    hour + at(2),
    Ending::Linger,
    Code::UNAUTHENTICATED,
  );

  // No call comes too late with it: nothing is read behind the end, and nothing else is said.
  let mut server = start(Some(at(10)));
  server.hears(at(12) - NANO, &hex(PING));
  assert_eq!(server.offer(at(12), &hex(OPEN_2)).octets, 0);
  assert_eq!(server.says(at(12)), away(Code::UNAUTHENTICATED));

  let mut server = start(Some(at(10)));
  server.hears(at(12) - NANO, &hex(PING));
  assert_eq!(server.says(at(12)), away(Code::UNAUTHENTICATED));

  // Without an end, or with one that no clock can say, never.
  for until in [None, Some(Duration::MAX)] {
    let mut server = start(until);
    speak(&mut server, hour * 3);
    server.run(hour * 3);
    assert_eq!(server.says_until(hour * 3).1, Left::Nothing);
  }
}

#[test]
fn silence() {
  // Nothing at all.
  let mut server = open_server();
  assert_eq!(server.conn.due(), Some(at(25)));
  server.run(at(25) - NANO);
  assert_eq!(server.says(at(25) - NANO), []);
  server.run(at(25));
  assert_eq!(server.says(at(25)), hex(PING));
  assert_eq!(server.conn.due(), Some(at(35)));
  server.run(at(35) - NANO);
  assert_eq!(server.says_until(at(35) - NANO), (vec![], Left::Nothing));
  server.run(at(35));
  assert_eq!(
    server.output(at(35), 64),
    (away(Code::SILENT), Left::End(Ending::Abort))
  );
  has_ended(&mut server, at(35), Ending::Abort, Code::SILENT);

  // A `PONG` at 30 s: the next one 25 s behind the last octet that went.
  let mut server = open_server();
  server.run(at(25));
  assert_eq!(server.says(at(25)), hex(PING));
  server.hears(at(30), &hex(PONG));
  assert_eq!(server.conn.due(), Some(at(50)));
  server.run(at(50));
  assert_eq!(server.says(at(50)), hex("0f0008 0200000000000000"));

  // Any octet at all is an answer: here the first one of a frame that never ends.
  let mut server = open_server();
  server.run(at(25));
  assert_eq!(server.says(at(25)), hex(PING));
  server.hears(at(34), &[0x0f]);
  server.run(at(35));
  assert_eq!(server.says_until(at(35)), (vec![], Left::Nothing));

  // Octets come and none go: the peer hears nothing of this side, so it says something.
  let mut server = open_server();
  for second in 1..25 {
    server.hears(at(second), &hex("090004 80808001"));
  }
  assert_eq!(server.conn.due(), Some(at(25)));
  server.run(at(25));
  assert_eq!(server.says(at(25)), hex(PING));
  server.hears(at(26), &hex("090004 80808001"));
  server.run(at(40));
  assert_eq!(server.says_until(at(40)), (vec![], Left::Nothing));

  // Whoever comes late asks first.
  let mut server = open_server();
  server.run(at(60));
  assert_eq!(server.says(at(60)), hex(PING));
  assert_eq!(server.conn.due(), Some(at(70)));
  server.run(at(70));
  assert_eq!(server.says_until(at(70)).1, Left::End(Ending::Abort));

  // The peer is asked when the `PING` has gone, and not when it was due.
  let mut server = open_server();
  server.run(at(25));
  server.run(at(44));
  let (front, _) = server.output(at(45), 10);
  assert_eq!(front, hex(PING)[..10]);
  assert_eq!(server.says(at(46)), hex(PING)[10..]);
  assert_eq!(server.conn.due(), Some(at(56)));
  server.run(at(56));
  assert_eq!(server.says_until(at(56)).1, Left::End(Ending::Abort));

  // An octet between the two: nobody is asked any more.
  let mut server = open_server();
  server.run(at(25));
  server.hears(at(30), &hex("090004 80808001"));
  assert_eq!(server.says(at(45)), hex(PING));
  assert_eq!(server.conn.due(), Some(at(55)));
  server.run(at(55));
  assert_eq!(server.says(at(55)), hex("0f0008 0200000000000000"));

  // Nobody is asked before both `HELLO`s are there, and then at once if it is time.
  let mut server = new_server();
  server.hears(at(0), &hex(CLIENT_FIRST));
  assert_eq!(server.conn.due(), None);
  server.conn.accept(at(40), None);
  assert_eq!(server.conn.due(), Some(at(25)));
  server.run(at(40));
  assert_eq!(server.says(at(40)), all(&[SERVER_FIRST, PING]));
}

#[test]
fn a_carrier_that_takes_nothing() {
  // Nobody is asked for a sign of life here.
  let patient = || {
    open_server_with(ServerOptions {
      limits: Limits {
        quiet: at(3_600),
        ..Limits::SERVER
      },
      ..server_options()
    })
  };

  let mut server = patient();
  server.hears(at(1), &hex(PING));
  assert_eq!(server.output(at(2), 0), (vec![], Left::More));
  assert_eq!(server.conn.due(), Some(at(31)));
  // Whatever comes meanwhile, the carrier takes nothing.
  server.hears(at(20), &hex(PING));
  server.run(at(31) - NANO);
  assert_eq!(server.output(at(31) - NANO, 0), (vec![], Left::More));
  server.run(at(31));
  assert_eq!(server.output(at(31), 0), (vec![], Left::End(Ending::Abort)));
  assert_eq!(server.events(), [Event::Closed(Code::SILENT)]);
  assert_eq!(server.conn.due(), None);

  // One octet that goes begins the time anew.
  let mut server = patient();
  server.hears(at(1), &hex(PING));
  assert_eq!(server.output(at(30), 1).0, hex(PONG)[..1]);
  assert_eq!(server.conn.due(), Some(at(60)));

  // An `AWAY` that ends the connection does not hold it either. As long as it has not begun it gives
  // way: nobody was told why, and what ends the connection is the carrier. It has begun with the first
  // octet that goes out in it, the four in front of the first frame among them, and keeps its code
  // from there on.
  let end = Left::End(Ending::Abort);
  let broken: fn(&mut Tried<Server>) = |server| {
    let _ = server.offer(at(1), &[0x12]);
  };
  let refused: fn(&mut Tried<Server>) = |server| {
    server.conn.away(at(1), at(60), Code::DONE, &words());
  };
  type Case = (
    fn() -> Tried<Server>,
    &'static str,
    fn(&mut Tried<Server>),
    Code,
  );
  let cases: [Case; 3] = [
    (patient, "", broken, Code::PROTOCOL),
    (new_server, "00677270", broken, Code::PROTOCOL),
    (new_server, "00677270", refused, Code::DONE),
  ];
  for (make, front, ends, code) in cases {
    let mut server = make();
    ends(&mut server);
    assert_eq!(server.output(at(1), 0), (vec![], Left::More));
    assert_eq!(server.events(), []);
    assert_eq!(server.conn.due(), Some(at(31)));
    server.run(at(31));
    assert_eq!(server.events(), [Event::Closed(Code::SILENT)]);
    let said = [hex(front), away(Code::SILENT)].concat();
    assert_eq!(server.output(at(31), 64), (said, end));

    for gone in [1, 4] {
      let mut server = make();
      ends(&mut server);
      let said = [hex(front), away(code)].concat();
      let (front, behind) = said.split_at(gone);
      assert_eq!(server.output(at(1), gone), (front.to_vec(), Left::More));
      server.run(at(31));
      assert_eq!(server.events(), [Event::Closed(code)]);
      assert_eq!(server.output(at(31), 64), (behind.to_vec(), end));
    }
  }

  // Whoever leaves in order has not ended yet. So it is the carrier that ends it, also behind an
  // `AWAY` that has begun.
  let mut server = patient();
  server.conn.away(at(1), at(60), Code::DONE, &words());
  assert_eq!(server.output(at(1), 1), (vec![0x11], Left::More));
  server.run(at(31));
  assert_eq!(server.events(), [Event::Closed(Code::SILENT)]);
  let said = [&away(Code::DONE)[1..], &away(Code::SILENT)].concat();
  assert_eq!(server.output(at(31), 64), (said, end));

  // The call that says how it ends is the last one that writes, whatever room it had.
  for room in [0, 1, 4, 5, 64] {
    let mut server = patient();
    server.hears(at(1), &hex(PING));
    assert_eq!(server.output(at(1), 0).1, Left::More);
    server.run(at(31));
    let mut said = away(Code::SILENT);
    said.truncate(room);
    assert_eq!(server.output(at(31), room), (said, end));
    for _ in 0..3 {
      assert_eq!(server.output(at(31), 64), (vec![], end));
    }
  }
}

#[test]
fn silent_has_one_end() {
  // Whoever says it: the machine, when the peer or the carrier is dead, or the program, behind the
  // handshake, while it leaves, or in place of the `HELLO`.
  type Way = (&'static str, &'static str, fn() -> Tried<Server>);
  let ways: [Way; 5] = [
    ("a dead peer", "", || {
      let mut server = open_server();
      server.run(at(25));
      assert_eq!(server.says(at(25)), hex(PING));
      server.run(at(35));
      server
    }),
    ("a dead carrier", "", || {
      let mut server = open_server();
      server.conn.away(at(5), at(60), Code::DONE, &words());
      assert_eq!(server.output(at(5), 0).1, Left::More);
      server.run(at(35));
      server
    }),
    ("`away`", "", || {
      let mut server = tight_server();
      server.hears(at(35), &all(&[PING, OPEN_2]));
      server.conn.away(at(35), at(60), Code::SILENT, &words());
      server
    }),
    ("`away` behind an `away`", "", || {
      let mut server = open_server();
      server.conn.away(at(35), at(60), Code::DONE, &words());
      server.conn.away(at(35), at(60), Code::SILENT, &words());
      server
    }),
    ("`refuse`", "00677270", || {
      let mut server = new_server();
      server.hears(at(0), &hex(CLIENT_FIRST));
      assert_eq!(server.events(), [Event::Hello]);
      server.conn.refuse(at(35), Code::SILENT, &words());
      server
    }),
  ];
  let end = Left::End(Ending::Abort);
  for (what, front, make) in ways {
    for room in [0, 3, 64] {
      let mut server = make();
      server.conn.check().unwrap();
      assert_eq!(server.events(), [Event::Closed(Code::SILENT)], "{what}");
      assert_eq!(server.conn.due(), None, "{what}");
      let mut said = [hex(front), away(Code::SILENT)].concat();
      said.truncate(room);
      assert_eq!(server.output(at(35), room), (said, end), "{what}");
      assert_eq!(server.output(at(35), 64), (vec![], end), "{what}");
      assert_eq!(server.offer(at(35), &hex(PING)).then, Then::Never);
      assert_eq!(server.events(), [], "{what}");
    }
  }

  // Its words go with it, as far as there is room. And a client that has said nothing goes without a
  // word, but in the same way.
  let mut server = open_server();
  let text = Some(&b"bye"[..]);
  let words = AwayWords { text, ..words() };
  server.conn.away(at(1), at(1), Code::SILENT, &words);
  assert_eq!(
    server.output(at(1), 64),
    (hex("110007 0024 5203627965"), end)
  );

  let mut client = new_client();
  client.conn.away(at(0), at(0), Code::SILENT, &words);
  assert_eq!(client.events(), [Event::Closed(Code::SILENT)]);
  assert_eq!(client.output(at(0), 64), (vec![], end));

  // The `SILENT` of the peer is an `AWAY` like any other: there is nothing to give up any more.
  let mut client = open_client();
  let _ = client.offer(at(1), &away(Code::SILENT));
  has_ended(&mut client, at(1), Ending::Close, Code::SILENT);
}

#[test]
fn octets_that_are_offered_again() {
  // As many refusals as can wait, and one call more. Its head is taken, and its body has to wait.
  let held = || {
    let calls = MOST_REFUSALS as u64 + 1;
    let opens: Vec<u8> = (1..=calls).flat_map(|n| open(2 * n)).collect();
    let mut server = tight_server();
    let took = server.offer(at(0), &opens);
    assert_eq!((opens.len() - took.octets, took.then), (6, Then::NotYet));
    // The `PING` goes, and nothing behind it.
    server.run(at(25));
    assert_eq!(server.output(at(25), 11).0, hex(PING));
    assert_eq!(server.conn.due(), Some(at(35)));
    (server, opens[took.octets..].to_vec())
  };
  let nothing = Took {
    octets: 0,
    then: Then::NotYet,
  };

  // The same octets once more, or a part of them, are no sign of life.
  let (mut server, body) = held();
  for now in [at(25), at(30), at(35) - NANO] {
    assert_eq!(server.offer(now, &body), nothing);
    assert_eq!(server.offer(now, &body[..2]), nothing);
    assert_eq!(server.offer(now, &[]), nothing);
  }
  assert_eq!(server.conn.due(), Some(at(35)));
  server.run(at(35));
  assert_eq!(
    server.output(at(35), 64),
    (away(Code::SILENT), Left::End(Ending::Abort))
  );
  has_ended(&mut server, at(35), Ending::Abort, Code::SILENT);

  // One octet more is one, though it has to wait too.
  let (mut server, body) = held();
  let more = [&body[..], &[0x04]].concat();
  assert_eq!(server.offer(at(30), &more), nothing);
  assert_eq!(server.conn.due(), Some(at(50)));
  // But not twice.
  server.run(at(50));
  let _ = server.output(at(50), 11);
  assert_eq!(server.offer(at(51), &more), nothing);
  assert_eq!(server.conn.due(), Some(at(60)));
  // Nor is what was offered before and is taken later.
  let _ = server.says(at(52));
  server.hears(at(52), &more);
  assert_eq!(server.conn.due(), Some(at(60)));
  server.hears(at(53), &[0x02]);
  assert_eq!(server.conn.due(), Some(at(77)));
}

#[test]
fn a_ping_in_pieces() {
  let left = |server: &Tried<Server>| server.conn.life.patience_left();
  // Nothing has come for 26 s, though something has just gone.
  let asked = || {
    let mut server = open_server();
    server.run(at(25));
    assert_eq!(server.says(at(25)), hex(PING));
    server
  };

  // What it ends is told by its first octet, however long the rest takes.
  let ping = hex(PING);
  for cut in 1..ping.len() {
    for later in [at(26), at(30), at(49)] {
      let mut server = asked();
      server.hears(at(26), &ping[..cut]);
      server.hears(later, &ping[cut..]);
      assert_eq!(left(&server), MOST_USELESS, "cut at {cut}, on at {later:?}");
      assert_eq!(server.says(later), hex(PONG));
    }
  }

  // Behind another frame it ends no silence, whether the two come together or not.
  let room = hex("090004 80808001");
  let both = [&room[..], &ping[..]].concat();
  for cut in 0..=both.len() {
    let mut server = asked();
    server.hears(at(26), &both[..cut]);
    server.hears(at(26), &both[cut..]);
    assert_eq!(left(&server), MOST_USELESS - 1, "cut at {cut}");
  }

  // Nor when a `PONG` had to wait as it began, though that goes before the rest of it comes.
  for cut in 1..ping.len() {
    let mut server = asked();
    server.hears(at(26), &[&ping[..], &ping[..cut]].concat());
    assert_eq!(server.says(at(26)), hex(PONG));
    server.hears(at(26), &ping[cut..]);
    assert_eq!(left(&server), MOST_USELESS - 1, "cut at {cut}");
  }

  // One that lies unread behind a frame that has to wait is judged when it is read: with the octets
  // in front of it, and when something has just gone.
  let calls = MOST_REFUSALS as u64 + 1;
  let mut octets: Vec<u8> = (1..=calls).flat_map(|n| open(2 * n)).collect();
  octets.extend(&ping);
  let mut server = tight_server();
  let took = server.offer(at(0), &octets);
  assert_eq!((octets.len() - took.octets, took.then), (17, Then::NotYet));
  let _ = server.says(at(21));
  server.hears(at(21), &octets[took.octets..]);
  assert_eq!(left(&server), MOST_USELESS - 1);

  // One whose head has to wait was never the first, and pays, though every `PONG` has gone when it
  // goes on.
  let mut server = asked();
  let pings: Vec<u8> = (0..18).flat_map(|_| hex(PING)).collect();
  let took = server.offer(at(26), &pings);
  assert_eq!(took.then, Then::NotYet);
  assert_eq!(left(&server), MOST_USELESS - 15);
  assert_eq!(server.says(at(26)).len(), 16 * 11);
  server.hears(at(26), &pings[took.octets..]);
  assert_eq!(left(&server), MOST_USELESS - 17);
}

#[test]
fn each_ping_has_one_answer() {
  // The way there and back takes longer than the silence that calls for the next `PING`.
  let numbered = |kind: u8, number: u8| [&[kind, 0, 8, number][..], &[0; 7]].concat();
  let limits = Limits {
    quiet: at(1),
    ..Limits::SERVER
  };
  let options = ServerOptions {
    limits,
    ..server_options()
  };
  let mut server = open_server_with(options);
  let left = |server: &Tried<Server>| server.conn.life.patience_left();
  for number in 1..=3 {
    let now = at(u64::from(number));
    server.run(now);
    assert_eq!(server.says(now), numbered(0x0f, number));
    // Something comes, so that nobody waits for the answer.
    server.hears(now, &hex("090004 80808001"));
  }
  for number in [1, 2, 3] {
    server.hears(at(3), &numbered(0x10, number));
  }
  assert_eq!(left(&server), MOST_USELESS);

  // One that lies unread since before its `PING` went is judged when it is read, too. What is free
  // stays bounded all the same: one for each `PING`.
  let calls = MOST_REFUSALS as u64 + 1;
  let mut octets: Vec<u8> = (1..=calls).flat_map(|n| open(2 * n)).collect();
  octets.extend([numbered(0x10, 1), numbered(0x10, 1)].concat());
  let mut waiting = tight_server();
  let took = waiting.offer(at(0), &octets);
  assert_eq!((octets.len() - took.octets, took.then), (28, Then::NotYet));
  waiting.run(at(25));
  assert_eq!(waiting.output(at(25), 11).0, numbered(0x0f, 1));
  let _ = waiting.says(at(26));
  waiting.hears(at(26), &octets[took.octets..]);
  assert_eq!(left(&waiting), MOST_USELESS - 1);

  // No `PING` has two, and one that never went has none.
  for (count, number) in [3, 1, 4, 0, 200].into_iter().enumerate() {
    server.hears(at(3), &numbered(0x10, number));
    assert_eq!(left(&server), MOST_USELESS - 1 - count as u32, "{number}");
  }
}

#[test]
fn sixteen_pongs() {
  let ping = |number: u8| {
    let mut octets = hex("0f0008");
    octets.extend([number; 8]);
    octets
  };
  let pong = |number: u8| {
    let mut octets = hex("100008");
    octets.extend([number; 8]);
    octets
  };

  let mut server = open_server();
  let pings: Vec<u8> = (0..18).flat_map(ping).collect();
  let took = server.offer(at(1), &pings);
  // The head of the seventeenth is read, and its body waits.
  let read = MOST_PONGS * 11 + 3;
  assert_eq!((took.octets, took.then), (read, Then::NotYet));
  // Offered again before something has gone, nothing more is taken.
  assert_eq!(
    server.offer(at(1), &pings[read..]),
    Took {
      octets: 0,
      then: Then::NotYet
    }
  );

  // One goes, one comes.
  assert_eq!(server.output(at(1), 11).0, pong(0));
  let took = server.offer(at(1), &pings[read..]);
  assert_eq!((took.octets, took.then), (11, Then::NotYet));
  let rest = read + 11;
  assert_eq!(rest, 17 * 11 + 3);

  let said = server.says(at(1));
  assert_eq!(said, (1..17).flat_map(pong).collect::<Vec<u8>>());
  server.hears(at(1), &pings[rest..]);
  assert_eq!(server.says(at(1)), pong(17));
}

#[test]
fn the_budget() {
  let useless = [
    ("a `PING` too many", "0f0008 0900000000000000"),
    ("a `PONG` that answers nothing", "100008 0900000000000000"),
    ("a small `ROOM`", "090002 ff07"),
    ("a small `ROOM` for a call that is over", "090202 ff07"),
    ("a `STOP` for a call that is over", "080201 00"),
    ("a kind that is passed over", "920702 0102"),
    ("a small piece", "030201 00"),
  ];
  // The first `STOP` for a call may have crossed its end.
  let refused = all(&[OPEN_2, "080201 00"]);
  for (what, octets) in useless {
    let octets = hex(octets);
    let mut server = tight_server();
    server.hears(at(0), &refused);
    let _ = server.says(at(0));
    for count in 0..MOST_USELESS {
      assert_eq!(
        server.offer(at(0), &octets).then,
        Then::More,
        "{what}: {count}"
      );
      let _ = server.says(at(0));
    }
    assert_eq!(server.offer(at(0), &octets).then, Then::Never, "{what}");
    assert_eq!(server.says(at(0)), away(Code::FLOOD), "{what}");
    has_ended(&mut server, at(0), Ending::Linger, Code::FLOOD);

    // Ten seconds give ten back.
    let mut server = tight_server();
    server.hears(at(0), &refused);
    let _ = server.says(at(0));
    for _ in 0..MOST_USELESS {
      server.hears(at(0), &octets);
      let _ = server.says(at(0));
    }
    for _ in 0..10 {
      server.hears(at(10) + NANO, &octets);
      let _ = server.says(at(10) + NANO);
    }
    assert_eq!(server.offer(at(11) - NANO, &octets).then, Then::Never);
  }

  // A small piece of an event is one too, at a client.
  let piece = hex("0a0701 00");
  let mut client = open_client();
  for _ in 0..MOST_USELESS {
    client.hears(at(0), &piece);
  }
  assert_eq!(client.offer(at(0), &piece).then, Then::Never);
  assert_eq!(client.says(at(0)), away(Code::FLOOD));

  // What has a use, or is honest, costs nothing.
  let mut server = tight_server();
  let free = all(&[
    "090002 8008",
    "090202 8008",
    "040200",
    "050201 00",
    "060200",
  ]);
  server.hears(at(0), &hex(OPEN_2));
  for _ in 0..2 * MOST_USELESS {
    server.hears(at(0), &free);
  }
  assert_eq!(server.says(at(0)), hex(BUSY_2));
  let left = |server: &Tried<Server>| server.conn.life.patience_left();
  assert_eq!(left(&server), MOST_USELESS);

  // A `PING` behind 20 s without an octet in is free, and the one behind it is not. Nor is it when
  // octets came in and none went out for so long, as long as no `PONG` waits.
  let mut server = open_server();
  server.hears(at(20) - NANO, &hex(PING));
  assert_eq!(left(&server), MOST_USELESS - 1);
  let _ = server.says(at(20) - NANO);

  let mut server = open_server();
  server.hears(at(20), &all(&[PING, PING]));
  assert_eq!(left(&server), MOST_USELESS - 1);
  let _ = server.says(at(20));
  server.hears(at(21), &hex(PING));
  assert_eq!(left(&server), MOST_USELESS - 1, "a second gives one back");
  let _ = server.says(at(21));

  let mut server = open_server();
  server.hears(at(19), &hex("090004 80808001"));
  server.hears(at(20), &hex(PING));
  assert_eq!(left(&server), MOST_USELESS);
  server.hears(at(20), &hex(PING));
  assert_eq!(left(&server), MOST_USELESS - 1);
  assert_eq!(server.says(at(20)), all(&[PONG, PONG]));

  // So it is when nothing came in for so long, though something has just gone out: two sides that
  // were silent together ask each other at about the same moment.
  let mut server = open_server();
  server.run(at(25));
  assert_eq!(server.says(at(25)), hex(PING));
  server.hears(at(26), &hex(PING));
  assert_eq!(left(&server), MOST_USELESS);

  // The first `PONG` with the octets of the last `PING` has a use, and only that one.
  let mut server = open_server();
  server.hears(at(0), &hex(PONG));
  assert_eq!(left(&server), MOST_USELESS - 1, "nobody had asked");
  let mut server = open_server();
  server.run(at(25));
  assert_eq!(server.says(at(25)), hex(PING));
  server.hears(at(25), &hex(PONG));
  assert_eq!(left(&server), MOST_USELESS);
  server.hears(at(25), &hex(PONG));
  assert_eq!(left(&server), MOST_USELESS - 1);
}

#[test]
fn an_open_is_refused() {
  let mut server = tight_server();
  server.hears(at(0), &hex(OPEN_2));
  assert_eq!(server.says(at(0)), hex(BUSY_2));
  assert_eq!(server.events(), []);

  let mut server = tight_server_with(ServerOptions {
    busy_after: Some(200),
    ..server_options()
  });
  server.hears(at(0), &hex(OPEN_2));
  assert_eq!(server.says(at(0)), hex("070207 080b1001 18c801"));

  // Everything that a caller may say for a call that is over is dropped, whole or in pieces.
  let mut server = tight_server();
  let rest = "030202 0102 040200 050201 00 060200 080201 00 090203 808008";
  server.hears(at(0), &all(&[OPEN_2, rest]));
  assert_eq!(server.says(at(0)), hex(BUSY_2));
  for octet in hex(rest) {
    server.hears(at(0), &[octet]);
  }
  assert_eq!(server.says_until(at(0)), (vec![], Left::Nothing));

  // Numbers may jump, and what lies between two of them is over.
  let mut server = tight_server();
  let mut forty = open(40);
  forty.extend(hex("040600 042600 042800"));
  server.hears(at(0), &hex(OPEN_2));
  server.hears(at(0), &forty);
  assert_eq!(server.says(at(0)), [hex(BUSY_2), busy(40)].concat());

  let broken = [
    ("the same number again", OPEN_2),
    ("one below it", "020106 080410b0ea01"),
    ("the connection's", "020006 080410b0ea01"),
    ("a server's", "020306 080410b0ea01"),
    ("an item for a call that never was", "040401 00"),
    ("an item for a call of a server's", "040101 00"),
    ("an item for the connection", "040001 00"),
    ("an end for a call that never was", "060400"),
    ("a stop for one", "080401 00"),
    ("room for one", "090403 808008"),
    ("a piece without an octet", "030200"),
    ("a stop without a code", "080200"),
    ("a stop with too much behind it", "080202 0000"),
    ("no room", "090201 00"),
    ("a room that is spelled too long", "090202 8000"),
    (
      "room for a call that is over, and too much of it",
      "090205 ffffffff1f",
    ),
    ("a `PING` with a number", "0f0208 0100000000000000"),
    ("a `PING` of seven octets", "0f0007 01000000000000"),
    // What is too long is told by its head alone.
    ("a `PING` of nine", "0f0009"),
    ("a `PONG` of nine", "100009"),
    ("a stop of six", "080206"),
    ("a room of six", "090006"),
    ("a `PONG` with a number", "100208 0100000000000000"),
    ("a failure", "070202 0802"),
    ("a topic", "0c0702 0102"),
    ("an event", "0b0701 00"),
    ("a piece of one", "0a0701 00"),
    ("a kind that must be known", "1200 00"),
    ("the kind 0", "000000"),
    (
      "a known kind that may be passed over",
      "8f0008 0100000000000000",
    ),
    ("a body that is too long", "0402818001"),
    ("a head that cannot be read", "020402 0904"),
  ];
  for (what, octets) in broken {
    let mut server = tight_server();
    server.hears(at(0), &hex(OPEN_2));
    let _ = server.says(at(0));
    assert_eq!(
      server.offer(at(0), &hex(octets)).then,
      Then::Never,
      "{what}"
    );
    assert_eq!(server.says(at(0)), away(Code::PROTOCOL), "{what}");
    has_ended(&mut server, at(0), Ending::Linger, Code::PROTOCOL);
  }

  // At a client no call has ever been opened.
  let broken = [
    ("an item", "040200"),
    ("a failure", "070202 0802"),
    ("a stop", "080201 00"),
    ("room", "090203 808008"),
    ("a call that hears a topic", "0c0702 0102"),
    ("a call that hears it no more", "0c0702 0202"),
    ("a call that has lost an event", "0c0703 030201"),
    ("a topic for no call", "0c0702 0100"),
    ("a topic that cannot be read", "0c0702 0402"),
    ("a topic that is too long", "0c0720"),
    ("a topic that lost nothing", "0c0703 030200"),
  ];
  for (what, octets) in broken {
    let mut client = open_client();
    let _ = client.offer(at(0), &hex(octets));
    assert_eq!(client.says(at(0)), away(Code::PROTOCOL), "{what}");
  }
  // An event that nobody hears is dropped.
  let mut client = open_client();
  client.hears(at(0), &all(&["0b0703 010203", "0b0700"]));
  assert_eq!(client.says_until(at(0)), (vec![], Left::Nothing));
}

#[test]
fn a_full_ring() {
  let most = MOST_REFUSALS as u64;
  let opens: Vec<u8> = (1..=most + 2).flat_map(|n| open(2 * n)).collect();
  let mut server = tight_server();
  let took = server.offer(at(0), &opens);
  let behind = open(2 * (most + 2)).len();
  let held = open(2 * (most + 1)).len();
  let read = opens.len() - behind - held + (held - 6);
  assert_eq!((took.octets, took.then), (read, Then::NotYet));
  assert_eq!(server.offer(at(0), &opens[read..]).octets, 0);
  assert_eq!(server.conn.life.patience_left(), MOST_USELESS);

  // Where one has gone, one comes: the head that was read is not forgotten.
  assert_eq!(server.output(at(0), busy(2).len()).0, busy(2));
  let took = server.offer(at(0), &opens[read..]);
  assert_eq!((took.octets, took.then), (6 + behind - 6, Then::NotYet));
  let said = server.says(at(0));
  let expected: Vec<u8> = (2..=most + 1).flat_map(|n| busy(2 * n)).collect();
  assert_eq!(said, expected);
  server.hears(at(0), &opens[opens.len() - 6..]);
  assert_eq!(server.says(at(0)), busy(2 * (most + 2)));

  // A server without places does not cut a caller who cannot know it.
  let mut server = tight_server();
  for n in 1..=10_000 {
    server.hears(at(0), &open(2 * n));
    assert_eq!(server.says(at(0)), busy(2 * n));
  }
  assert_eq!(server.conn.life.patience_left(), MOST_USELESS);
}

#[test]
fn a_row_that_was_refused_waits_for_a_refusal_to_go() {
  // The fourth asking is for the second step of the row, behind eight refusals.
  let budget = Budget::new(usize::MAX);
  let parts = Refusing::with_tight(budget, Some(4), true);
  let mut server =
    Tried::<Server, Refusing>::new(server_options(), PipeKind::Octets, parts).unwrap();
  let asked = |server: &Tried<Server, Refusing>| server.conn.life.own.parts().asked();
  server.hears(at(0), &hex(CLIENT_FIRST));
  server.conn.accept(at(0), None);
  let _ = server.says(at(0));
  let opens: Vec<u8> = (1..=9).flat_map(|n| open(2 * n)).collect();
  let took = server.offer(at(0), &opens);
  assert_eq!((opens.len() - took.octets, took.then), (6, Then::NotYet));
  assert_eq!(asked(&server), 4);

  // There would be memory now, but nobody asks again, however often the ninth is offered.
  let body = &opens[took.octets..];
  for _ in 0..3 {
    assert_eq!(server.output(at(0), 0), (vec![], Left::More));
    let took = server.offer(at(0), body);
    assert_eq!((took.octets, took.then), (0, Then::NotYet));
  }
  assert_eq!(asked(&server), 4);

  // One goes, and the ninth has its place. The tenth asks for a new step.
  assert_eq!(server.output(at(0), busy(2).len()).0, busy(2));
  server.hears(at(0), body);
  assert_eq!(asked(&server), 4);
  server.hears(at(0), &open(20));
  assert_eq!(asked(&server), 5);
  let expected: Vec<u8> = (2..=10).flat_map(|n| busy(2 * n)).collect();
  assert_eq!(server.says(at(0)), expected);
}

/// Whether this head alone ends the connection. Nothing of its body is there.
fn is_broken_by<R: Role>(mut tried: Tried<R>, head: &[u8]) -> bool {
  let took = tried.offer(at(0), head);
  if took.then == Then::More {
    assert_eq!(took.octets, head.len());
    return false;
  }
  assert_eq!(tried.says(at(0)), away(Code::PROTOCOL));
  true
}

#[test]
fn a_length_that_cannot_be_right() {
  let most = MAX_BODY as usize;
  // The kind, the number that it stands with, and the shortest and the longest body it can have.
  let from_a_client = [
    ("OPEN", 0x02, 4, 2, most),
    ("ITEM_PIECE", 0x03, 2, 1, most),
    ("ITEM", 0x04, 2, 0, most),
    ("ITEM_LAST", 0x05, 2, 0, most),
    ("END", 0x06, 2, 0, most),
    ("STOP", 0x08, 2, 1, 5),
    ("ROOM", 0x09, 2, 1, 5),
    ("ROOM of the connection", 0x09, 0, 1, 5),
    ("PING", 0x0f, 0, 8, 8),
    ("PONG", 0x10, 0, 8, 8),
    ("AWAY", 0x11, 0, 2, most),
    ("a kind that may be passed over", 0x92, 0, 0, most),
  ];
  let from_a_server = [
    ("FAIL", 0x07, 2, 2, most),
    ("EVENT_PIECE", 0x0a, 7, 1, most),
    ("EVENT", 0x0b, 7, 0, most),
    ("TOPIC", 0x0c, 7, 2, 15),
    ("PING", 0x0f, 0, 8, 8),
    ("AWAY", 0x11, 0, 2, most),
  ];
  let borders = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 14, 15, 16, 100, most];
  let head = |kind: u8, number: u8, length: usize| {
    let mut head = vec![kind, number];
    head.extend(varint(length as u64));
    head
  };
  for length in borders {
    for (what, kind, number, least, longest) in from_a_client {
      let mut server = tight_server();
      server.hears(at(0), &hex(OPEN_2));
      let _ = server.says(at(0));
      // No record is one octet, and `END` has nothing else.
      let is_right = (least..=longest).contains(&length) && (what, length) != ("END", 1);
      let is_broken = is_broken_by(server, &head(kind, number, length));
      assert_eq!(is_broken, !is_right, "{what} of {length}");
    }
    for (what, kind, number, least, longest) in from_a_server {
      let mut client = open_client();
      client.conn.life.has_opened(Number::new(2).unwrap());
      let is_right = (least..=longest).contains(&length);
      let is_broken = is_broken_by(client, &head(kind, number, length));
      assert_eq!(is_broken, !is_right, "{what} of {length}");
    }
  }

  // The first frame of all, on either side.
  for (length, is_right) in [(0, false), (1, true), (most, true)] {
    let mut server = new_server();
    let mut first = hex("00677270");
    first.extend(head(0x01, 0, length));
    let took = server.offer(at(0), &first);
    assert_eq!(took.then == Then::More, is_right, "HELLO of {length}");
    let mut client = new_client();
    let _ = client.says(at(0));
    let took = client.offer(at(0), &first);
    assert_eq!(took.then == Then::More, is_right, "HELLO of {length}");
  }
}

#[test]
fn words_that_are_not_built() {
  let refused = [
    ("a chain", "020204 5a02080d", "070206 080710013 00b"),
    ("a one-way call", "020204 08092801", "070206 0807100130 05"),
    (
      "a word that nobody knows",
      "020204 08046001",
      "070206 08071001300c",
    ),
    (
      "one inside a step",
      "020206 5a04080d2001",
      "070206 08071001300b",
    ),
  ];
  for (what, octets, answer) in refused {
    let mut server = open_server();
    server.hears(at(0), &hex(octets));
    assert_eq!(server.says(at(0)), hex(answer), "{what}");
  }

  let broken = [
    ("a blob", "020202 4002"),
    ("pieces of a blob", "0d0201 00"),
    ("the last one", "0e0200"),
    ("a bare call", "020204 08042001"),
    ("a number in the head", "020204 08043802"),
    ("a push of a client's", "020202 0807"),
    ("a push that is one-way", "020204 08072801"),
    ("a chain with a number", "020206 38025a02080d"),
    ("a head without a method", "020200"),
    ("a method that is spelled too long", "020203 088400"),
  ];
  for (what, octets) in broken {
    let mut server = open_server();
    let _ = server.offer(at(0), &hex(octets));
    assert_eq!(server.says(at(0)), away(Code::PROTOCOL), "{what}");
  }

  let mut client = open_client();
  let _ = client.offer(at(0), &hex("020102 0807"));
  assert_eq!(client.says(at(0)), away(Code::PROTOCOL), "a push");
}

#[test]
fn leaving_in_order() {
  // The server leaves.
  let mut server = open_server();
  let mut client = open_client();
  server.conn.away(at(1), at(31), Code::DONE, &words());
  // What comes behind it is dropped without a word, and its number is over.
  server.hears(at(1), &all(&[OPEN_2, "040201 00"]));
  let (said, left) = server.says_until(at(1));
  assert_eq!(
    (&said, left),
    (&away(Code::DONE), Left::End(Ending::Linger))
  );
  has_ended(&mut server, at(1), Ending::Linger, Code::DONE);

  client.hears(at(1), &said);
  assert_eq!(client.events(), [Event::Away(Code::DONE)]);
  assert_eq!(client.says_until(at(1)), (vec![], Left::Nothing));
  assert_eq!(client.hears_end(at(1)), Then::Never);
  has_ended(&mut client, at(1), Ending::Close, Code::DONE);

  // The client leaves.
  let mut server = open_server();
  let mut client = open_client();
  client.conn.away(at(1), at(31), Code::DONE, &words());
  let said = client.says(at(1));
  assert_eq!(said, away(Code::DONE));
  server.hears(at(1), &said);
  assert_eq!(server.events(), [Event::Away(Code::DONE)]);
  assert_eq!(server.hears_end(at(1)), Then::Never);
  has_ended(&mut server, at(1), Ending::Close, Code::DONE);

  // Both at once.
  let mut server = open_server();
  let mut client = open_client();
  server.conn.away(at(1), at(31), Code::DONE, &words());
  client.conn.away(at(1), at(31), Code::DONE, &words());
  server.hears(at(1), &away(Code::DONE));
  client.hears(at(1), &away(Code::DONE));
  assert_eq!(server.says(at(1)), away(Code::DONE));
  assert_eq!(client.says(at(1)), away(Code::DONE));
  let expected = [Event::Away(Code::DONE), Event::Closed(Code::DONE)];
  assert_eq!(server.events(), expected);
  assert_eq!(client.events(), expected);

  // What waits goes first, and then the octets end. The words of the first one are said.
  let mut server = tight_server();
  server.hears(at(1), &all(&[PING, OPEN_2]));
  let text = Some(&b"bye"[..]);
  server
    .conn
    .away(at(1), at(31), Code::DONE, &AwayWords { text, ..words() });
  server.conn.away(at(1), at(20), Code::DONE, &words());
  let expected = all(&["110007 0000 5203627965", PONG, BUSY_2]);
  let end = Left::End(Ending::Linger);
  assert_eq!(server.says_until(at(1)), (expected, end));

  // Until the earlier of the two times, and what waits then still goes.
  let mut server = tight_server();
  server.hears(at(1), &all(&[PING, OPEN_2]));
  server.conn.away(at(1), at(20), Code::DONE, &words());
  server.conn.away(at(1), at(31), Code::DONE, &words());
  assert_eq!(server.output(at(1), 8).0, hex("1100020000 100008"));
  assert_eq!(server.conn.due(), Some(at(20)));
  server.run(at(20));
  let rest = all(&["0100000000000000", BUSY_2]);
  assert_eq!(server.says_until(at(20)), (rest, end));
  has_ended(&mut server, at(20), Ending::Linger, Code::DONE);

  // There is a last time, 30 s behind it, and neither a later `away` nor a carrier that takes an
  // octet now and then moves it.
  let limits = Limits {
    quiet: at(200),
    ..Limits::SERVER
  };
  let mut server = tight_server_with(ServerOptions {
    limits,
    ..server_options()
  });
  server.hears(at(1), &all(&[PING, OPEN_2]));
  server.conn.away(at(1), at(10), Code::DONE, &words());
  assert_eq!(server.output(at(1), 8).0, hex("1100020000 100008"));
  server.run(at(10));
  server.conn.away(at(15), at(60), Code::DONE, &words());
  server.conn.away(at(15), at(15), Code::DONE, &words());
  assert_eq!(server.output(at(20), 1), (vec![1], Left::More));
  assert_eq!(server.conn.due(), Some(at(40)));
  server.run(at(40) - NANO);
  assert_eq!(server.output(at(40) - NANO, 0).1, Left::More);
  server.run(at(40));
  assert_eq!(server.says_until(at(40)), (hex("00000000000000"), end));
  has_ended(&mut server, at(40), Ending::Linger, Code::DONE);

  // An `OPEN` that had begun before is dropped as well, on every path: with a body that comes whole,
  // or in pieces, or in pieces for which there is no memory.
  let mut body = hex("0804 321d");
  body.extend([b'f'; 29]);
  for (pieces, refuses) in [(33, None), (1, None), (1, Some(4))] {
    let budget = Budget::new(usize::MAX);
    let parts = Refusing::with_tight(budget, refuses, true);
    let mut server =
      Tried::<Server, Refusing>::new(server_options(), PipeKind::Octets, parts).unwrap();
    server.hears(at(0), &hex(CLIENT_FIRST));
    server.conn.accept(at(0), None);
    let _ = server.says(at(0));
    server.hears(at(0), &hex("020221"));
    server.conn.away(at(0), at(60), Code::DONE, &words());
    assert_eq!(server.output(at(0), 0), (vec![], Left::More));
    for piece in body.chunks(pieces) {
      server.hears(at(0), piece);
    }
    // The fourth asking is the one for its body.
    let asked = server.conn.life.own.parts().asked();
    assert_eq!(asked, if pieces == 1 { 4 } else { 3 });
    let expected = (away(Code::DONE), Left::End(Ending::Linger));
    assert_eq!(server.says_until(at(0)), expected);
  }

  // One that was refused before still gets its refusal, though most of it comes behind the `AWAY`:
  // here there was no memory for its body. It says only what is true, that the call has not begun.
  let parts = Refusing::with_tight(Budget::new(usize::MAX), Some(4), true);
  let mut server =
    Tried::<Server, Refusing>::new(server_options(), PipeKind::Octets, parts).unwrap();
  server.hears(at(0), &hex(CLIENT_FIRST));
  server.conn.accept(at(0), None);
  let _ = server.says(at(0));
  server.hears(at(0), &[&hex("020221")[..], &body[..1]].concat());
  server.conn.away(at(0), at(60), Code::DONE, &words());
  server.hears(at(0), &body[1..]);
  let expected = [away(Code::DONE), busy(2)].concat();
  assert_eq!(
    server.says_until(at(0)),
    (expected, Left::End(Ending::Linger))
  );

  // A server that had said yes and could not write a single octet: all of it still goes behind the
  // time to leave. So does what a client has to say.
  let mut server = new_server();
  server.hears(at(0), &hex(CLIENT_FIRST));
  server.conn.accept(at(0), None);
  server.conn.away(at(0), at(3), Code::DONE, &words());
  server.run(at(3));
  let expected = [hex(SERVER_FIRST), away(Code::DONE)].concat();
  assert_eq!(server.says_until(at(3)), (expected, end));

  let mut client = new_client();
  client.hears(at(0), &hex(SERVER_FIRST));
  client.conn.away(at(0), at(3), Code::DONE, &words());
  client.run(at(3));
  let expected = [hex(CLIENT_FIRST), away(Code::DONE)].concat();
  assert_eq!(client.says_until(at(3)), (expected, end));

  // A number that this side has never given to a call.
  for number in ["02", "01", "28"] {
    for tried in [Side::Client, Side::Server] {
      let octets = all(&["110002", number, "00"]);
      let said = match tried {
        Side::Client => {
          let mut client = open_client();
          let _ = client.offer(at(0), &octets);
          client.says(at(0))
        }
        Side::Server => {
          let mut server = open_server();
          let _ = server.offer(at(0), &octets);
          server.says(at(0))
        }
      };
      assert_eq!(said, away(Code::PROTOCOL), "{number}");
    }
  }
}

#[test]
fn an_away_that_cuts() {
  let mut server = tight_server();
  let mut client = open_client();
  server.hears(at(1), &all(&[PING, OPEN_2]));
  server
    .conn
    .away(at(1), at(31), Code::UNAUTHENTICATED, &words());
  // Nothing of what waited goes any more, and nothing is read.
  let end = Left::End(Ending::Linger);
  let said = away(Code::UNAUTHENTICATED);
  assert_eq!(server.says_until(at(1)), (said.clone(), end));
  has_ended(&mut server, at(1), Ending::Linger, Code::UNAUTHENTICATED);

  assert_eq!(client.offer(at(1), &said).then, Then::Never);
  assert_eq!(
    client.events(),
    [
      Event::Away(Code::UNAUTHENTICATED),
      Event::Closed(Code::UNAUTHENTICATED)
    ]
  );
  assert_eq!(client.says_until(at(1)), (vec![], Left::End(Ending::Close)));

  // The other side cuts what this one had left in order: that code is the one that counts.
  let mut server = open_server();
  server.hears(at(1), &hex(PING));
  server.conn.away(at(1), at(31), Code::DONE, &words());
  let _ = server.offer(at(1), &away(Code::INTERNAL));
  assert_eq!(
    server.events(),
    [Event::Away(Code::INTERNAL), Event::Closed(Code::INTERNAL)]
  );
  assert_eq!(server.says_until(at(1)), (vec![], Left::End(Ending::Close)));

  // A frame of which one octet has gone goes to its end, and the `AWAY` stands behind it.
  let mut server = tight_server();
  server.hears(at(1), &all(&[PING, OPEN_2]));
  assert_eq!(server.output(at(1), 1).0, hex(PONG)[..1]);
  let _ = server.offer(at(1), &[0]);
  assert_eq!(
    server.says(at(1)),
    [&hex(PONG)[1..], &away(Code::PROTOCOL)].concat()
  );

  // One that has not begun gives its place to a later one.
  let mut server = open_server();
  let text = Some(&b"bye"[..]);
  server
    .conn
    .away(at(1), at(31), Code::DONE, &AwayWords { text, ..words() });
  server.conn.away(at(1), at(31), Code::INTERNAL, &words());
  assert_eq!(server.says(at(1)), away(Code::INTERNAL));

  // And stands behind one that has.
  let mut server = open_server();
  server.conn.away(at(1), at(31), Code::DONE, &words());
  assert_eq!(server.output(at(1), 1).0, [0x11]);
  server.conn.away(at(1), at(31), Code::INTERNAL, &words());
  let expected = [&away(Code::DONE)[1..], &away(Code::INTERNAL)].concat();
  assert_eq!(server.says(at(1)), expected);
  has_ended(&mut server, at(1), Ending::Linger, Code::INTERNAL);
}

#[test]
fn a_second_away_of_the_peer() {
  // It cuts what the first one let run.
  let mut client = open_client();
  assert_eq!(client.conn.their_away(), None);
  client.hears(at(1), &hex("110007 0000 5203627965"));
  assert_eq!(client.events(), [Event::Away(Code::DONE)]);
  assert_eq!(client.conn.their_away().unwrap().text(), Some("bye"));
  let _ = client.offer(at(2), &hex("110004 0002 1801"));
  assert_eq!(
    client.events(),
    [Event::Away(Code::INTERNAL), Event::Closed(Code::INTERNAL)]
  );
  let theirs = client.conn.their_away().unwrap();
  assert_eq!((theirs.after, theirs.text()), (Some(1), None));

  // It says the number of the first. With another one a call that was taken could be sent again.
  let calls = |client: &mut Tried<Client>| {
    let opened = Number::new(40).unwrap();
    client.conn.life.has_opened(opened);
  };
  for (second, code) in [
    ("2602", Code::PROTOCOL),
    ("2802", Code::PROTOCOL),
    ("0002", Code::PROTOCOL),
    ("2402", Code::INTERNAL),
  ] {
    let mut client = open_client();
    calls(&mut client);
    client.hears(at(1), &hex("110002 2400"));
    let _ = client.offer(at(1), &all(&["110002", second]));
    let _ = client.says(at(1));
    assert_eq!(
      client.events().last(),
      Some(&Event::Closed(code)),
      "{second}"
    );
  }
  // And no number that this side has not given to a call yet.
  for number in ["2a", "27"] {
    let mut client = open_client();
    calls(&mut client);
    let _ = client.offer(at(1), &all(&["110002", number, "00"]));
    assert_eq!(client.says(at(1)), away(Code::PROTOCOL), "{number}");
  }

  // Two that were not asked for are told as the later one.
  let mut client = open_client();
  let _ = client.offer(at(1), &all(&["1100020000", "1100020002"]));
  assert_eq!(
    client.events(),
    [Event::Away(Code::INTERNAL), Event::Closed(Code::INTERNAL)]
  );
}

#[test]
fn an_end_without_away() {
  let mut client = new_client();
  let _ = client.says(at(0));
  assert_eq!(client.hears_end(at(0)), Then::Never);
  has_ended(&mut client, at(0), Ending::Close, Code::CUT);

  let mut server = open_server();
  server.hears(at(0), &hex(PING)[..5]);
  assert_eq!(server.hears_end(at(0)), Then::Never);
  has_ended(&mut server, at(0), Ending::Close, Code::CUT);

  // The carrier is no more, for any reason; a second word of it changes nothing.
  for why in [End::Closed, End::Broken, End::Shutdown] {
    let mut server = open_server();
    server.hears(at(0), &hex(PING));
    assert_eq!(server.conn.end(at(1), why), Ended::Done);
    assert_eq!(server.conn.end(at(1), why), Ended::Done);
    has_ended(&mut server, at(1), Ending::Close, Code::CUT);
  }

  // Whoever had said that it would leave is not cut.
  let mut server = open_server();
  server.conn.away(at(1), at(31), Code::DONE, &words());
  assert_eq!(server.conn.end(at(1), End::Closed), Ended::Done);
  has_ended(&mut server, at(1), Ending::Close, Code::DONE);
}

#[test]
fn messages() {
  let over_messages =
    || Tried::<Server>::new(server_options(), PipeKind::Messages, tight_plain()).unwrap();
  let mut client = Tried::<Client>::new(client_options(), PipeKind::Messages, plain()).unwrap();
  let mut server = over_messages();

  // No four octets. And nothing goes into a place that cannot hold a frame whole.
  assert_eq!(client.output(at(0), 33), (vec![], Left::More));
  let (first, left) = client.output(at(0), 34);
  assert_eq!((&first[..], left), (&hex(CLIENT_FIRST)[4..], Left::Nothing));
  // The carrier may hand over a message in pieces.
  server.hears(at(0), &first[..7]);
  server.hears(at(0), &first[7..]);
  assert_eq!(server.hears_border(at(0)), Then::More);
  server.conn.accept(at(0), None);
  let (first, _) = server.output(at(0), MAX_MESSAGE_LEN);
  assert_eq!(first, hex(SERVER_FIRST)[4..]);
  client.hears(at(0), &first);
  assert_eq!(client.hears_border(at(0)), Then::More);
  // A message without a frame says nothing.
  assert_eq!(client.hears_border(at(0)), Then::More);

  // Frames share a message, and none is cut.
  server.hears(at(1), &all(&[PING, PING, OPEN_2]));
  assert_eq!(server.output(at(1), 21), (hex(PONG), Left::More));
  assert_eq!(server.output(at(1), 0), (vec![], Left::More));
  let (said, left) = server.output(at(1), MAX_MESSAGE_LEN);
  assert_eq!((said, left), (all(&[PONG, BUSY_2]), Left::Nothing));

  // One message is never longer than it may be, whatever room there is. Here a long `HELLO`, a long
  // `AWAY` and many refusals wait together.
  const LONG: &[u8] = &[b'x'; 10_000];
  let options = ServerOptions {
    flavors: &[b"groto/1", LONG],
    ..server_options()
  };
  let mut server = Tried::<Server>::new(options, PipeKind::Messages, plain()).unwrap();
  server.hears(at(0), &hex(CLIENT_FIRST)[4..]);
  assert_eq!(server.hears_border(at(0)), Then::More);
  let opens: Vec<u8> = (1..=1_000).flat_map(|n| open(2 * n)).collect();
  server.hears(at(0), &opens);
  server.conn.accept(at(0), None);
  let text = Some(&[b'x'; 16_000][..]);
  server
    .conn
    .away(at(0), at(30), Code::DONE, &AwayWords { text, ..words() });
  let mut kinds = vec![];
  let mut left = Left::More;
  while left == Left::More {
    let (message, then) = server.output(at(0), 100_000);
    let frames = Messages::read(&message).unwrap();
    kinds.push(
      frames
        .map(|frame| frame.unwrap().0.kind())
        .collect::<Vec<Kind>>(),
    );
    left = then;
  }
  assert_eq!(left, Left::End(Ending::Linger));
  assert_eq!(kinds.len(), 2);
  assert_eq!(kinds[0][..3], [Kind::Hello, Kind::Away, Kind::Fail]);
  let kinds = kinds.concat();
  assert_eq!(kinds.len(), 1_002);
  assert!(kinds[2..].iter().all(|kind| *kind == Kind::Fail));

  // A border inside a frame, in its head and in its body.
  for cut in [1, 2, 3, 10] {
    let mut server = over_messages();
    server.hears(at(0), &hex(CLIENT_FIRST)[4..][..cut]);
    assert_eq!(server.hears_border(at(0)), Then::Never);
    assert_eq!(server.says(at(0)), away(Code::PROTOCOL));
  }
  // Behind the head of a frame that has to wait.
  let mut server = over_messages();
  server.hears(at(0), &hex(CLIENT_FIRST)[4..]);
  let pings: Vec<u8> = (0..17).flat_map(|_| hex(PING)).collect();
  assert_eq!(server.offer(at(0), &pings[..179]).then, Then::NotYet);
  assert_eq!(server.hears_border(at(0)), Then::Never);

  // A message that is too long, however it is handed over: what fits is read before.
  let piece = {
    let mut octets = hex("920080 8001");
    octets.resize(5 + MAX_BODY as usize, 0);
    octets
  };
  for pieces in [1, 7, 40_000] {
    let mut server = over_messages();
    server.hears(at(0), &hex(CLIENT_FIRST)[4..]);
    server.conn.accept(at(0), None);
    let _ = server.says(at(0));
    let message: Vec<u8> = [&piece[..], &piece[..]].concat();
    assert!(message.len() > MAX_MESSAGE_LEN);
    let mut then = Then::More;
    for part in message.chunks(message.len().div_ceil(pieces)) {
      then = server.offer(at(0), part).then;
    }
    assert_eq!(then, Then::Never);
    assert_eq!(server.says(at(0)), away(Code::PROTOCOL));
    assert_eq!(server.conn.life.patience_left(), MOST_USELESS - 2);
  }

  // Of octets without borders a border says nothing.
  let mut server = new_server();
  server.hears(at(0), &hex(CLIENT_FIRST)[..7]);
  assert_eq!(server.hears_border(at(0)), Then::More);
  server.hears(at(0), &hex(CLIENT_FIRST)[7..]);
  assert_eq!(server.events(), [Event::Hello]);
}

/// A handshake, forty calls that are refused, and a farewell with a text, all of it in pieces.
/// Gives how often memory was asked for, what the server has said, and its events.
fn with_a_refusal(refuses: Option<usize>, budget: &Budget) -> (usize, Vec<u8>, Vec<Event>) {
  // The head of the first call is long, and has to be gathered.
  let mut octets = all(&[CLIENT_FIRST, "020230 0804 3228"]);
  octets.extend([b'x'; 40]);
  octets.extend(hex("820401 00"));
  octets.extend((2..=40).flat_map(|n| open(2 * n)));

  let parts = Refusing::with_tight(budget.clone(), refuses, true);
  let Ok(mut server) = Tried::<Server, Refusing>::new(server_options(), PipeKind::Octets, parts)
  else {
    return (1, vec![], vec![]);
  };
  let mut events = vec![];
  let mut said = vec![];
  let mut rest = &octets[..];
  while !rest.is_empty() {
    let took = server.offer(at(0), &rest[..rest.len().min(20)]);
    rest = &rest[took.octets..];
    for event in server.events() {
      if event == Event::Hello {
        server.conn.accept(at(0), None);
      }
      events.push(event);
    }
    match took.then {
      Then::More => {}
      Then::NotYet => said.extend(server.output(at(0), 60).0),
      Then::Never => break,
    }
  }
  let text = Some(&[b'x'; 100][..]);
  server
    .conn
    .away(at(0), at(0), Code::DONE, &AwayWords { text, ..words() });
  let end = loop {
    let (octets, left) = server.output(at(0), 7);
    said.extend(octets);
    if let Left::End(end) = left {
      break end;
    }
  };
  assert_eq!(end, Ending::Linger);
  events.extend(server.events());
  (server.conn.life.own.parts().asked(), said, events)
}

#[test]
fn every_asking_refused() {
  /// `octets` without `part`, which has to stand in it once.
  fn without(octets: &[u8], part: &[u8]) -> Option<Vec<u8>> {
    let place = octets
      .windows(part.len())
      .position(|window| window == part)?;
    Some([&octets[..place], &octets[place + part.len()..]].concat())
  }

  let budget = Budget::new(usize::MAX);
  let mut farewell = hex("110068 0000 5264");
  farewell.extend([b'x'; 100]);
  let mut answers = hex(SERVER_FIRST);
  answers.extend((1..=40).flat_map(|n| busy(2 * n)));
  let busy = all(&["00677270 110002000b"]);
  let in_order = [Event::Hello, Event::Closed(Code::DONE)];

  let (askings, said, events) = with_a_refusal(None, &budget);
  assert_eq!(without(&said, &farewell).as_ref(), Some(&answers));
  assert_eq!(events, in_order);
  assert_eq!(budget.taken(), 0);

  let mut ends = vec![];
  for refuses in 1..=askings {
    let (_, said, events) = with_a_refusal(Some(refuses), &budget);
    assert_eq!(budget.taken(), 0, "asking {refuses}");
    let end = if said.is_empty() {
      "there is no connection"
    } else if said == busy && events == [Event::Closed(Code::BUSY)] {
      "the peer's HELLO has no place"
    } else if without(&said, &farewell).as_ref() == Some(&answers) && events == in_order {
      "a call is refused anyway, or read later"
    } else if without(&said, &away(Code::DONE)).as_ref() == Some(&answers) && events == in_order {
      "the farewell has no words"
    } else {
      panic!("asking {refuses}: {said:02x?}, {events:?}");
    };
    ends.push(end);
  }
  // The place for the `HELLO` of this side, and the first step of the row of refusals; the peer's
  // `HELLO`; the long head, and three more steps; and the words.
  assert_eq!(
    ends,
    [
      "there is no connection",
      "there is no connection",
      "the peer's HELLO has no place",
      "a call is refused anyway, or read later",
      "a call is refused anyway, or read later",
      "a call is refused anyway, or read later",
      "a call is refused anyway, or read later",
      "the farewell has no words",
    ]
  );
}

#[test]
fn no_memory_for_the_words_of_the_peer() {
  let budget = Budget::new(usize::MAX);
  let mut away = hex("110068 0008 5264");
  away.extend([b'x'; 100]);
  // Whole, and in pieces: the copy of it is refused, or the place where it is gathered.
  for pieces in [away.len(), 3] {
    let first = {
      let mut client = Tried::<Client, Refusing>::new(
        client_options(),
        PipeKind::Octets,
        Refusing::new(budget.clone(), None),
      )
      .unwrap();
      let _ = client.says(at(0));
      client.hears(at(0), &hex(SERVER_FIRST));
      client.conn.life.own.parts().asked()
    };
    let mut client = Tried::<Client, Refusing>::new(
      client_options(),
      PipeKind::Octets,
      Refusing::new(budget.clone(), Some(first + 1)),
    )
    .unwrap();
    let _ = client.says(at(0));
    client.hears(at(0), &hex(SERVER_FIRST));
    for piece in away.chunks(pieces) {
      let _ = client.offer(at(0), piece);
    }
    // The two numbers count all the same.
    assert_eq!(client.conn.their_away(), Some(words()));
    assert_eq!(
      client.events(),
      [
        Event::Hello,
        Event::Away(Code::UNAUTHENTICATED),
        Event::Closed(Code::UNAUTHENTICATED)
      ]
    );
    drop(client);
    assert_eq!(budget.taken(), 0);
  }
}

#[test]
fn it_can_be_dropped_at_any_step() {
  let budget = Budget::new(usize::MAX);
  let octets = all(&[CLIENT_FIRST, PING, OPEN_2, "02042f 0804"]);
  for cut in 0..=octets.len() {
    let mut server = Tried::<Server>::new(
      server_options(),
      PipeKind::Octets,
      Plain::new(budget.clone()),
    )
    .unwrap();
    let _ = server.offer(at(0), &octets[..cut]);
    server.conn.accept(at(0), None);
    let _ = server.output(at(0), cut);
    drop(server);
    assert_eq!(budget.taken(), 0);
  }
}

#[test]
fn options_print_no_credentials() {
  let options = ClientOptions {
    who: Some(&[201, 202, 203]),
    ..client_options()
  };
  let text = std::format!("{options:?}");
  assert!(text.contains("who: Some("), "{text}");
  assert!(!text.contains("201") && !text.contains("203"), "{text}");
}

#[cfg(feature = "std")]
#[test]
fn the_clock_of_the_standard_library() {
  let now = std::time::Instant::now();
  let parts = Plain::<std::time::Instant>::new(Budget::new(usize::MAX));
  let server = Connection::<Server, _, _>::on_pipe(server_options(), PipeKind::Octets, parts, now);
  assert_eq!(server.unwrap().due(), Some(now + at(5)));
}

#[test]
fn a_connection_can_go_to_another_thread() {
  fn is_send<T: Send>() {}
  is_send::<Connection<Server>>();
  is_send::<Connection<Client>>();
}
