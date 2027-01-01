//! Each test holds one rule at its edge, by the shortest order of events that could break it.

use core::{
  sync::atomic::{AtomicUsize, Ordering},
  time::Duration,
};
use std::{sync::Arc, vec, vec::Vec};

use crate::{
  Budget, Call, Client, ClientOptions, Connection, End, Ended, Ending, Event, Fair, Left, Limits,
  Memory, NoMemory, Parts, PipeKind, Plain, Refused, Sender, Server, ServerOptions, Taken, Then,
  Turns, When,
  connection::owed::MOST_USELESS,
  frame::Number,
  record::{AwayWords, Code, Failure},
};

use super::{
  BUSY_2, CLIENT_FIRST, NANO, Refusing, SERVER_FIRST, Tried, at,
  calls::{bytes, mutation_head, parse_frames, query_head, sub_head},
  client_options, hex,
  life::{away, busy, open, varint},
  open_client, open_server, open_server_with, plain, server_options, tight_server,
};

const OPEN: u8 = 2;
const ITEM_PIECE: u8 = 3;
const ITEM: u8 = 4;
const ITEM_LAST: u8 = 5;
const END: u8 = 6;
const FAIL: u8 = 7;
const STOP: u8 = 8;
const ROOM: u8 = 9;
const TOPIC: u8 = 0x0c;

/// More than there are frames without a use that a peer may send at once.
const MANY: u64 = MOST_USELESS as u64 + 76;

pub(super) fn frame(kind: u8, call: u64, body: &[u8]) -> Vec<u8> {
  let mut octets = vec![kind];
  octets.extend(varint(call));
  octets.extend(varint(body.len() as u64));
  octets.extend(body);
  octets
}

fn failure(call: u64, failure: &Failure<'_>) -> Vec<u8> {
  let mut body = vec![0; failure.encoded_len()];
  let len = failure.write(&mut body).unwrap();
  frame(FAIL, call, &body[..len])
}

/// An open client of which the memory can refuse.
fn refusing_client(budget: &Budget) -> Tried<Client, Refusing> {
  let parts = Refusing::new(budget.clone(), None);
  let mut client = Tried::new(client_options(), PipeKind::Octets, parts).unwrap();
  let _ = client.says(at(0));
  client.hears(at(0), &hex(SERVER_FIRST));
  let _ = client.events();
  client
}

/// An open server with parts of its own.
fn server_of<P: Parts<Instant = Duration>>(parts: P) -> Tried<Server, P> {
  server_with(server_options(), parts)
}

fn server_with<P: Parts<Instant = Duration>>(options: ServerOptions, parts: P) -> Tried<Server, P> {
  let mut server = Tried::new(options, PipeKind::Octets, parts).unwrap();
  server.hears(at(0), &hex(CLIENT_FIRST));
  let _ = server.events();
  server.conn.accept(at(0), None);
  let _ = server.says(at(0));
  server
}

fn refusing_server(budget: &Budget) -> Tried<Server, Refusing> {
  server_of(Refusing::new(budget.clone(), None))
}

/// The call that a server has just heard of.
pub(super) fn opened<P: Parts<Instant = Duration>>(server: &mut Tried<Server, P>) -> Call {
  let opened = server.events().into_iter().find_map(|event| match event {
    Event::Opened(call) => Some(call),
    _ => None,
  });
  opened.unwrap()
}

/// A call at a server whose handler runs. `is_whole`: all of its request has come.
fn begun<P: Parts<Instant = Duration>>(
  server: &mut Tried<Server, P>,
  number: u64,
  is_whole: bool,
) -> Call {
  let kind = if is_whole { ITEM_LAST } else { ITEM };
  server.hears(at(0), &[open(number), frame(kind, number, b"ask")].concat());
  let call = opened(server);
  assert!(server.conn.begin(call));
  call
}

#[test]
fn a_verb_that_was_refused_goes_through_when_there_is_memory() {
  let request = bytes(&[7; 40]);
  let head = query_head(1, None);
  for refused in 1.. {
    let mut client = refusing_client(&Budget::new(usize::MAX));
    client.conn.life.own.parts().refuse_in(refused);
    let Err(back) = client.conn.open(at(0), &head, request.clone(), false) else {
      assert!(refused > 3, "{refused}");
      break;
    };
    assert_eq!(
      (back.why, back.octets),
      (Refused::NoMemory, request.clone())
    );
    client.conn.check().unwrap();
    let again = client.conn.open(at(0), &head, request.clone(), false);
    assert!(again.is_ok(), "asking {refused}");
    client.conn.check().unwrap();
  }

  // The first items of an answer: one goes, and the others wait behind it.
  for refused in 1.. {
    let mut server = refusing_server(&Budget::new(usize::MAX));
    let call = begun(&mut server, 2, true);
    server.conn.life.own.parts().refuse_in(refused);
    let mut was_refused = false;
    for _ in 0..3 {
      let item = bytes(&[7; 40]);
      if let Err(back) = server.conn.give(call, item, false) {
        was_refused = true;
        assert_eq!(back.why, Refused::NoMemory);
        server.conn.check().unwrap();
        let again = server.conn.give(call, back.octets, false);
        assert!(again.is_ok(), "asking {refused}");
      }
      server.conn.check().unwrap();
    }
    if !was_refused {
      assert!(refused > 2, "{refused}");
      break;
    }
  }
}

#[test]
fn a_stop_for_a_call_that_is_over_is_free_once() {
  let left = |conn: &Connection<Client>| conn.life.patience_left();

  // The caller gives each call up, and the word that it has sent enough was on its way.
  let mut client = open_client();
  for n in 1..=MANY {
    let request = bytes(b"ask");
    let head = query_head(1, None);
    let call = client.conn.open(at(0), &head, request, false).unwrap();
    let _ = client.says(at(0));
    client.conn.stop(call, Code::DONE);
    assert_eq!(client.says(at(0)), frame(STOP, 2 * n, &[0]));
    client.hears(at(0), &frame(STOP, 2 * n, &[0]));
  }
  assert_eq!(left(&client.conn), MOST_USELESS);
  client.hears(at(0), &frame(STOP, 2, &[0]));
  assert_eq!(left(&client.conn), MOST_USELESS - 1);

  // A server without a place refuses calls that their caller gives up at once.
  let mut server = tight_server();
  for n in 1..=MANY {
    server.hears(at(0), &[open(2 * n), frame(STOP, 2 * n, &[0])].concat());
    assert_eq!(server.says(at(0)), busy(2 * n));
  }
  assert_eq!(server.conn.life.patience_left(), MOST_USELESS);
  server.hears(at(0), &frame(STOP, 2, &[0]));
  assert_eq!(server.conn.life.patience_left(), MOST_USELESS - 1);
}

#[test]
fn stop_lets_go_of_a_call_that_is_over() {
  let asked = |last: bool| {
    let mut client = open_client();
    let head = query_head(1, Some(5_000));
    let call = client.conn.open(at(0), &head, bytes(b"ask"), last).unwrap();
    let _ = client.says(at(0));
    (client, call)
  };
  let places = |client: &Tried<Client>| client.conn.life.table.active_count();

  // Its time was over, and the peer is told that and nothing else, before and behind `take`.
  for takes in [false, true] {
    let (mut client, call) = asked(true);
    client.run(at(5));
    if takes {
      let taken = client.conn.take(call);
      assert!(matches!(taken, Taken::Failed(failed) if failed.code() == Code::TIME));
    }
    client.conn.stop(call, Code::DONE);
    client.conn.check().unwrap();
    assert_eq!(client.says(at(5)), frame(STOP, 2, &[0x0f]), "{takes}");
    assert_eq!(places(&client), 0);
    assert_eq!(client.events(), []);
  }

  // All of the answer was there. Nothing is owed any more.
  let (mut client, call) = asked(true);
  client.hears(at(0), &frame(ITEM_LAST, 2, b"answer"));
  client.conn.stop(call, Code::DONE);
  client.conn.check().unwrap();
  assert_eq!(client.says_until(at(0)), (vec![], Left::Nothing));
  assert_eq!(
    (places(&client), client.conn.take(call)),
    (0, Taken::Nothing)
  );

  // Behind the end of the connection.
  let (mut client, call) = asked(false);
  assert_eq!(client.hears_end(at(0)), Then::Never);
  client.conn.stop(call, Code::DONE);
  client.conn.check().unwrap();
  assert_eq!(places(&client), 0);
}

#[test]
fn a_verb_without_a_time_starts_no_clock() {
  let limits = Limits {
    quiet: at(200),
    stuck: at(30),
    ..Limits::CLIENT
  };
  let options = ClientOptions {
    limits,
    ..client_options()
  };
  let mut client = Tried::<Client>::new(options, PipeKind::Octets, plain()).unwrap();
  let _ = client.says(at(0));
  client.hears(at(0), &hex(SERVER_FIRST));
  let head = query_head(1, None);
  let call = client
    .conn
    .open(at(0), &head, bytes(b"ask"), false)
    .unwrap();
  let _ = client.says(at(0));

  // A hundred seconds later the program has an item, and only then the carrier is asked.
  client.conn.give(call, bytes(b"more"), false).unwrap();
  assert_eq!(client.conn.due(), Some(at(200)));
  client.run(at(100));
  assert_eq!(client.output(at(100), 0), (vec![], Left::More));
  assert_eq!(client.conn.due(), Some(at(130)));
  client.run(at(130) - NANO);
  assert_eq!(client.output(at(130) - NANO, 0).1, Left::More);
  client.run(at(130));
  assert_eq!(client.output(at(130), 0).1, Left::End(Ending::Abort));
}

#[test]
fn a_failure_keeps_its_code_without_memory() {
  let words = Failure {
    not_begun: true,
    after: Some(200),
    text: Some(&[b'x'; 60]),
    ..Failure::new(Code::BUSY)
  };
  let refused = failure(2, &words);
  let mut denied = Failure::new(Code::NO_RIGHT);
  denied.text = Some(&[b'x'; 60]);
  let denied = failure(2, &denied);

  for pieces in [usize::MAX, 1, 7, 40] {
    for (octets, code, not_begun) in [
      (&refused, Code::BUSY, true),
      (&denied, Code::NO_RIGHT, false),
    ] {
      let budget = Budget::new(usize::MAX);
      let mut client = refusing_client(&budget);
      let head = mutation_head(1, None);
      let call = client.conn.open(at(0), &head, bytes(b"ask"), true).unwrap();
      let _ = client.says(at(0));
      client.conn.life.own.parts().refuse_next();
      for piece in octets.chunks(pieces.min(octets.len())) {
        client.hears(at(0), piece);
      }
      assert_eq!(client.events(), [Event::Something(call)]);
      let Taken::Failed(failed) = client.conn.take(call) else {
        panic!("it has failed");
      };
      assert_eq!((failed.code(), failed.not_begun()), (code, not_begun));
      assert_eq!(failed.failure().text(), None);
      assert_eq!(failed.may_go_again(false), not_begun);
      drop(client);
      assert_eq!(budget.taken(), 0);
    }
  }
}

#[test]
fn a_call_is_taken_wherever_its_octets_are_cut() {
  let mut body = hex("0804 32f02e");
  body.extend([b'f'; 6_000]);
  let octets = frame(OPEN, 4, &body);
  for pieces in [octets.len(), 3_000, 7] {
    let mut budget = Budget::new(200_000);
    let mut server = server_of(Plain::<Duration>::new(budget.clone()));
    let call = begun(&mut server, 2, true);
    server.conn.finish(call);
    server.conn.over(call);
    let _ = server.says(at(0));
    let _ = server.events();

    // Nine tenths are not out yet. Half of this head would do it.
    let life = &server.conn.life;
    let kept = life.table.kept() + life.refusals.asked();
    let tight = kept + (200_000 - kept) * 9 / 10;
    budget.take(tight - 3_000 - budget.taken()).unwrap();
    for piece in octets.chunks(pieces) {
      server.hears(at(0), piece);
    }
    assert!(
      matches!(server.events()[..], [Event::Opened(_)]),
      "{pieces}"
    );
  }
}

#[test]
fn an_item_costs_the_same_wherever_its_octets_are_cut() {
  let octets = [
    frame(ITEM_PIECE, 2, &[1; 1_024]),
    frame(ITEM_LAST, 2, &[2; 2_048]),
  ]
  .concat();
  let second = octets.len() - 2_048;
  for cut in [octets.len(), second, second + 1, second + 1_000, 1] {
    let mut budget = Budget::new(100_000);
    let mut server = server_of(Plain::<Duration>::new(budget.clone()));
    server.hears(at(0), &open(2));
    let call = opened(&mut server);
    budget.take(100_000 - 3_500 - budget.taken()).unwrap();
    server.hears(at(0), &octets[..cut]);
    server.hears(at(0), &octets[cut..]);
    assert_eq!(server.events(), [Event::Something(call)], "{cut}");
    let item = [&[1; 1_024][..], &[2; 2_048]].concat();
    assert_eq!(server.conn.take(call), Taken::Item(bytes(&item)));
  }
}

#[test]
fn refusals_and_the_ends_of_calls_take_turns() {
  let not_found = Failure::new(Code::NOT_FOUND);
  let without_time = |number: u64| frame(OPEN, number, &hex("0804 1000"));
  let numbers = |said: &[u8]| -> Vec<u64> {
    let frames = parse_frames(said).into_iter();
    frames.map(|(_, number, _)| number).collect()
  };

  // However many calls come without time, the end of one that ran is said.
  let mut server = open_server();
  let call = begun(&mut server, 2, true);
  server.conn.fail(call, &not_found, When::Now);
  server.conn.over(call);
  let mut said = vec![];
  for n in 1..=10 {
    // Two more come for each one that goes.
    let opens = [without_time(4 * n), without_time(4 * n + 2)];
    server.hears(at(0), &opens.concat());
    said.extend(server.output(at(0), 8).0);
  }
  said.extend(server.says(at(0)));
  assert_eq!(numbers(&said)[..4], [4, 2, 6, 8]);

  // And however many calls end, one that is refused hears it.
  let mut server = open_server();
  let calls: Vec<Call> = (1..=6).map(|n| begun(&mut server, 2 * n, true)).collect();
  for call in calls {
    server.conn.fail(call, &not_found, When::Now);
    server.conn.over(call);
  }
  for n in 7..=9 {
    server.hears(at(0), &without_time(2 * n));
  }
  let said = server.says(at(0));
  assert_eq!(numbers(&said), [14, 2, 16, 4, 18, 6, 8, 10, 12]);
}

#[test]
fn an_answer_is_never_taken_back() {
  let asks = || {
    let mut client = open_client();
    let head = mutation_head(1, None);
    let call = client
      .conn
      .open(at(0), &head, bytes(b"ask"), false)
      .unwrap();
    let _ = client.says(at(0));
    (client, call)
  };
  let not_begun = Failure {
    not_begun: true,
    ..Failure::new(Code::BUSY)
  };
  let taken = [
    ("a piece", frame(ITEM_PIECE, 2, &[1; 1_024])),
    ("an item", frame(ITEM, 2, b"a")),
    ("the last item", frame(ITEM_LAST, 2, b"a")),
    ("an end", frame(END, 2, &[])),
    ("a stop", frame(STOP, 2, &[0])),
    ("room", frame(ROOM, 2, &hex("808008"))),
    ("a failure", failure(2, &Failure::new(Code::NOT_FOUND))),
  ];

  // `AWAY` says that no call above 0 was taken.
  for (what, octets) in &taken {
    let (mut client, _) = asks();
    client.hears(at(0), octets);
    let _ = client.offer(at(0), &hex("110002 0000"));
    assert_eq!(client.says(at(0)), away(Code::PROTOCOL), "{what}");
  }
  // It may say so of one that was refused, and of one of which nothing was heard.
  let (mut client, call) = asks();
  client.hears(at(0), &failure(2, &not_begun));
  client.hears(at(0), &hex("110002 0000"));
  assert!(matches!(client.conn.take(call), Taken::Failed(_)));
  assert_eq!(client.events().last(), Some(&Event::Away(Code::DONE)));

  // No handler had begun what has given an item.
  for (what, octets) in &taken[..2] {
    let (mut client, _) = asks();
    client.hears(at(0), octets);
    let _ = client.offer(at(0), &failure(2, &not_begun));
    assert_eq!(client.says(at(0)), away(Code::PROTOCOL), "{what}");
  }
  // One that gave room, or had enough of the request, may still not have begun.
  for (what, octets) in &taken[4..6] {
    let (mut client, call) = asks();
    client.hears(at(0), octets);
    client.hears(at(0), &failure(2, &not_begun));
    let taken = client.conn.take(call);
    assert!(
      matches!(taken, Taken::Failed(failed) if failed.not_begun()),
      "{what}"
    );
  }
}

#[test]
fn a_connection_without_calls_takes_calls_again() {
  let answers = |server: &mut Tried<Server>, number: u64| {
    server.hears(
      at(0),
      &[open(number), frame(ITEM_LAST, number, b"ask")].concat(),
    );
    let events = server.events();
    let [Event::Opened(call), Event::Something(_)] = events[..] else {
      return false;
    };
    assert!(server.conn.begin(call));
    server.conn.give(call, bytes(b"answer"), true).unwrap();
    server.conn.over(call);
    let _ = server.says(at(0));
    true
  };

  // What one call leaves behind is what its tables have grown to.
  let budget = Budget::new(usize::MAX);
  let mut server = server_of(Plain::<Duration>::new(budget.clone()));
  assert!(answers(&mut server, 2));
  let stays = budget.taken();

  let budget = Budget::new(stays + stays / 20);
  let mut server = server_of(Plain::<Duration>::new(budget.clone()));
  for n in 1..=3 {
    assert!(answers(&mut server, 2 * n), "call {n}");
  }
  assert!(budget.is_tight(0));
}

/// The seats in the turns stay as well, and they are many behind a burst.
#[test]
fn a_connection_takes_calls_again_behind_a_burst() {
  let ask = |number| [open(number), frame(ITEM_LAST, number, b"")].concat();
  for limit in (20_000..200_000).step_by(500) {
    let budget = Budget::new(limit);
    let mut server = server_of(Plain::<Duration>::new(budget.clone()));
    let mut calls = vec![];
    // What is not taken is offered again.
    let mut waits = vec![];
    for n in 1..=256 {
      waits.extend(ask(2 * n));
      let took = server.offer(at(0), &waits);
      waits.drain(..took.octets);
      calls.extend(server.events().into_iter().find_map(|event| match event {
        Event::Opened(call) => Some(call),
        _ => None,
      }));
    }
    for call in &calls {
      // Without memory for its answer it ends all the same.
      let _ = server.conn.give(*call, bytes(b"answer"), true);
      server.conn.finish(*call);
    }
    while !server.says(at(0)).is_empty() {
      let took = server.offer(at(0), &waits);
      waits.drain(..took.octets);
      for event in server.events() {
        if let Event::Opened(call) = event {
          server.conn.finish(call);
        }
      }
    }
    assert_eq!(waits, []);
    assert_eq!(server.conn.life.table.open_count(), 0, "{limit}");

    // Nothing is out but what stays, and that alone never keeps a call away. It may leave next to
    // nothing for one, though.
    assert!(
      !server.conn.life.is_tight(),
      "{limit}, of which {} are out",
      budget.taken()
    );
    if limit - budget.taken() < 1_000 {
      continue;
    }
    server.hears(at(0), &ask(600));
    let events = server.events();
    assert!(
      matches!(events[..], [Event::Opened(_), ..]),
      "{limit}, of which {} are out: {events:?}",
      budget.taken()
    );
  }
}

#[test]
fn a_table_has_room_for_as_many_calls_as_there_once_were() {
  // Six stay, and beside them come as many others as there is time for, one or two at once.
  let mut server = open_server();
  for n in 1..=6 {
    let _ = begun(&mut server, 2 * n, true);
  }
  let mut short = begun(&mut server, 14, true);
  let mut kept = None;
  for n in 8..=100 {
    let next = begun(&mut server, 2 * n, true);
    let tables = server.conn.life.table.kept();
    assert_eq!(*kept.get_or_insert(tables), tables, "call {n}");
    server.conn.finish(short);
    server.conn.over(short);
    let _ = server.says(at(0));
    server.conn.check().unwrap();
    short = next;
  }
}

#[test]
fn nothing_of_an_item_comes_behind_over() {
  let mut server = open_server();
  let call = begun(&mut server, 2, false);
  assert_eq!(server.conn.take(call), Taken::Item(bytes(b"ask")));
  server.hears(at(0), &frame(ITEM_PIECE, 2, &[1; 1_024]));

  // The end of the answer waits for the carrier, so the call is open.
  server.conn.finish(call);
  server.conn.over(call);
  server.conn.check().unwrap();
  for octets in [
    frame(ITEM, 2, b"the rest of it"),
    frame(ITEM, 2, &[2; 9_000]),
    frame(ITEM_LAST, 2, &[3; 9_000]),
  ] {
    server.hears(at(0), &octets);
    assert_eq!(server.conn.take(call), Taken::Nothing);
  }
  assert_eq!(server.events(), []);
  assert_eq!(
    server.says(at(0)),
    [frame(STOP, 2, &[0]), frame(END, 2, &[])].concat()
  );
}

#[test]
fn a_frame_that_had_begun_gives_its_memory_back() {
  // An answer, and the words of a failure, of which one octet has gone.
  for is_item in [true, false] {
    let budget = Budget::new(usize::MAX);
    let mut server = server_of(Plain::<Duration>::new(budget.clone()));
    // Behind one call the tables and the turns have what they need.
    let call = begun(&mut server, 2, true);
    server.conn.give(call, bytes(b"answer"), true).unwrap();
    server.conn.over(call);
    let _ = server.says(at(0));
    let call = begun(&mut server, 4, true);
    let _ = server.conn.take(call);
    let before = budget.taken();
    if is_item {
      let mut memory = budget.clone();
      let mut growing = memory.begin(10_000, 10_000).unwrap();
      memory.add(&mut growing, &[7; 10_000]).unwrap();
      let item = memory.whole(growing).unwrap();
      server.conn.give(call, item, true).unwrap();
    } else {
      let words = Failure {
        text: Some(&[b'x'; 10_000]),
        ..Failure::new(Code::NOT_FOUND)
      };
      server.conn.fail(call, &words, When::Now);
    }
    assert!(budget.taken() >= before + 10_000);
    assert_eq!(server.output(at(0), 1).0.len(), 1);

    assert_eq!(server.conn.end(at(0), End::Broken), Ended::Later);
    server.conn.check().unwrap();
    assert!(budget.taken() <= before, "{is_item}");
    assert_eq!(server.output(at(0), 64), (vec![], Left::End(Ending::Close)));
  }
}

#[test]
fn a_request_that_is_broken_off_has_an_end() {
  let words = Failure::new(Code::NOT_FOUND);
  type Ends<'a> = &'a dyn Fn(&mut Tried<Server>, Call);
  let ends: [(&str, Code, Ends<'_>); 4] = [
    ("the last item", Code::DONE, &|server, call| {
      server.conn.give(call, bytes(b"a"), true).unwrap();
    }),
    ("an end", Code::DONE, &|server, call| {
      server.conn.finish(call);
    }),
    (
      "a failure behind what waits",
      Code::NOT_FOUND,
      &|server, call| server.conn.fail(call, &words, When::Behind),
    ),
    ("a failure at once", Code::NOT_FOUND, &|server, call| {
      server.conn.fail(call, &words, When::Now);
    }),
  ];
  for (what, code, end) in ends {
    for waits in [false, true] {
      let mut server = open_server();
      let call = begun(&mut server, 2, false);
      if !waits {
        assert_eq!(server.conn.take(call), Taken::Item(bytes(b"ask")));
        assert_eq!(server.conn.take(call), Taken::Nothing);
      }
      end(&mut server, call);
      let _ = server.says(at(0));
      server.conn.check().unwrap();
      if waits {
        // What had come is there, and the program knew it.
        assert_eq!(server.conn.take(call), Taken::Item(bytes(b"ask")));
      } else {
        assert_eq!(server.events(), [Event::Something(call)], "{what}");
      }
      assert_eq!(server.conn.take(call), Taken::Cut(code), "{what}");
      assert_eq!(server.conn.take(call), Taken::Nothing);
      server.conn.over(call);
      server.conn.check().unwrap();
      assert_eq!(server.conn.life.table.active_count(), 0);
    }
  }
}

/// Turns of a program that forgets nobody: each that has ever been there is named in turn, whether it
/// can go or not. Or nobody is.
struct Named {
  row: Vec<Sender>,
  holds: bool,
}

struct OwnTurns {
  memory: Budget,
  turns: Named,
}

impl Turns for Named {
  fn enter(&mut self, sender: Sender) -> Result<(), NoMemory> {
    if !self.row.contains(&sender) {
      self.row.push(sender);
    }
    Ok(())
  }

  fn leave(&mut self, _: Sender) {}

  fn next(&mut self, _: &mut dyn FnMut(Sender) -> bool) -> Option<Sender> {
    if self.holds || self.row.is_empty() {
      return None;
    }
    self.row.rotate_left(1);
    self.row.last().copied()
  }
}

impl Parts for OwnTurns {
  type Instant = Duration;
  type Memory = Budget;
  type Turns = Named;

  fn memory(&mut self) -> &mut Budget {
    &mut self.memory
  }

  fn turns(&mut self) -> &mut Named {
    &mut self.turns
  }
}

#[test]
fn turns_that_name_who_cannot_go() {
  let limits = Limits {
    quiet: at(200),
    ..Limits::SERVER
  };
  let options = ServerOptions {
    limits,
    ..server_options()
  };
  let server = |holds: bool| {
    let turns = Named { row: vec![], holds };
    let memory = Budget::new(usize::MAX);
    let mut server = server_with(options, OwnTurns { memory, turns });
    let first = begun(&mut server, 2, true);
    let second = begun(&mut server, 4, true);
    let _ = server.events();
    (server, first, second)
  };

  // The client of these tests takes 262,144 octets of one call. So the first one has no room any more,
  // and it is passed over.
  let (mut passes, first, second) = server(false);
  for _ in 0..2 {
    let item = bytes(&[1; 200_000]);
    passes.conn.give(first, item, false).unwrap();
  }
  let _ = passes.says(at(0));
  for last in [false, true] {
    passes.conn.give(second, bytes(b"small"), last).unwrap();
  }
  let small = [frame(ITEM, 4, b"small"), frame(ITEM_LAST, 4, b"small")].concat();
  assert_eq!(passes.says_until(at(0)), (small, Left::Nothing));

  // Nobody is named though one could go. Nothing waits for the carrier, and no clock of it runs.
  let (mut holds, first, _) = server(true);
  holds.conn.give(first, bytes(b"item"), true).unwrap();
  let due = holds.conn.due();
  for now in [at(0), at(1)] {
    assert_eq!(holds.output(now, 32_768), (vec![], Left::Nothing));
    assert_eq!(holds.conn.due(), due);
  }
  holds.conn.life.own.turns().holds = false;
  let item = frame(ITEM_LAST, 2, b"item");
  assert_eq!(holds.says_until(at(1)), (item, Left::Nothing));
}

#[test]
fn no_topic_for_a_call_that_is_open() {
  for body in ["0102", "0202", "030201"] {
    let mut client = open_client();
    let head = sub_head(1, None);
    let call = client.conn.open(at(0), &head, bytes(b"ask"), true).unwrap();
    let _ = client.says(at(0));
    let topic = frame(TOPIC, 7, &hex(body));
    let mut other = open_client();
    other.conn.life.has_opened(Number::new(2).unwrap());
    other.hears(at(0), &topic);

    let _ = client.offer(at(0), &topic);
    assert_eq!(client.says(at(0)), away(Code::PROTOCOL), "{body}");
    assert!(matches!(client.conn.take(call), Taken::Failed(_)));
  }
}

#[test]
fn the_row_of_refusals_is_there_from_the_beginning() {
  // A server's `HELLO`, and the first step of the row.
  for refused in 1..=2 {
    let parts = Refusing::new(Budget::new(usize::MAX), Some(refused));
    let made = Connection::<Server, _, _>::on_pipe(
      server_options(),
      PipeKind::Octets,
      parts,
      Duration::ZERO,
    );
    assert!(made.is_err(), "asking {refused}");
  }

  let parts = Refusing::with_tight(Budget::new(usize::MAX), None, true);
  let mut server = server_of(parts);
  let asked = server.conn.life.own.parts().asked();
  let opens: Vec<u8> = (1..=8).flat_map(|n| open(2 * n)).collect();
  server.hears(at(0), &opens);
  assert_eq!(server.conn.life.own.parts().asked(), asked);
  assert!(server.says(at(0)).starts_with(&hex(BUSY_2)));
}

#[test]
fn the_last_frame_is_the_last_wherever_the_octets_are_cut() {
  let last = frame(ITEM_LAST, 2, b"answer");
  let wrong = frame(ITEM, 0, b"no call");
  for is_cut in [false, true] {
    let mut client = open_client();
    let head = query_head(1, None);
    let call = client.conn.open(at(0), &head, bytes(b"ask"), true).unwrap();
    let words = AwayWords::default();
    client.conn.away(at(0), at(60), Code::DONE, &words);
    let _ = client.says(at(0));
    if is_cut {
      let _ = client.offer(at(0), &last);
      let _ = client.offer(at(0), &wrong);
    } else {
      let _ = client.offer(at(0), &[&last[..], &wrong].concat());
    }
    assert_eq!(client.conn.take(call), Taken::Item(bytes(b"answer")));
    assert_eq!(client.events().last(), Some(&Event::Closed(Code::DONE)));
    assert_eq!(
      client.says_until(at(0)),
      (vec![], Left::End(Ending::Linger)),
      "{is_cut}"
    );
  }
}

/// Memory of a program: one count for all, and every item knows its own way back into it.
#[derive(Clone, Default)]
struct Shelf(Arc<AtomicUsize>);

/// An item on the shelf, also while it grows.
struct OnShelf {
  shelf: Shelf,
  octets: Vec<u8>,
  taken: usize,
  most: usize,
}

#[derive(Clone)]
struct Shared(Arc<OnShelf>);

struct ShelfParts {
  memory: Shelf,
  turns: Fair<Shelf>,
}

impl Drop for OnShelf {
  fn drop(&mut self) {
    self.shelf.back(self.taken);
  }
}

impl AsRef<[u8]> for Shared {
  fn as_ref(&self) -> &[u8] {
    &self.0.octets
  }
}

impl Memory for Shelf {
  type Octets = Shared;
  type Growing = OnShelf;

  fn take(&mut self, octets: usize) -> Result<(), NoMemory> {
    self.0.fetch_add(octets, Ordering::Relaxed);
    Ok(())
  }

  fn back(&mut self, octets: usize) {
    let had = self.0.fetch_sub(octets, Ordering::Relaxed);
    assert!(had >= octets, "more comes back than was taken");
  }

  fn begin(&mut self, first: usize, most: usize) -> Result<OnShelf, NoMemory> {
    let mut item = OnShelf {
      shelf: self.clone(),
      octets: vec![],
      taken: 0,
      most,
    };
    self.reserve(&mut item, first)?;
    Ok(item)
  }

  fn reserve(&mut self, to: &mut OnShelf, more: usize) -> Result<(), NoMemory> {
    let need = to.octets.len() + more;
    if need > to.most {
      return Err(NoMemory);
    }
    if need > to.taken {
      self.take(need - to.taken)?;
      to.taken = need;
    }
    Ok(())
  }

  fn add(&mut self, to: &mut OnShelf, octets: &[u8]) -> Result<(), NoMemory> {
    self.reserve(to, octets.len())?;
    to.octets.extend_from_slice(octets);
    Ok(())
  }

  fn whole(&mut self, item: OnShelf) -> Result<Shared, NoMemory> {
    Ok(Shared(Arc::new(item)))
  }

  fn is_tight(&self, _: usize) -> bool {
    false
  }
}

impl Parts for ShelfParts {
  type Instant = Duration;
  type Memory = Shelf;
  type Turns = Fair<Shelf>;

  fn memory(&mut self) -> &mut Shelf {
    &mut self.memory
  }

  fn turns(&mut self) -> &mut Fair<Shelf> {
    &mut self.turns
  }
}

#[test]
fn a_memory_of_a_program_gets_all_of_it_back() {
  let mut shelf = Shelf::default();
  let out = |shelf: &Shelf| shelf.0.load(Ordering::Relaxed);
  let mut server = server_of(ShelfParts {
    memory: shelf.clone(),
    turns: Fair::new(shelf.clone()),
  });

  let mut stays = None;
  for number in [2, 4, 6] {
    let call = begun(&mut server, number, false);
    assert!(matches!(server.conn.take(call), Taken::Item(_)));
    // Two that nobody takes, one that is broken off, and an answer of which a part has gone.
    server.hears(at(0), &frame(ITEM, number, &[1; 5_000]));
    server.hears(at(0), &frame(ITEM, number, &[2; 50]));
    server.hears(at(0), &frame(ITEM_PIECE, number, &[3; 2_000]));
    let mut answer = shelf.begin(9_000, 9_000).unwrap();
    shelf.add(&mut answer, &[4; 9_000]).unwrap();
    let answer = shelf.whole(answer).unwrap();
    assert!(server.conn.give(call, answer.clone(), false).is_ok());
    assert!(server.conn.give(call, answer, true).is_ok());
    assert_eq!(server.output(at(0), 10_000).0.len(), 10_000);
    assert!(out(&shelf) >= 2_000 + 5_000 + 9_000);

    server.hears(at(0), &frame(STOP, number, &[0]));
    server.conn.over(call);
    let _ = server.says(at(0));
    let _ = server.events();
    // What the tables have grown to.
    assert_eq!(*stays.get_or_insert(out(&shelf)), out(&shelf));
  }

  let _ = begun(&mut server, 8, false);
  server.hears(at(0), &frame(ITEM_PIECE, 8, &[3; 2_000]));
  drop(server);
  assert_eq!(out(&shelf), 0);
}

/// What waits at a server that leaves reaches the caller, whatever was said first and whenever the
/// time to leave is over.
#[test]
fn what_ended_before_the_time_to_leave_is_said() {
  let busy = Failure::new(Code::BUSY);

  // Three calls that were refused, and a time that is over at once.
  let mut client = open_client();
  let mut server = open_server();
  let head = mutation_head(1, None);
  let calls = [0; 3].map(|_| client.conn.open(at(0), &head, bytes(b"ask"), true).unwrap());
  server.hears(at(0), &client.says(at(0)));
  let events = server.events();
  for event in events {
    if let Event::Opened(call) = event {
      server.conn.fail(call, &busy, When::Now);
    }
  }
  server
    .conn
    .away(at(1), at(1), Code::DONE, &AwayWords::default());
  assert_eq!(server.conn.due(), Some(at(1)));
  server.run(at(1));
  let (said, left) = server.says_until(at(1));
  assert_eq!(left, Left::End(Ending::Linger));
  client.hears(at(1), &said);
  for call in calls {
    let Taken::Failed(failed) = client.conn.take(call) else {
      panic!("it has failed");
    };
    assert_eq!((failed.code(), failed.not_begun()), (Code::BUSY, true));
  }

  // Nobody has woken the server in time: the call that ran hears of its end all the same, and the
  // last time is over behind that.
  let limits = Limits {
    quiet: at(7_200),
    ..Limits::SERVER
  };
  let mut server = open_server_with(ServerOptions {
    limits,
    ..server_options()
  });
  let _ = begun(&mut server, 2, true);
  server
    .conn
    .away(at(1), at(2), Code::DONE, &AwayWords::default());
  assert_eq!(server.says(at(1)), hex("110002 0200"));
  server.run(at(3_600));
  assert_eq!(server.conn.due(), Some(at(32)));
  let end = Left::End(Ending::Linger);
  assert_eq!(server.says_until(at(3_600)), (hex("070202 0812"), end));
}

/// A peer that takes an octet now and then and shows that it is alive does not keep a server that
/// leaves.
#[test]
fn leaving_has_a_last_time() {
  for runs_one in [false, true] {
    let mut server = open_server();
    for n in 1..=16 {
      let call = begun(&mut server, 2 * n, true);
      server.conn.fail(call, &Failure::new(Code::BUSY), When::Now);
      server.conn.over(call);
    }
    if runs_one {
      let _ = begun(&mut server, 34, true);
    }
    server
      .conn
      .away(at(0), at(10), Code::DONE, &AwayWords::default());

    // Any frame is a sign of life, and this one costs nothing.
    let sign = frame(ROOM, 0, &varint(1_024));
    let mut now = at(0);
    while now < at(40) {
      let wakes = server.conn.due().unwrap().max(now + NANO).min(now + at(9));
      now = wakes;
      let _ = server.offer(now, &sign);
      server.run(now);
      let _ = server.output(now, 1);
    }
    assert_eq!(now, at(40));
    let (_, left) = server.says_until(now);
    assert_eq!(left, Left::End(Ending::Linger));
    assert_eq!(server.events().last(), Some(&Event::Closed(Code::DONE)));
  }
}

#[test]
fn a_subscription_that_is_finished_goes_to_its_end() {
  type Ends = fn(&mut Tried<Server>, Call);
  let ends: [(&str, Ends, &[u8]); 3] = [
    (
      "a last item",
      |server, call| server.conn.give(call, bytes(b"b"), true).unwrap(),
      &[5, 2, 1, b'b'],
    ),
    (
      "an end",
      |server, call| server.conn.finish(call),
      &[END, 2, 0],
    ),
    (
      "a failure",
      |server, call| {
        let failure = Failure::new(Code::ERROR);
        server.conn.fail(call, &failure, When::Behind);
      },
      &[FAIL, 2, 2, 8, 1],
    ),
  ];
  for (what, end, octets) in ends {
    let mut server = open_server();
    server.hears(
      at(0),
      &[&hex("020202 0806")[..], &frame(ITEM_LAST, 2, b"ask")].concat(),
    );
    let call = opened(&mut server);
    assert!(server.conn.begin(call));
    server.conn.give(call, bytes(b"a"), false).unwrap();
    end(&mut server, call);
    server.conn.over(call);
    server
      .conn
      .away(at(0), at(30), Code::DONE, &AwayWords::default());
    let (said, left) = server.says_until(at(0));
    let expected = [&hex("110002 0200")[..], &frame(ITEM, 2, b"a"), octets].concat();
    assert_eq!(said, expected, "{what}");
    assert_eq!(left, Left::End(Ending::Linger), "{what}");
    assert_eq!(server.events(), [Event::Closed(Code::DONE)], "{what}");
  }
}

#[test]
fn an_end_without_memory_ends_one_call() {
  // A record that this version does not know, and passes over.
  let mut records = hex("82041e");
  records.extend([b'r'; 30]);
  let end = frame(END, 2, &records);
  let (front, rest) = end.split_at(10);

  // At a server, before its handler has begun and behind that.
  for (begins, answer) in [(false, "070204 080b1001"), (true, "070202 080d")] {
    let mut server = refusing_server(&Budget::new(usize::MAX));
    server.hears(at(0), &[open(2), frame(ITEM, 2, b"ask")].concat());
    let call = opened(&mut server);
    if begins {
      assert!(server.conn.begin(call));
    }
    let other = begun(&mut server, 4, true);
    server.conn.life.own.parts().refuse_next();
    server.hears(at(0), front);
    server.hears(at(0), rest);
    assert_eq!(server.says(at(0)), hex(answer));
    server.conn.give(other, bytes(b"a"), true).unwrap();
    assert_eq!(server.says(at(0)), frame(ITEM_LAST, 4, b"a"));
  }

  // And at a client, which takes the answer of its other call.
  let mut client = refusing_client(&Budget::new(usize::MAX));
  let head = query_head(1, None);
  let calls = [0; 2].map(|_| client.conn.open(at(0), &head, bytes(b"ask"), true).unwrap());
  let _ = client.says(at(0));
  client.conn.life.own.parts().refuse_next();
  client.hears(at(0), front);
  client.hears(at(0), rest);
  let Taken::Failed(failed) = client.conn.take(calls[0]) else {
    panic!("it has failed");
  };
  assert_eq!(failed.code(), Code::EXHAUSTED);
  assert_eq!(client.says(at(0)), hex("080201 0d"));
  client.hears(at(0), &frame(ITEM_LAST, 4, b"a"));
  assert_eq!(client.conn.take(calls[1]), Taken::Item(bytes(b"a")));
}

#[test]
fn the_rows_of_an_empty_queue_go_back() {
  let budget = Budget::new(usize::MAX);
  let mut server = refusing_server(&budget);
  let call = begun(&mut server, 2, false);
  while server.conn.take(call) != Taken::Nothing {}
  let _ = server.events();
  let before = budget.taken();
  let asked = |server: &Tried<Server, Refusing>| server.conn.life.own.parts().asked();

  // Each way one burst, of items that lie in place.
  for _ in 0..1_000 {
    server.conn.give(call, bytes(b"out"), false).unwrap();
  }
  assert!(budget.taken() > before);
  let _ = server.says(at(0));
  let few = 16 * size_of::<Taken<Refusing>>();
  assert!(budget.taken() <= before + few);

  for _ in 0..1_000 {
    server.hears(at(0), &frame(ITEM, 2, b"in"));
  }
  assert!(budget.taken() > before + few);
  while server.conn.take(call) != Taken::Nothing {}
  assert!(budget.taken() <= before + few);

  // A stream with no more than a few at once asks for its rows one time.
  let round = |server: &mut Tried<Server, Refusing>| {
    for _ in 0..17 {
      server.conn.give(call, bytes(b"out"), false).unwrap();
    }
    let _ = server.says(at(0));
  };
  round(&mut server);
  let once = asked(&server);
  for _ in 0..100 {
    round(&mut server);
  }
  assert_eq!(asked(&server), once);

  // With more of them the askings are far fewer than the items.
  for _ in 0..100 {
    round(&mut server);
    for _ in 0..40 {
      server.conn.give(call, bytes(b"out"), false).unwrap();
    }
    let _ = server.says(at(0));
  }
  assert!(asked(&server) - once <= 100 * 4);
}

#[test]
fn every_busy_says_when_to_come_back() {
  let options = server_options().with_busy_after(750);
  let busy = "070207 080b 1001 18ee05";

  // No memory for an item of its request.
  let mut server = server_with(options, Refusing::new(Budget::new(usize::MAX), None));
  server.hears(at(0), &open(2));
  server.conn.life.own.parts().refuse_next();
  server.hears(at(0), &frame(ITEM_LAST, 2, &[7; 40]));
  assert_eq!(server.says(at(0)), hex(busy));

  // No memory for the words of a program, whose time is kept.
  let mut server = server_with(options, Refusing::new(Budget::new(usize::MAX), None));
  server.hears(at(0), &[open(2), frame(ITEM_LAST, 2, b"ask")].concat());
  let call = opened(&mut server);
  server.conn.life.own.parts().refuse_next();
  let words = Failure {
    after: Some(750),
    text: Some(&[b'x'; 60]),
    ..Failure::new(Code::BUSY)
  };
  server.conn.fail(call, &words, When::Now);
  assert_eq!(server.says(at(0)), hex(busy));

  // No memory for the `HELLO` of the peer.
  let parts = Refusing::new(Budget::new(usize::MAX), Some(3));
  let mut server = Tried::<Server, Refusing>::new(options, PipeKind::Octets, parts).unwrap();
  let _ = server.offer(at(0), &hex(CLIENT_FIRST));
  assert_eq!(server.says(at(0)), hex("00677270 110005 000b 18ee05"));
}

#[test]
fn poll_and_take_agree() {
  let ask = |number| [open(number), frame(ITEM, number, b"a")].concat();

  // An answer without a handler ends the call, and nothing more is said of it.
  for answers in [true, false] {
    let mut server = open_server();
    server.hears(at(0), &ask(2));
    let Some(Event::Opened(call)) = server.conn.poll() else {
      panic!("it was opened");
    };
    if answers {
      server.conn.give(call, bytes(b"cached"), true).unwrap();
    } else {
      server.conn.finish(call);
    }
    let _ = server.says(at(0));
    assert_eq!(server.events(), []);
    assert_eq!(server.conn.take(call), Taken::Nothing);
  }

  // What was taken before `poll` is not said, and what comes behind it is said once.
  let mut server = open_server();
  server.hears(at(0), &ask(2));
  let Some(Event::Opened(call)) = server.conn.poll() else {
    panic!("it was opened");
  };
  assert_eq!(server.conn.take(call), Taken::Item(bytes(b"a")));
  assert_eq!(server.events(), []);
  server.hears(at(0), &frame(ITEM, 2, b"b"));
  assert_eq!(server.conn.take(call), Taken::Item(bytes(b"b")));
  assert_eq!(server.conn.take(call), Taken::Nothing);
  assert_eq!(server.events(), []);
  server.hears(at(0), &frame(ITEM, 2, b"c"));
  assert_eq!(server.events(), [Event::Something(call)]);
  // It has been told, so it is not told again before it has found nothing.
  assert_eq!(server.conn.take(call), Taken::Item(bytes(b"c")));
  server.hears(at(0), &frame(END, 2, &[]));
  assert_eq!(server.events(), []);
  assert_eq!(server.conn.take(call), Taken::End);
  assert_eq!(server.conn.take(call), Taken::Nothing);
  assert_eq!(server.events(), []);

  // A caller that takes its whole answer first hears nothing of it.
  let mut client = open_client();
  let head = query_head(1, None);
  let call = client.conn.open(at(0), &head, bytes(b"ask"), true).unwrap();
  let _ = client.says(at(0));
  client.hears(at(0), &frame(ITEM, 2, b"a"));
  assert_eq!(client.conn.take(call), Taken::Item(bytes(b"a")));
  client.hears(at(0), &frame(END, 2, &[]));
  assert_eq!(client.conn.take(call), Taken::End);
  assert_eq!(client.events(), []);
}

#[test]
fn nothing_is_said_behind_the_end_of_a_call() {
  let mut client = open_client();
  let head = query_head(1, Some(100));
  let call = client
    .conn
    .open(at(0), &head, bytes(b"ask"), false)
    .unwrap();
  let _ = client.says(at(0));
  client.hears(at(0), &frame(STOP, 2, &[0]));
  client.run(at(1));

  // The `STOP` with which the peer is told still waits, so the call has its place.
  assert_eq!(client.conn.poll(), Some(Event::Something(call)));
  let Taken::Failed(failed) = client.conn.take(call) else {
    panic!("its time is over");
  };
  assert_eq!(failed.code(), Code::TIME);
  assert_eq!(client.events(), []);
  assert_eq!(client.says(at(1)), frame(STOP, 2, &[15]));
}

/// The turns of [`Fair`], and how often they have asked whether somebody can go.
struct Counting {
  fair: Fair,
  asked: usize,
}

struct CountingTurns {
  memory: Budget,
  turns: Counting,
}

impl Turns for Counting {
  fn enter(&mut self, sender: Sender) -> Result<(), NoMemory> {
    self.fair.enter(sender)
  }

  fn leave(&mut self, sender: Sender) {
    self.fair.leave(sender);
  }

  fn next(&mut self, can: &mut dyn FnMut(Sender) -> bool) -> Option<Sender> {
    let asked = &mut self.asked;
    self.fair.next(&mut |sender| {
      *asked += 1;
      can(sender)
    })
  }
}

impl Parts for CountingTurns {
  type Instant = Duration;
  type Memory = Budget;
  type Turns = Counting;

  fn memory(&mut self) -> &mut Budget {
    &mut self.memory
  }

  fn turns(&mut self) -> &mut Counting {
    &mut self.turns
  }
}

/// Many calls wait for the room of the connection, and one of them has short items. What a frame
/// costs then does not grow with the number of calls.
#[test]
fn nobody_is_asked_without_room_for_any() {
  let memory = Budget::new(usize::MAX);
  let turns = Counting {
    fair: Fair::new(memory.clone()),
    asked: 0,
  };
  let mut server = server_of(CountingTurns { memory, turns });
  server.conn.life.send_conn_room = 1_055;
  server.conn.life.short_since = Some(at(0));
  for n in 1..=200 {
    let call = begun(&mut server, 2 * n, true);
    let item = bytes(&[7; 2_000]);
    server.conn.give(call, item, true).unwrap();
  }
  let small = begun(&mut server, 402, true);
  for _ in 0..100 {
    server.conn.give(small, bytes(b"small"), false).unwrap();
  }
  assert_eq!(server.says_until(at(0)), (vec![], Left::Nothing));
  assert_eq!(server.conn.life.own.turns().asked, 0);

  let mut frames = 0;
  for _ in 0..1_000 {
    server.hears(at(0), &frame(ROOM, 0, &varint(1_024)));
    let (said, left) = server.says_until(at(0));
    assert_eq!(left, Left::Nothing);
    frames += parse_frames(&said).len();
  }
  // All has gone, and each of them was named at once.
  let sent: usize = 200 + 100;
  assert!(frames >= sent, "{frames}");
  assert_eq!(server.conn.life.own.turns().asked, frames);
  assert!(!server.conn.life.table.has_ready());
}

/// The one place where a cut may be seen: without memory a head that is whole is read all the same.
#[test]
fn without_memory_a_head_in_pieces_is_busy() {
  let long = |head: &str| {
    let mut body = hex(head);
    body.extend(hex("329601"));
    body.extend([b'f'; 150]);
    frame(OPEN, 2, &body)
  };
  let busy = busy(2);
  for (what, octets, whole) in [
    ("no time is left", long("0804 1000"), hex("070204 080f1001")),
    ("a wrong head", long("0807"), away(Code::PROTOCOL)),
  ] {
    for cut in [octets.len(), 100] {
      let mut server = refusing_server(&Budget::new(usize::MAX));
      server.conn.life.own.parts().refuse_next();
      let _ = server.offer(at(0), &octets[..cut]);
      let _ = server.offer(at(0), &octets[cut..]);
      let expected = if cut == 100 { &busy } else { &whole };
      assert_eq!(server.says(at(0)), *expected, "{what}, cut at {cut}");
    }
  }
}

#[test]
fn an_answer_above_the_away_breaks_a_rule() {
  let left = || {
    let mut client = refusing_client(&Budget::new(usize::MAX));
    let head = mutation_head(1, None);
    let calls = [0; 2].map(|_| {
      client
        .conn
        .open(at(0), &head, bytes(b"ask"), false)
        .unwrap()
    });
    let _ = client.says(at(0));
    client.hears(at(0), &hex("110002 0200"));
    (client, calls)
  };

  for (what, octets) in [
    ("a piece", frame(ITEM_PIECE, 4, &[1; 1_024])),
    ("an item", frame(ITEM, 4, b"a")),
    ("the last item", frame(ITEM_LAST, 4, b"a")),
    ("an end", frame(END, 4, &[])),
    ("a stop", frame(STOP, 4, &[0])),
    ("room", frame(ROOM, 4, &hex("808008"))),
    ("a failure", failure(4, &Failure::new(Code::NOT_FOUND))),
    ("a failure that is none", frame(FAIL, 4, &hex("1001"))),
  ] {
    for is_taken in [false, true] {
      let (mut client, calls) = left();
      if is_taken {
        assert!(matches!(client.conn.take(calls[1]), Taken::Failed(_)));
      }
      let _ = client.offer(at(0), &octets);
      assert_eq!(client.says(at(0)), away(Code::PROTOCOL), "{what}");
    }
  }

  // A refusal that was decided before the `AWAY` says the same once more, whole or in pieces, and
  // also where there is no memory for its words. The call below goes on.
  let mut refusal = Failure::new(Code::BUSY);
  refusal.not_begun = true;
  refusal.text = Some(&[b'x'; 60]);
  let refusal = failure(4, &refusal);
  for (cut, has_memory) in [(0, true), (1, true), (10, true), (50, true), (50, false)] {
    let (mut client, calls) = left();
    if !has_memory {
      client.conn.life.own.parts().refuse_next();
    }
    client.hears(at(0), &refusal[..cut]);
    client.hears(at(0), &refusal[cut..]);
    let Taken::Failed(failed) = client.conn.take(calls[1]) else {
      panic!("it was not taken");
    };
    assert_eq!((failed.code(), failed.not_begun()), (Code::AWAY, true));
    client.hears(at(0), &frame(ITEM_LAST, 2, b"a"));
    assert_eq!(client.conn.take(calls[0]), Taken::Item(bytes(b"a")));
    assert_eq!(client.conn.take(calls[0]), Taken::End);
  }
}
