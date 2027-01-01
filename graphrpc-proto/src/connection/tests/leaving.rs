//! Two sides of which one or both leave at any moment, and a book of what was said for each call.
//!
//! The pipe never breaks. So each end that was said for a call before the connection was left reaches
//! the peer as it was said, unless a side has given the carrier up or the last time was over.
//!
//! To see a run again: `GRAPHRPC_SEED=<seed>`, and more of them: `GRAPHRPC_SEEDS=<how many>`.

use core::time::Duration;
use std::{collections::BTreeMap, vec, vec::Vec};

use crate::{
  Call, Client, Ending, Event, Left, Limits, PipeKind, Role, Server, ServerOptions, Taken, When,
  record::{AwayWords, Code, Failure, Head, Method, Root},
};

use super::{
  Tried, at,
  calls::bytes,
  client_options, plain,
  seeds::{Rng, Seed, seeds},
  server_options,
};

/// How a call has ended, as its caller reads it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Told {
  End,
  Failed { code: Code, not_begun: bool },
}

/// What the caller knows of one call.
struct Asked {
  call: Call,
  has_time: bool,
  items: usize,
  told: Option<Told>,
  is_stopped: bool,
  never_left: bool,
}

/// What the server's program has said for one call.
struct Answered {
  call: Call,
  begun: bool,
  runs: bool,
  items: usize,
  end: Option<Told>,
  /// The end was said at once, and nothing that comes behind it changes it.
  is_now: bool,
  stopped: Option<Code>,
}

/// One side with its carrier.
struct End<R: Role> {
  tried: Tried<R>,
  /// What has gone and has not arrived.
  way: Vec<u8>,
  /// Until then the carrier takes nothing, or next to nothing.
  full_until: Duration,
  is_slow: bool,
  how: Option<Ending>,
  /// The time that was given to leave, the earliest of all.
  until: Option<Duration>,
  /// What was said may not have arrived: the last time was over, or the carrier was given up.
  was_cut: bool,
}

impl<R: Role> End<R> {
  fn new(options: R::Options<'_>) -> Self {
    Self {
      tried: Tried::new(options, PipeKind::Octets, plain()).unwrap(),
      way: vec![],
      full_until: at(0),
      is_slow: false,
      how: None,
      until: None,
      was_cut: false,
    }
  }

  fn wake(&mut self, now: Duration, stuck: Duration) {
    if self.how.is_none() && self.tried.conn.due().is_some_and(|due| due <= now) {
      let was_leaving = self.tried.conn.life.is_open();
      let last = self.until.map(|until| until + stuck);
      self.tried.run(now);
      self.was_cut |= was_leaving && last.is_some_and(|last| last <= now) && !self.is_open();
    }
  }

  fn is_open(&self) -> bool {
    self.tried.conn.life.is_open()
  }

  fn write(&mut self, now: Duration, rng: &mut Rng) {
    if self.how.is_some() {
      return;
    }
    let room = match rng.below(4) {
      _ if self.full_until > now => usize::from(self.is_slow && rng.one_in(8)),
      0 => 0,
      1 => rng.size(1, 12),
      _ => rng.size(1, 2_000),
    };
    let (octets, left) = self.tried.output(now, room);
    self.way.extend(octets);
    if let Left::End(how) = left {
      self.how = Some(how);
      self.was_cut |= how == Ending::Abort;
    }
  }

  fn leave(&mut self, now: Duration, until: Duration) {
    let was_open = self.is_open();
    self
      .tried
      .conn
      .away(now, until, Code::DONE, &AwayWords::default());
    self.tried.conn.check().unwrap();
    if was_open {
      self.until = Some(self.until.map_or(until, |by| by.min(until)));
    }
  }
}

/// What has gone from one side arrives at the other, some of it or all.
fn carry<R: Role, S: Role>(from: &mut End<R>, to: &mut End<S>, now: Duration, rng: &mut Rng) {
  if !from.way.is_empty() {
    let some = match rng.below(3) {
      0 => rng.size(1, from.way.len()),
      _ => from.way.len(),
    };
    let took = to.tried.offer(now, &from.way[..some]);
    from.way.drain(..took.octets);
    if !to.tried.conn.life.is_reading() {
      from.way.clear();
    }
  } else if from.how.is_some() && to.tried.conn.life.is_reading() {
    let _ = to.tried.hears_end(now);
  }
}

#[derive(Default)]
struct Sums {
  calls: usize,
  ends: usize,
  cut: usize,
  past: usize,
}

struct World {
  client: End<Client>,
  server: End<Server>,
  asked: BTreeMap<u64, Asked>,
  answered: BTreeMap<u64, Answered>,
}

impl World {
  fn asks(&mut self, now: Duration, rng: &mut Rng) {
    let root = [Root::Query, Root::Mutation, Root::Subscription][rng.size(0, 2)];
    let has_time = rng.one_in(6);
    let head = Head {
      left: has_time.then(|| 1 + rng.below(4_000)),
      ..Head::of(Method::new(1, root).unwrap())
    };
    let conn = &mut self.client.tried.conn;
    if let Ok(call) = conn.open(now, &head, bytes(b"ask"), rng.one_in(2)) {
      let asked = Asked {
        call,
        has_time,
        items: 0,
        told: None,
        is_stopped: false,
        never_left: false,
      };
      self.asked.insert(call.number().get(), asked);
    }
  }

  /// The caller reads what there is, and now and then gives a call up.
  fn reads(&mut self, rng: &mut Rng) {
    let _ = self.client.tried.events();
    let conn = &mut self.client.tried.conn;
    for asked in self.asked.values_mut().filter(|asked| asked.told.is_none()) {
      if !asked.is_stopped && rng.one_in(400) {
        conn.stop(asked.call, Code::DONE);
        asked.is_stopped = true;
      }
      loop {
        match conn.take(asked.call) {
          Taken::Item(_) => asked.items += 1,
          Taken::End => asked.told = Some(Told::End),
          Taken::Failed(failed) => {
            asked.never_left = failed.never_left();
            asked.told = Some(Told::Failed {
              code: failed.code(),
              not_begun: failed.not_begun(),
            });
          }
          Taken::Nothing => break,
          Taken::Cut(code) => panic!("a caller reads {code:?}"),
        }
      }
    }
  }

  fn hears(&mut self, now: Duration) {
    for event in self.server.tried.events() {
      match event {
        Event::Hello => self.server.tried.conn.accept(now, None),
        Event::Opened(call) => {
          let answered = Answered {
            call,
            begun: false,
            runs: false,
            items: 0,
            end: None,
            is_now: false,
            stopped: None,
          };
          self.answered.insert(call.number().get(), answered);
        }
        Event::Stopped(call, code) => {
          let answered = self.answered.get_mut(&call.number().get()).unwrap();
          answered.stopped = Some(code);
        }
        _ => {}
      }
    }
  }

  /// The server's program goes on with some of its calls.
  fn answers(&mut self, rng: &mut Rng) {
    let conn = &mut self.server.tried.conn;
    for answered in self.answered.values_mut() {
      let call = answered.call;
      if (answered.end.is_some() || answered.stopped.is_some()) && answered.runs {
        if rng.one_in(3) {
          conn.over(call);
          answered.runs = false;
        }
        continue;
      }
      if answered.end.is_some() || answered.stopped.is_some() || !rng.one_in(12) {
        continue;
      }

      let failed = |code, begun: bool| {
        Some(Told::Failed {
          code,
          not_begun: !begun,
        })
      };
      match rng.below(8) {
        0..3 if !answered.begun => {
          assert!(conn.begin(call));
          (answered.begun, answered.runs) = (true, true);
        }
        0..4 => {
          let len = [3, 40, 3_000][rng.size(0, 2)];
          conn.give(call, bytes(&vec![7; len]), false).unwrap();
          answered.begun = true;
          answered.items += 1;
        }
        4 => {
          conn.give(call, bytes(b"last"), true).unwrap();
          answered.begun = true;
          answered.items += 1;
          answered.end = Some(Told::End);
        }
        5 => {
          conn.finish(call);
          answered.end = Some(Told::End);
        }
        6 => {
          conn.fail(call, &Failure::new(Code::ERROR), When::Behind);
          answered.end = failed(Code::ERROR, answered.begun);
        }
        _ => {
          conn.fail(call, &Failure::new(Code::BUSY), When::Now);
          answered.end = failed(Code::BUSY, answered.begun);
          answered.is_now = true;
        }
      }
    }
    self.server.tried.conn.check().unwrap();
  }

  /// Every call has the end that was said for it.
  fn compare(&self, sums: &mut Sums) {
    let was_cut = self.client.was_cut || self.server.was_cut;
    let is_past = self.server.tried.conn.life.is_past_leaving;
    let has_time = self.server.tried.conn.life.limits.time.is_some();
    let is_over = |code| code == Code::AWAY && is_past || code == Code::TIME && has_time;
    let gives_up = self.client.tried.conn.life.is_past_leaving;
    sums.cut += usize::from(was_cut);
    sums.past += usize::from(is_past);
    for (number, asked) in &self.asked {
      sums.calls += 1;
      if asked.is_stopped {
        continue;
      }
      let told = asked.told.unwrap_or_else(|| panic!("{number} has no end"));
      let Told::Failed { code, not_begun } = told else {
        // Nobody reads an end that was not said, or one in front of an item.
        let answered = &self.answered[number];
        assert_eq!((answered.end, answered.items), (Some(told), asked.items));
        sums.ends += 1;
        continue;
      };
      if not_begun {
        assert!(self.answered.get(number).is_none_or(|one| !one.begun));
      }
      // The caller's own clock.
      if was_cut || code == Code::TIME && (asked.has_time || gives_up) {
        continue;
      }
      assert_ne!(code, Code::CUT, "{number}");

      let Some(answered) = self.answered.get(number) else {
        assert!(not_begun || asked.never_left, "{number}: {told:?}");
        continue;
      };
      sums.ends += 1;
      match answered.stopped {
        Some(stopped) => {
          assert_eq!(code, stopped, "{number}");
          assert_eq!(not_begun, !answered.begun, "{number}");
        }
        // What its program had finished had not gone when a time was over, and it hears nothing more.
        None if is_over(code) && !answered.is_now => {
          assert_eq!(not_begun, !answered.begun, "{number}");
        }
        None => assert_eq!(Some(told), answered.end, "{number}"),
      }
    }
  }
}

fn run(seed: u64, sums: &mut Sums) {
  let mut rng = Rng(seed);
  let limits = Limits {
    calls: [4, 64][rng.size(0, 1)],
    stuck: [at(2), at(30)][rng.size(0, 1)],
    time: rng.one_in(3).then_some(at(3)),
    ..Limits::SERVER
  };
  let stuck = limits.stuck;
  let mut world = World {
    client: End::new(client_options()),
    server: End::new(ServerOptions {
      limits,
      ..server_options()
    }),
    asked: BTreeMap::new(),
    answered: BTreeMap::new(),
  };
  let server_leaves = rng.below(300);
  let client_leaves = if rng.one_in(3) { rng.below(400) } else { 2_000 };
  let long = [0, 300, 5_000][rng.size(0, 2)];

  let mut now = at(0);
  for step in 0.. {
    assert!(step < 100_000, "it comes to no end");
    let World { client, server, .. } = &mut world;
    if client.tried.conn.life.is_over() || client.how.is_some() {
      break;
    }

    // In any order, and not all of it each time.
    for _ in 0..rng.size(1, 5) {
      match rng.below(6) {
        0 => client.wake(now, Limits::CLIENT.stuck),
        1 => server.wake(now, stuck),
        2 => client.write(now, &mut rng),
        3 => server.write(now, &mut rng),
        4 => carry(client, server, now, &mut rng),
        _ => carry(server, client, now, &mut rng),
      }
    }
    if rng.one_in(60) {
      let full = now + rng.millis(4_000);
      let is_slow = rng.one_in(2);
      if rng.one_in(4) {
        (client.full_until, client.is_slow) = (full, is_slow);
      } else {
        (server.full_until, server.is_slow) = (full, is_slow);
      }
    }

    // A side may say again that it leaves, at any time and for any time.
    let leaves = |until: Option<Duration>, first, rng: &mut Rng| match until {
      None => step >= first,
      Some(_) => rng.one_in(50),
    };
    if server.is_open() && leaves(server.until, server_leaves, &mut rng) {
      server.leave(now, now + rng.millis(long));
    }
    if client.is_open() && leaves(client.until, client_leaves, &mut rng) {
      client.leave(now, now + rng.millis(long));
    }
    if let Some(until) = server.until.filter(|_| server.how.is_none()) {
      let last = until + stuck;
      let due = server.tried.conn.due();
      assert!(!server.is_open() || due.is_some_and(|due| due <= last));
    }

    if rng.one_in(8) {
      world.asks(now, &mut rng);
    }
    world.hears(now);
    world.answers(&mut rng);
    world.reads(&mut rng);
    now += match rng.below(40) {
      0 => rng.millis(1_500),
      1..20 => rng.millis(30),
      _ => at(0),
    };
  }

  world.hears(now);
  world.reads(&mut rng);
  world.compare(sums);
}

#[test]
fn what_was_said_before_leaving_arrives() {
  let mut sums = Sums::default();
  for seed in seeds() {
    let _seed = Seed(seed);
    run(seed, &mut sums);
  }
  let Sums {
    calls,
    ends,
    cut,
    past,
  } = sums;
  std::println!("{calls} calls, {ends} ends compared, {cut} runs cut, {past} past their time");
  let count = seeds().count();
  if count >= 2_000 {
    // Most runs are not cut, and in many the time to leave is over before all is done.
    assert!(ends > 5 * count, "{ends}");
    assert!(cut > 0 && cut < count / 2, "{cut}");
    assert!(past > count / 10, "{past}");
  }
}
