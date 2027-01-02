//! Two machines and their programs on a pipe that a seed cuts and delays, until nobody can go on. Then
//! every call is done whose programs read, and what the one side may send is what the other has open.
//!
//! To see one seed again: `GRAPHRPC_SEED=<seed>`, and more of them: `GRAPHRPC_SEEDS=<how many>`.

use core::{ops::Range, time::Duration};
use std::{
  collections::{BTreeMap, BTreeSet, VecDeque},
  rc::Rc,
  string::{String, ToString},
  vec,
  vec::Vec,
};

use graphrpc_sim::{
  EndReason, Ended as SimEnded, Input as SimInput, InputNeed, Left as SimLeft, Machine,
  MessageConfig, MessageSim, OutputNeed, PipeConfig, PipeSim, ProgramAction, Room as SimRoom,
  SimErrorKind, Took as SimTook,
};

use crate::{
  Budget, Call, Client, Connection, End, Event, Input, Left, Limits, Out, Pipe, PipeKind, Plain,
  Refused, Role, Server, ServerOptions, Taken, Then, When,
  record::{Code, Failure},
  window::Window,
};

use super::{
  at,
  calls::{bytes, query_head},
  client_options,
  seeds::Rng,
  server_options,
};

const KIB: usize = 1_024;
const LEAST: u32 = 65_536;

/// What the programs of a run do with each call, by its number. `true`: the side that answers.
struct Script {
  /// How long the items are that this side gives, at least one.
  gives: fn(seed: u64, call: u64, answers: bool) -> Vec<usize>,
  /// This side takes nothing.
  is_lazy: fn(seed: u64, call: u64, answers: bool) -> bool,
  /// This side gives the call up, at any moment.
  quits: fn(seed: u64, call: u64, answers: bool) -> bool,
}

fn never(_: u64, _: u64, _: bool) -> bool {
  false
}

/// Numbers of its own for each side of each call.
fn rng_of(seed: u64, call: u64, answers: bool) -> Rng {
  Rng(seed ^ call.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ u64::from(answers) << 63)
}

/// What one side knows of a call.
struct Talk {
  call: Call,
  to_give: VecDeque<usize>,
  given: u64,
  taken: Vec<usize>,
  /// `give` has said `Full`, and `Again` has not come.
  is_full: bool,
  /// `take` may have something.
  is_told: bool,
  /// Nothing more comes.
  has_end: bool,
  /// It went to its end, as far as this side knows.
  is_done: bool,
  /// Nothing is done any more for it.
  is_over: bool,
  is_lazy: bool,
  quits: bool,
}

/// What the two roles do in their own ways.
trait Ways: Role + Sized {
  const ANSWERS: bool;
  fn greets(conn: &mut Connection<Self, Pipe, Plain>, now: Duration);
  fn opens(
    conn: &mut Connection<Self, Pipe, Plain>,
    now: Duration,
    item: usize,
    last: bool,
  ) -> Result<Call, Refused>;
  /// Says whether nothing more comes of the call.
  fn gives_up(conn: &mut Connection<Self, Pipe, Plain>, call: Call, how: u64) -> bool;
  fn is_over(conn: &mut Connection<Self, Pipe, Plain>, call: Call);
}

/// The octets of the item `index` of one side of a call.
fn payload(call: u64, answers: bool, index: u64, len: usize) -> packvec::Bytes {
  let octet = call * 31 + index * 7 + u64::from(answers);
  bytes(&vec![octet as u8; len])
}

impl Ways for Client {
  const ANSWERS: bool = false;

  fn greets(_: &mut Connection<Self, Pipe, Plain>, _: Duration) {}

  fn opens(
    conn: &mut Connection<Self, Pipe, Plain>,
    now: Duration,
    item: usize,
    last: bool,
  ) -> Result<Call, Refused> {
    let number = conn.life.assigned.highest_or_zero().get() + 2;
    let request = payload(number, false, 0, item);
    let opened = conn.open(now, &query_head(1, None), request, last);
    opened.map_err(|back| back.why)
  }

  fn gives_up(conn: &mut Connection<Self, Pipe, Plain>, call: Call, _: u64) -> bool {
    conn.stop(call, Code::DONE);
    true
  }

  fn is_over(_: &mut Connection<Self, Pipe, Plain>, _: Call) {}
}

impl Ways for Server {
  const ANSWERS: bool = true;

  fn greets(conn: &mut Connection<Self, Pipe, Plain>, now: Duration) {
    conn.accept(now, None);
  }

  fn opens(
    _: &mut Connection<Self, Pipe, Plain>,
    _: Duration,
    _: usize,
    _: bool,
  ) -> Result<Call, Refused> {
    // A server opens nothing.
    Err(Refused::Over)
  }

  fn gives_up(conn: &mut Connection<Self, Pipe, Plain>, call: Call, how: u64) -> bool {
    match how {
      0 => conn.fail(call, &Failure::new(Code::ERROR), When::Now),
      1 => conn.over(call),
      // It wants no more of the request, and answers all the same.
      _ => {
        conn.stop(call, Code::DONE);
        return false;
      }
    }
    conn.over(call);
    true
  }

  fn is_over(conn: &mut Connection<Self, Pipe, Plain>, call: Call) {
    conn.over(call);
  }
}

struct Party<R: Ways> {
  conn: Connection<R, Pipe, Plain>,
  script: Rc<Script>,
  seed: u64,
  rng: Rng,
  /// So many calls are still to be opened.
  to_open: usize,
  /// `open` has said `Full`, and `Free` has not come.
  waits_for_free: bool,
  is_greeted: bool,
  /// When the run that goes on began, and the last moment that it has named.
  began: Duration,
  now: Duration,
  talks: BTreeMap<u64, Talk>,
  /// The calls for which there is something to do.
  busy: BTreeSet<u64>,
  /// How often a program was told `Full`.
  fulls: usize,
}

impl<R: Ways> Party<R> {
  fn new(options: R::Options<'_>, kind: PipeKind, script: &Rc<Script>, seed: u64) -> Self {
    let parts = Plain::new(Budget::new(usize::MAX));
    Self {
      conn: Connection::on_pipe(options, kind, parts, Duration::ZERO).unwrap(),
      script: Rc::clone(script),
      seed,
      rng: Rng(seed ^ u64::from(R::ANSWERS)),
      to_open: 0,
      waits_for_free: false,
      is_greeted: false,
      began: Duration::ZERO,
      now: Duration::ZERO,
      talks: BTreeMap::new(),
      busy: BTreeSet::new(),
      fulls: 0,
    }
  }

  /// Each run of the simulator begins at zero, and the time of a connection goes on.
  fn moment(&mut self, now: Duration) -> Duration {
    self.now = self.began + now;
    self.now
  }

  fn hears_of(&mut self, call: Call, to_give: VecDeque<usize>, given: u64) {
    let number = call.number().get();
    let (script, seed) = (&self.script, self.seed);
    let talk = Talk {
      call,
      to_give,
      given,
      taken: vec![],
      is_full: false,
      is_told: false,
      has_end: false,
      is_done: false,
      is_over: false,
      is_lazy: (script.is_lazy)(seed, number, R::ANSWERS),
      quits: (script.quits)(seed, number, R::ANSWERS),
    };
    assert!(self.talks.insert(number, talk).is_none());
    self.looks_at(number);
  }

  fn plan(&self, number: u64) -> VecDeque<usize> {
    (self.script.gives)(self.seed, number, R::ANSWERS).into()
  }

  fn can_give(talk: &Talk) -> bool {
    // The last item of an answer ends the call, so the request comes to its end first.
    let is_held = R::ANSWERS && talk.to_give.len() == 1 && !talk.has_end;
    !talk.to_give.is_empty() && !talk.is_full && !is_held
  }

  fn can_take(talk: &Talk) -> bool {
    talk.is_told && !talk.is_lazy && !talk.has_end
  }

  fn looks_at(&mut self, number: u64) {
    let talk = &self.talks[&number];
    let is_busy = Self::can_give(talk) || Self::can_take(talk) || talk.quits;
    if is_busy && !talk.is_over {
      self.busy.insert(number);
    } else {
      self.busy.remove(&number);
    }
  }

  fn hears_events(&mut self, now: Duration) {
    while let Some(event) = self.conn.poll() {
      let call = match event {
        Event::Hello => {
          self.is_greeted = true;
          R::greets(&mut self.conn, now);
          continue;
        }
        Event::Free => {
          assert!(core::mem::take(&mut self.waits_for_free));
          continue;
        }
        Event::Opened(call) => {
          assert!(self.conn.life.side == crate::frame::Side::Server);
          let plan = self.plan(call.number().get());
          self.hears_of(call, plan, 0);
          continue;
        }
        Event::Something(call)
        | Event::Again(call)
        | Event::Enough(call, _)
        | Event::Stopped(call, _) => call,
        Event::Away(_) | Event::Closed(_) => panic!("seed {}: {event:?}", self.seed),
      };
      let number = call.number().get();
      let talk = self.talks.get_mut(&number).unwrap();
      match event {
        Event::Something(_) => talk.is_told = true,
        Event::Again(_) => {
          assert!(
            talk.is_full && !talk.is_over,
            "seed {}: {number}",
            self.seed
          );
          talk.is_full = false;
        }
        Event::Enough(..) => talk.to_give.clear(),
        _ => {
          assert!(R::ANSWERS);
          talk.is_over = true;
          R::is_over(&mut self.conn, call);
        }
      }
      self.looks_at(number);
    }
  }

  fn gives(&mut self, number: u64) {
    let talk = self.talks.get_mut(&number).unwrap();
    let len = talk.to_give[0];
    let last = talk.to_give.len() == 1;
    let item = payload(number, R::ANSWERS, talk.given, len);
    match self.conn.give(talk.call, item, last) {
      Ok(()) => {
        talk.to_give.pop_front();
        talk.given += 1;
        if last && R::ANSWERS {
          talk.is_over = true;
          talk.is_done = true;
          R::is_over(&mut self.conn, talk.call);
        }
      }
      Err(back) if back.why == Refused::Full => {
        talk.is_full = true;
        self.fulls += 1;
      }
      Err(back) => {
        assert_eq!(back.why, Refused::Over);
        talk.to_give.clear();
      }
    }
  }

  fn takes(&mut self, number: u64) {
    let talk = self.talks.get_mut(&number).unwrap();
    match self.conn.take(talk.call) {
      Taken::Item(item) => {
        let index = talk.taken.len() as u64;
        let expected = payload(number, !R::ANSWERS, index, item.as_ref().len());
        assert!(item == expected, "seed {}: {number}, {index}", self.seed);
        talk.taken.push(item.as_ref().len());
      }
      Taken::Nothing => talk.is_told = false,
      end => {
        talk.has_end = true;
        if !R::ANSWERS {
          talk.is_done = matches!(end, Taken::End);
          talk.is_over = true;
        }
      }
    }
  }

  fn gives_up(&mut self, number: u64) {
    let how = self.rng.below(3);
    let talk = self.talks.get_mut(&number).unwrap();
    talk.quits = false;
    talk.has_end = true;
    talk.is_over = R::gives_up(&mut self.conn, talk.call, how);
  }

  fn opens(&mut self, now: Duration) {
    let number = self.conn.life.assigned.highest_or_zero().get() + 2;
    let mut plan = self.plan(number);
    let first = plan.pop_front().unwrap();
    match R::opens(&mut self.conn, now, first, plan.is_empty()) {
      Ok(call) => {
        self.to_open -= 1;
        self.hears_of(call, plan, 1);
      }
      Err(why) => {
        assert_eq!(why, Refused::Full);
        self.waits_for_free = true;
      }
    }
  }

  fn can_open(&self) -> bool {
    self.is_greeted && self.to_open > 0 && !self.waits_for_free
  }

  /// How many octets of this call lie here.
  fn holds(&self, number: u64) -> usize {
    let table = &self.conn.life.table;
    let slot = table
      .resolve(self.talks[&number].call)
      .and_then(|idx| table.slot(idx));
    slot.map_or(0, |slot| slot.line.octets())
  }
}

impl<R: Ways> Machine for Party<R> {
  type Instant = Duration;
  type Took = SimTook;
  type Room<'a> = SimRoom<'a>;
  type Left = SimLeft;
  type End = EndReason;
  type Ended = SimEnded;

  fn input(&mut self, now: Duration, input: SimInput<'_>) -> SimTook {
    let now = self.moment(now);
    let took = self.conn.input(
      now,
      match input {
        SimInput::Octets(octets) => Input::Octets(octets),
        SimInput::Border => Input::Border,
        SimInput::End => Input::End,
      },
    );
    self.hears_events(now);
    let need = match took.then {
      Then::More => InputNeed::Ready,
      Then::NotYet => InputNeed::Paused,
      Then::Never => InputNeed::Closed,
    };
    SimTook::new(took.octets, need)
  }

  fn output(&mut self, now: Duration, room: &mut SimRoom<'_>) -> SimLeft {
    let now = self.moment(now);
    let mut out = Out::new(room.spare_mut());
    let left = self.conn.output(now, &mut out);
    let written = out.written();
    room.advance(written);
    self.hears_events(now);
    let need = match left {
      Left::More => OutputNeed::More,
      Left::Nothing => OutputNeed::Idle,
      Left::End(_) => OutputNeed::Closed,
    };
    SimLeft::new(written, need)
  }

  /// A sign of life that is asked for much later would keep the run alive.
  fn due(&self) -> Option<Duration> {
    let due = self.conn.due().filter(|due| *due < FAR)?;
    Some(due.saturating_sub(self.began))
  }

  fn run(&mut self, now: Duration) {
    let now = self.moment(now);
    self.conn.run(now);
    self.hears_events(now);
  }

  fn end(&mut self, now: Duration, _: EndReason) -> SimEnded {
    let now = self.moment(now);
    let _ = self.conn.end(now, End::Closed);
    SimEnded::done()
  }

  fn can_program_step(&self) -> bool {
    self.can_open() || !self.busy.is_empty()
  }

  fn program_step(&mut self, now: Duration, _: ProgramAction) {
    let now = self.moment(now);
    if self.can_open() && (self.busy.is_empty() || self.rng.one_in(3)) {
      self.opens(now);
    } else if !self.busy.is_empty() {
      let pick = self.rng.below(self.talks.len() as u64 * 2 + 2);
      let behind = self.busy.range(pick..).next();
      let number = *behind.or(self.busy.first()).unwrap();
      let talk = &self.talks[&number];
      let (gives, takes) = (Self::can_give(talk), Self::can_take(talk));
      if talk.quits && (self.rng.one_in(16) || !gives && !takes) {
        self.gives_up(number);
      } else if gives && (!takes || self.rng.one_in(2)) {
        self.gives(number);
      } else if takes {
        self.takes(number);
      }
      self.looks_at(number);
    }
    self.hears_events(now);
  }

  fn is_owed(&self) -> bool {
    false
  }

  fn check(&self) -> Result<(), String> {
    self.conn.check().map_err(|broken| broken.to_string())
  }

  fn digest(&self) -> u64 {
    self.conn.digest()
  }

  fn marks(&self) -> u128 {
    self.conn.marks()
  }
}

const FAR: Duration = at(1_000_000);

/// Nobody is asked for a sign of life, and nobody is too slow.
const fn still(limits: Limits) -> Limits {
  Limits {
    quiet: at(100_000_000),
    slow: at(100_000_000),
    time: None,
    ..limits
  }
}

const fn least(limits: Limits) -> Limits {
  Limits {
    room: LEAST,
    room_of_all: LEAST,
    ..still(limits)
  }
}

struct Run {
  client: Party<Client>,
  server: Party<Server>,
  seed: u64,
  /// The carrier takes and gives so many octets at once, at most.
  cut: usize,
  kind: PipeKind,
}

impl Run {
  fn new(seed: u64, client: Limits, server: Limits, cut: usize, script: Script) -> Self {
    let kind = if cut > 0 {
      PipeKind::Octets
    } else {
      PipeKind::Messages
    };
    let script = Rc::new(script);
    let mut of_client = client_options();
    of_client.limits = client;
    let of_server = ServerOptions {
      limits: server,
      ..server_options()
    };
    Self {
      client: Party::new(of_client, kind, &script, seed),
      server: Party::new(of_server, kind, &script, seed),
      seed,
      cut,
      kind,
    }
  }

  /// Opens so many calls more, and goes on until nobody can.
  fn goes(&mut self, calls: usize) {
    self.client.to_open += calls;
    let began = self.client.now.max(self.server.now);
    (self.client.began, self.server.began) = (began, began);
    let delay = Duration::from_millis(5);
    let report = match self.kind {
      PipeKind::Octets => {
        let config = PipeConfig::new()
          .with_max_steps(20_000_000)
          .with_max_chunk(self.cut)
          .with_max_write_room(self.cut)
          .with_delay_range(Duration::ZERO, delay);
        PipeSim::run(self.seed, &config, &mut self.client, &mut self.server)
      }
      PipeKind::Messages => {
        let config = MessageConfig::new()
          .with_max_steps(20_000_000)
          .with_max_message_len(32_768)
          .with_delay_range(Duration::ZERO, delay);
        MessageSim::run(self.seed, &config, &mut self.client, &mut self.server)
      }
    };
    // Neither side leaves, so the simulator ends with this: nothing can go on.
    let error = report.expect_err("both sides are still there");
    assert_eq!(
      error.kind(),
      SimErrorKind::Hang,
      "seed {}: {error}",
      self.seed
    );
    self.books();
  }

  /// All is still: no room has been lost, and none is there twice.
  fn books(&self) {
    let (client, server) = (&self.client.conn.life, &self.server.conn.life);
    let seed = self.seed;
    let is_same = |sends: u32, window: &Window, whose: &str| {
      assert_eq!(sends, window.open(), "seed {seed}: {whose}");
      assert!(!window.is_due(), "seed {seed}: {whose}");
    };
    is_same(client.send_conn_room, &server.window, "client");
    is_same(server.send_conn_room, &client.window, "server");

    for (&number, talk) in &self.client.talks {
      let of_client = client.table.resolve(talk.call);
      let Some(of_client) = of_client.and_then(|idx| client.table.slot(idx)) else {
        continue;
      };
      let of_server = server
        .table
        .find_number(crate::frame::Number::new(number).unwrap());
      let Some(of_server) = of_server.and_then(|idx| server.table.slot(idx)) else {
        continue;
      };
      if !of_server.window.is_closed() && !of_client.state.is_over() {
        is_same(of_client.send_room, &of_server.window, "a request");
      }
      if !of_client.window.is_closed() && !of_server.state.is_over() {
        is_same(of_server.send_room, &of_client.window, "an answer");
      }
    }
  }

  /// Whether each call is done that nobody has given up and both sides read, with all its items.
  fn all_done(&self) {
    let Self {
      client,
      server,
      seed,
      ..
    } = self;
    let script = &client.script;
    assert_eq!(client.to_open, 0, "seed {seed}");
    for (&number, talk) in &client.talks {
      let any =
        |ask: fn(u64, u64, bool) -> bool| ask(*seed, number, false) || ask(*seed, number, true);
      if any(script.quits) || any(script.is_lazy) {
        continue;
      }
      assert!(talk.is_done, "seed {seed}: call {number} waits for ever");
      let other = &server.talks[&number];
      assert!(other.is_done, "seed {seed}: call {number}");
      assert_eq!(
        talk.taken,
        (script.gives)(*seed, number, true),
        "seed {seed}: {number}"
      );
      assert_eq!(
        other.taken,
        (script.gives)(*seed, number, false),
        "seed {seed}: {number}"
      );
    }
  }

  /// Nothing waits to be sent, and nobody waits for a word.
  fn nothing_waits(&self) {
    let seed = self.seed;
    for table in [&self.client.conn.life.table, &self.server.conn.life.table] {
      assert_eq!(table.waiting(), 0, "seed {seed}");
      assert_eq!(table.octets(), 0, "seed {seed}");
    }
    let is_full = |talk: &Talk| talk.is_full && !talk.is_over;
    assert!(!self.client.talks.values().any(is_full), "seed {seed}");
    assert!(!self.server.talks.values().any(is_full), "seed {seed}");
    assert!(!self.client.waits_for_free, "seed {seed}");
  }
}

fn seeds(many: u64) -> Range<u64> {
  let number = |name| std::env::var(name).ok()?.parse().ok();
  if let Some(seed) = number("GRAPHRPC_SEED") {
    return seed..seed + 1;
  }
  0..number("GRAPHRPC_SEEDS").unwrap_or(many)
}

/// How the carrier of this seed cuts: 0 stands for messages.
fn cut_of(seed: u64) -> usize {
  let mut rng = rng_of(seed, 0, false);
  match rng.below(4) {
    0 => 0,
    1 => rng.size(200, 2_000),
    _ => rng.size(2_000, 40_000),
  }
}

#[test]
fn sixteen_calls_of_1_mib_pass_the_least_windows() {
  for seed in seeds(3) {
    let script = Script {
      gives: |_, _, _| vec![1_024 * KIB],
      is_lazy: never,
      quits: never,
    };
    let mut server = least(Limits::SERVER);
    server.calls = 16;
    let mut run = Run::new(seed, least(Limits::CLIENT), server, 65_536, script);
    run.goes(16);
    run.all_done();
    run.nothing_waits();
  }
}

#[test]
fn a_call_that_nobody_reads_holds_one_item_and_one_room_and_1000_others_end() {
  for seed in seeds(2) {
    // By its seed the one is a request or an answer.
    const fn is_it(seed: u64, call: u64, answers: bool) -> bool {
      call == 2 && answers == seed.is_multiple_of(2)
    }
    let script = Script {
      gives: |seed, call, answers| {
        if is_it(seed, call, !answers) {
          return vec![100 * KIB; 50];
        }
        vec![rng_of(seed, call, answers).size(0, 300)]
      },
      is_lazy: is_it,
      quits: never,
    };
    let server = Limits {
      calls: 1_001,
      ..still(Limits::SERVER)
    };
    let mut run = Run::new(seed, still(Limits::CLIENT), server, 20_000, script);
    run.goes(1_001);
    run.all_done();
    let (holds, sends) = if seed.is_multiple_of(2) {
      (run.server.holds(2), &run.client.talks[&2])
    } else {
      (run.client.holds(2), &run.server.talks[&2])
    };
    assert!(
      holds <= 100 * KIB + Limits::SERVER.room as usize,
      "seed {seed}: {holds}"
    );
    assert!(holds >= 250 * KIB, "seed {seed}: {holds}");
    assert!(sends.is_full, "seed {seed}");
  }
}

fn items_of(seed: u64, call: u64, answers: bool, most: usize, many: usize) -> Vec<usize> {
  let mut rng = rng_of(seed, call, answers);
  let many = rng.size(1, many);
  (0..many).map(|_| rng.size(0, most)).collect()
}

/// One of its two sides gives such a call up.
fn is_given_up(seed: u64, call: u64, answers: bool, of_100: u64) -> bool {
  let mut rng = rng_of(!seed, call, false);
  rng.below(100) < of_100 && rng.one_in(2) == answers
}

#[test]
fn calls_that_are_given_up_anywhere_take_no_room_with_them() {
  const LAST: u64 = 2 * 24;
  for seed in seeds(60) {
    let script = Script {
      gives: |seed, call, answers| match call {
        // Behind them all comes one that needs more than every window has.
        LAST.. if call > LAST => vec![320 * KIB],
        _ => items_of(seed, call, answers, 16 * KIB, 20),
      },
      is_lazy: never,
      quits: |seed, call, answers| call <= LAST && is_given_up(seed, call, answers, 60),
    };
    let (client, server) = (least(Limits::CLIENT), least(Limits::SERVER));
    let mut run = Run::new(seed, client, server, cut_of(seed), script);
    run.goes(24);
    run.goes(1);
    run.all_done();
    run.nothing_waits();
  }
}

#[test]
fn whoever_is_told_full_is_told_again() {
  let mut fulls = [0, 0];
  for seed in seeds(60) {
    let script = Script {
      gives: |seed, call, answers| items_of(seed, call, answers, 40 * KIB, 12),
      is_lazy: never,
      quits: |seed, call, answers| is_given_up(seed, call, answers, 40),
    };
    let few = |limits| Limits {
      given: 20 * 1_024,
      given_of_all: 50 * 1_024,
      ..least(limits)
    };
    let (client, server) = (few(Limits::CLIENT), few(Limits::SERVER));
    let mut run = Run::new(seed, client, server, cut_of(seed), script);
    run.goes(12);
    run.all_done();
    run.nothing_waits();
    fulls[0] += run.client.fulls;
    fulls[1] += run.server.fulls;
  }
  if seeds(60).count() >= 60 {
    assert!(fulls.iter().all(|told| *told > 100), "{fulls:?}");
  }
}

#[test]
fn nobody_waits_but_for_his_own_program() {
  for seed in seeds(40) {
    fn most(seed: u64, call: u64, answers: bool) -> usize {
      let sizes = [0, 1, 100, 5_000, 70 * KIB, 200 * KIB];
      sizes[rng_of(seed, !call, answers).size(0, 5)]
    }
    let script = Script {
      gives: |seed, call, answers| items_of(seed, call, answers, most(seed, call, answers), 30),
      is_lazy: |seed, call, answers| rng_of(!seed, !call, answers).below(100) < 20,
      quits: never,
    };
    let (client, server) = (least(Limits::CLIENT), least(Limits::SERVER));
    let mut run = Run::new(seed, client, server, cut_of(seed), script);
    run.goes(14);
    run.all_done();
    for &number in run.client.talks.keys() {
      let most_held = |answers| most(seed, number, answers) + LEAST as usize;
      assert!(
        run.client.holds(number) <= most_held(true),
        "seed {seed}: {number}"
      );
      if run.server.talks.contains_key(&number) {
        assert!(
          run.server.holds(number) <= most_held(false),
          "seed {seed}: {number}"
        );
      }
    }
  }
}
