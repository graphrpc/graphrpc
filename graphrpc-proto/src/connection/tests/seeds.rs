//! Two machines on a pipe that a seed cuts, delays, holds up and breaks.
//!
//! A run is made of its seed and nothing else. To see one again: `GRAPHRPC_SEED=<seed>`, and more of
//! them: `GRAPHRPC_SEEDS=<how many>`.

use core::time::Duration;
use std::{collections::VecDeque, vec, vec::Vec};

use crate::{
  Budget, Client, ClientOptions, End, Ended, Ending, Event, Input, Left, Limits, Out, PipeKind,
  Role, Server, ServerOptions, Then, Took,
  connection::{
    life::Next,
    marks::{LIFE_MARKS, MARKS},
    owed::MOST_USELESS,
  },
  frame::{Form, Header, Kind, Number, PIPE_PREFACE, Side},
  record::{AwayWords, Code, Failure},
};

use super::{FLAVORS, Refusing, SCHEMA, Tried, at, hex};

/// SplitMix64.
pub(super) struct Rng(pub(super) u64);

impl Rng {
  fn next(&mut self) -> u64 {
    self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = self.0;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
  }

  /// A number below `most`, which is not 0.
  pub(super) fn below(&mut self, most: u64) -> u64 {
    self.next() % most
  }

  pub(super) fn size(&mut self, from: usize, to: usize) -> usize {
    from + self.below((to - from + 1) as u64) as usize
  }

  pub(super) fn one_in(&mut self, many: u64) -> bool {
    self.below(many) == 0
  }

  pub(super) fn millis(&mut self, most: u64) -> Duration {
    Duration::from_millis(self.below(most + 1))
  }
}

/// What was offered has to wait, all of it.
const NOT_YET: Took = Took {
  octets: 0,
  then: Then::NotYet,
};

/// What lies on the pipe in one direction.
enum Piece {
  Octets(Vec<u8>),
  Border,
  End,
}

/// One direction of the pipe.
#[derive(Default)]
struct Line {
  /// Each piece with the moment at which it arrives, in their order.
  way: VecDeque<(Duration, Piece)>,
  /// Whatever is written vanishes, and the writer does not see it.
  is_dead: bool,
  /// All that was ever written, for whoever looks at the end.
  said: Vec<u8>,
}

/// How a carrier goes on when its machine has said how it ends.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Carrier {
  Runs,
  /// It reads on, and throws away what comes.
  LingersUntil(Duration),
  Ended,
}

/// One end: a machine, its carrier, and its program.
struct Peer<R: Role> {
  tried: Tried<R, Refusing>,
  carrier: Carrier,
  /// The machine takes nothing before something else was called.
  is_held: bool,
  /// Until then the carrier takes nothing.
  full_until: Duration,
  /// Until then nothing is read.
  deaf_until: Duration,
  events: Vec<Event>,
  /// How the carrier was told to end, if it was.
  how: Option<Ending>,
  /// The state behind each step, if anybody wants to know.
  digests: Option<Vec<u64>>,
  marks: u128,
}

impl<R: Role> Peer<R> {
  fn new(
    options: R::Options<'_>,
    kind: PipeKind,
    parts: Refusing,
    is_watched: bool,
  ) -> Option<Self> {
    Some(Self {
      tried: Tried::new(options, kind, parts).ok()?,
      carrier: Carrier::Runs,
      is_held: false,
      full_until: Duration::ZERO,
      deaf_until: Duration::ZERO,
      events: vec![],
      how: None,
      digests: is_watched.then(Vec::new),
      marks: 0,
    })
  }

  fn runs(&self) -> bool {
    self.carrier == Carrier::Runs
  }

  /// A frame is half written.
  fn is_writing(&self) -> bool {
    self.tried.conn.form.writer.is_writing()
  }

  /// Behind every call: the rules of the machine, and what it is.
  fn look(&mut self) {
    self.tried.conn.check().unwrap();
    self.marks |= self.tried.conn.marks();
    if let Some(digests) = &mut self.digests {
      digests.push(self.tried.conn.digest());
    }
  }

  fn end(&mut self, now: Duration, why: End) {
    if self.carrier != Carrier::Ended {
      self.carrier = Carrier::Ended;
      assert_eq!(self.tried.conn.end(now, why), Ended::Done);
      self.look();
    }
  }

  /// Offers the first of these octets, and leaves those that were not taken.
  fn offer(&mut self, now: Duration, octets: &mut Vec<u8>, some: usize) {
    let conn = &mut self.tried.conn;
    let took = conn.input(now, Input::Octets(&mut octets[..some].to_vec()));
    octets.drain(..took.octets);
    match took.then {
      Then::More => assert_eq!(took.octets, some),
      Then::NotYet => {
        // Whoever offers the rest again at once gets the same answer, and has changed nothing.
        let before = conn.digest();
        let again = conn.input(
          now,
          Input::Octets(&mut octets[..some - took.octets].to_vec()),
        );
        assert_eq!(again, NOT_YET);
        assert_eq!(conn.digest(), before);
      }
      Then::Never => octets.clear(),
    }
    self.is_held = took.then == Then::NotYet;
    self.look();
  }

  /// Offers once more what the machine has held back, and nothing behind it. If that still has to
  /// wait, nothing has changed but the time.
  fn offer_again(&mut self, now: Duration, octets: &mut Vec<u8>) {
    let conn = &mut self.tried.conn;
    conn.life.tick(now);
    conn.settle();
    let seen = conn.form.seen;
    if seen == 0 || !conn.life.is_reading() {
      return;
    }

    let before = conn.digest();
    let took = conn.input(now, Input::Octets(&mut octets[..seen].to_vec()));
    if took == NOT_YET {
      assert_eq!(conn.digest(), before);
    }
    octets.drain(..took.octets);
    self.is_held = took.then == Then::NotYet;
    if took.then == Then::Never {
      octets.clear();
    }
    self.look();
  }

  /// Reads what has arrived, in any cut.
  fn read(&mut self, now: Duration, rng: &mut Rng, line: &mut Line) {
    while self.carrier != Carrier::Ended
      && self.deaf_until <= now
      && !(self.is_held && self.runs())
      && let Some((arrives, piece)) = line.way.front_mut()
      && *arrives <= now
    {
      let is_done = match piece {
        // A carrier that lingers throws away what comes.
        _ if !self.runs() => {
          if matches!(piece, Piece::End) {
            line.way.clear();
            return self.end(now, End::Closed);
          }
          true
        }
        Piece::Octets(octets) => {
          self.offer_again(now, octets);
          if !octets.is_empty() {
            let some = match rng.below(4) {
              0 => 1,
              1 => rng.size(1, octets.len()),
              _ => octets.len(),
            };
            self.offer(now, octets, some);
          }
          octets.is_empty()
        }
        Piece::Border => {
          let _ = self.tried.conn.input(now, Input::Border);
          self.look();
          true
        }
        Piece::End => {
          assert_eq!(self.tried.conn.input(now, Input::End).then, Then::Never);
          self.look();
          true
        }
      };
      if is_done {
        line.way.pop_front();
      }
      if rng.one_in(4) {
        return;
      }
    }
  }

  /// Wakes the machine when it is time, or a little before or behind that.
  fn wake(&mut self, now: Duration) {
    if self.runs() && self.tried.conn.due().is_some_and(|due| due <= now) {
      self.tried.conn.run(now);
      self.is_held = false;
      self.look();
    }
  }

  /// Takes what the machine has to say, into places of every size.
  fn write(&mut self, now: Duration, rng: &mut Rng, kind: PipeKind, line: &mut Line) {
    while self.runs() {
      let room = match kind {
        _ if self.full_until > now => 0,
        PipeKind::Messages => 32_768,
        PipeKind::Octets => match rng.below(4) {
          0 => 0,
          1 => rng.size(1, 8),
          2 => rng.size(1, 200),
          _ => 20_000,
        },
      };
      let mut place = vec![0; room];
      let mut out = Out::new(&mut place);
      let left = self.tried.conn.output(now, &mut out);
      let written = out.written();
      self.look();
      self.is_held = false;

      let arrives = now + rng.millis(40);
      let arrives = line
        .way
        .back()
        .map_or(arrives, |(last, _)| arrives.max(*last));
      if written > 0 {
        place.truncate(written);
        line.said.extend(&place);
        if !line.is_dead {
          line.way.push_back((arrives, Piece::Octets(place)));
          if kind == PipeKind::Messages {
            line.way.push_back((arrives, Piece::Border));
          }
        }
      }
      match left {
        Left::End(how) => {
          self.how = Some(how);
          // It says so as often as it is asked.
          assert_eq!(self.tried.conn.output(now, &mut Out::new(&mut [])), left);
          assert_eq!(self.tried.conn.due(), None);
          if !line.is_dead {
            line.way.push_back((arrives, Piece::End));
          }
          match how {
            Ending::Linger => self.carrier = Carrier::LingersUntil(now + at(5)),
            Ending::Close => self.end(now, End::Closed),
            Ending::Abort => self.end(now, End::Broken),
          }
        }
        Left::Nothing => return,
        Left::More if room == 0 || rng.one_in(2) => return,
        Left::More => {}
      }
    }
    if let Carrier::LingersUntil(until) = self.carrier
      && until <= now
    {
      self.end(now, End::Closed);
    }
  }

  fn leave(&mut self, now: Duration, until: Duration, code: Code, words: &Words) {
    self.tried.conn.away(now, until, code, &words.said());
    self.is_held = false;
    self.look();
  }

  fn poll(&mut self) -> Vec<Event> {
    let events: Vec<Event> = core::iter::from_fn(|| self.tried.conn.poll()).collect();
    self.events.extend(&events);
    self.look();
    events
  }

  /// When something happens here by itself.
  fn next(&self, now: Duration, line: &Line) -> Option<Duration> {
    let reads = match self.carrier {
      Carrier::Ended => None,
      Carrier::Runs if self.is_held => None,
      _ => line
        .way
        .front()
        .map(|(arrives, _)| (*arrives).max(self.deaf_until)),
    };
    let lingers = match self.carrier {
      Carrier::LingersUntil(until) => Some(until),
      _ => None,
    };
    let due = self.tried.conn.due();
    let writes = match self.tried.conn.life.left(self.is_writing()) {
      Left::Nothing => None,
      Left::More => Some(self.full_until.max(now)),
      Left::End(_) => Some(now),
    };
    let runs = [due, writes].into_iter().filter(|_| self.runs());
    [reads, lingers].into_iter().chain(runs).flatten().min()
  }
}

/// What a run has come to.
#[derive(Debug, Eq, PartialEq)]
struct Run {
  /// What the client had asked and what it had been told were compared.
  was_compared: bool,
  client: Vec<Event>,
  server: Vec<Event>,
  digests: Vec<u64>,
  marks: u128,
}

/// `is_watched`: the state is looked at behind every step.
fn run(seed: u64, is_watched: bool) -> Run {
  let mut rng = Rng(seed);
  let kind = if rng.one_in(3) {
    PipeKind::Messages
  } else {
    PipeKind::Octets
  };
  let budget = Budget::new(usize::MAX);
  let parts = |rng: &mut Rng, tight: bool| {
    let refuses = rng.one_in(3).then(|| rng.size(1, 9));
    Refusing::with_tight(budget.clone(), refuses, tight)
  };

  let mut quiet = |limits: Limits| Limits {
    quiet: at([0, 5, 25, 25, 25, 25, 25, 25][rng.size(0, 7)]),
    ..limits
  };
  let (of_client, of_server) = (quiet(Limits::CLIENT), quiet(Limits::SERVER));
  let asks_often = of_client.quiet.min(of_server.quiet) == Duration::ZERO;
  let who = vec![b'w'; rng.size(0, 60)];
  let client = Peer::<Client>::new(
    ClientOptions {
      limits: of_client,
      flavor: if rng.one_in(40) {
        &b"cbor/1"[..]
      } else {
        &b"groto/1"[..]
      },
      who: Some(&who),
      schema: None,
    },
    kind,
    parts(&mut rng, false),
    is_watched,
  );
  let server = Peer::<Server>::new(
    ServerOptions {
      limits: of_server,
      flavors: FLAVORS,
      schema: Some(SCHEMA),
      busy_after: rng.one_in(2).then_some(200),
    },
    kind,
    parts(&mut rng, true),
    is_watched,
  );
  let (Some(mut client), Some(mut server)) = (client, server) else {
    return Run {
      was_compared: false,
      client: vec![],
      server: vec![],
      digests: vec![],
      marks: 0,
    };
  };

  let mut up = Line::default();
  let mut down = Line::default();
  let mut now = Duration::ZERO;
  // When the server's program says yes or no.
  let mut answers_at: Option<Duration> = None;
  let mut caller = Caller::default();
  let mut is_answered = false;
  // Who has said that it leaves in order. In every other run it loses its patience.
  let is_patient = rng.one_in(2);
  let mut client_leaves = false;
  let mut server_leaves = false;
  // From then on somebody leaves soon.
  let last = if asks_often { at(40) } else { at(200) };
  let mut was_compared = false;
  let mut compares_at = at(30);
  // Now and then a client goes before it has said anything, or its way is shut from the beginning.
  match rng.below(50) {
    0 => client.leave(now, now, Code::DONE, &words_of(&mut rng)),
    1 => client.full_until = rng.millis(20_000),
    _ => {}
  }

  for step in 0.. {
    assert!(step < 200_000, "it comes to no end");
    if client.carrier == Carrier::Ended && server.carrier == Carrier::Ended {
      break;
    }

    // ---- the pipe
    if rng.one_in(3_000) {
      client.end(now, End::Broken);
      server.end(now, End::Broken);
      continue;
    }
    if rng.one_in(3_000) {
      up.is_dead = true;
      down.is_dead = true;
    }
    if rng.one_in(120) {
      let long = if rng.one_in(4) { 45_000 } else { 2_000 };
      let until = now + rng.millis(long);
      match rng.below(4) {
        0 => client.full_until = until,
        1 => server.full_until = until,
        2 => client.deaf_until = until,
        _ => server.deaf_until = until,
      }
    }

    // ---- the carriers, in any order
    for _ in 0..rng.size(1, 6) {
      match rng.below(6) {
        0 => client.read(now, &mut rng, &mut down),
        1 => server.read(now, &mut rng, &mut up),
        2 => client.wake(now),
        3 => server.wake(now),
        4 => client.write(now, &mut rng, kind, &mut up),
        _ => server.write(now, &mut rng, kind, &mut down),
      }
    }
    assert!(
      is_answered || down.said.is_empty() || !server.runs() || !server.tried.conn.life.is_reading()
    );

    // ---- the programs, before time goes on
    for event in client.poll() {
      if let Event::Away(_) = event {
        let words = client.tried.conn.their_away().unwrap();
        assert!(
          words
            .text()
            .is_none_or(|text| text == "x".repeat(text.len()))
        );
      }
    }
    for event in server.poll() {
      if event == Event::Hello {
        let hello = server.tried.conn.hello().unwrap();
        assert_eq!(hello.who, Some(&who[..]));
        let long = if rng.one_in(8) { 60_000 } else { 300 };
        answers_at = Some(now + rng.millis(long));
      }
    }
    if answers_at.is_some_and(|answers| answers <= now) {
      answers_at = None;
      is_answered = true;
      server.is_held = false;
      if rng.one_in(8) {
        let words = words_of(&mut rng);
        server
          .tried
          .conn
          .refuse(now, Code::UNAUTHENTICATED, &words.said());
      } else {
        let until = rng.one_in(4).then(|| rng.millis(90_000));
        server.tried.conn.accept(now, until);
      }
      server.look();
    }
    // It leaves at any moment, and more often at one at which something of its own waits.
    let owes = server.tried.conn.life.next_small().is_some();
    let is_full = server.full_until > now;
    let seldom = match (owes, now >= last) {
      (true, _) if is_full => 20,
      (_, true) => 40,
      (true, false) => 100,
      (false, false) => 1_500,
    };
    if rng.one_in(seldom) {
      let code = match rng.below(12) {
        0 => Code::SILENT,
        1..5 => Code::INTERNAL,
        _ => Code::DONE,
      };
      let until = now + rng.millis(3_000);
      let words = words_of(&mut rng);
      if !owes && rng.one_in(2) {
        client.leave(now, until, code, &words);
        client_leaves = code == Code::DONE;
      } else {
        server.leave(now, until, code, &words);
        server_leaves = code == Code::DONE;
        is_answered = true;
      }
    }
    // More often when its first `AWAY` has begun and something waits behind that.
    let waits = server.tried.conn.life.next_small();
    let is_behind = waits.is_some_and(|next| next != Next::Away);
    if server_leaves && !is_patient && rng.one_in(if is_behind { 2 } else { 10 }) {
      server.leave(now, now, Code::INTERNAL, &words_of(&mut rng));
    }
    if client_leaves && !is_patient && rng.one_in(10) {
      client.leave(now, now, Code::INTERNAL, &words_of(&mut rng));
    }

    // ---- frames that the machine cannot send yet, between two that it has written
    if rng.one_in(6) && client.runs() && !client.is_writing() {
      let has_begun = up.said.len() > PIPE_PREFACE.len();
      if has_begun && client.tried.conn.life.is_reading() && client.full_until <= now {
        let octets = caller.says(&mut rng);
        client
          .tried
          .conn
          .life
          .has_opened(Number::new(caller.call()).unwrap());
        up.said.extend(&octets);
        let arrives = up.way.back().map_or(now, |(last, _)| *last);
        if !up.is_dead {
          up.way.push_back((arrives, Piece::Octets(octets)));
          if kind == PipeKind::Messages {
            up.way.push_back((arrives, Piece::Border));
          }
        }
      }
    }

    // When all has been read and nothing waits, every call has its answer, and every `PING`.
    let rests = server.tried.conn.life.is_reading()
      && server.tried.conn.life.left(server.is_writing()) == Left::Nothing;
    if now >= compares_at && is_answered && rests && up.way.is_empty() && !up.is_dead {
      was_compared = true;
      compares_at = now + at(30);
      let asked = frames(&up.said, Side::Client, kind);
      let told = frames(&down.said, Side::Server, kind);
      let numbers = |frames: &[(Kind, u64)], kind| -> Vec<u64> {
        let of_kind = frames.iter().filter(|frame| frame.0 == kind);
        of_kind.map(|frame| frame.1).collect()
      };
      assert_eq!(numbers(&asked, Kind::Open), numbers(&told, Kind::Fail));
      assert_eq!(numbers(&asked, Kind::Ping), numbers(&told, Kind::Pong));
    }

    // ---- time: on to what happens next, or a little beyond
    let next = [
      client.next(now, &down),
      server.next(now, &up),
      answers_at,
      Some(last).filter(|last| *last > now),
    ]
    .into_iter()
    .flatten()
    .min()
    .unwrap_or(now);
    if next > now && rng.one_in(2) {
      now = if rng.one_in(3) {
        next + rng.millis(500)
      } else {
        next
      };
    } else if next <= now && rng.one_in(8) {
      now += rng.millis(20);
    }
  }

  let _ = client.poll();
  let _ = server.poll();
  for (events, how) in [(&client.events, client.how), (&server.events, server.how)] {
    let closed = events
      .iter()
      .filter(|event| matches!(event, Event::Closed(_)));
    assert_eq!(closed.count(), 1, "{events:?}");
    assert!(matches!(events.last(), Some(Event::Closed(_))));
    let hellos = events.iter().filter(|event| **event == Event::Hello);
    assert!(hellos.count() <= 1);
    // `SILENT` has one end, whoever has said it here.
    let is_theirs = events.contains(&Event::Away(Code::SILENT));
    if events.contains(&Event::Closed(Code::SILENT)) && !is_theirs {
      assert!(matches!(how, None | Some(Ending::Abort)), "{how:?}");
    }
    // Two machines never find that a rule is broken which nobody has broken, and are never cut for
    // the signs of life that they ask for.
    if !caller.has_broken_a_rule {
      assert!(!events.contains(&Event::Closed(Code::PROTOCOL)));
    }
    if !caller.has_wasted {
      assert!(!events.contains(&Event::Closed(Code::FLOOD)));
    }
  }
  look_at(&frames(&up.said, Side::Client, kind), Side::Client);
  look_at(&frames(&down.said, Side::Server, kind), Side::Server);

  let run = Run {
    was_compared,
    marks: client.marks | server.marks,
    digests: [client.digests, server.digests]
      .into_iter()
      .flatten()
      .flatten()
      .collect(),
    client: client.events,
    server: server.events,
  };
  drop((client.tried, server.tried));
  assert_eq!(budget.taken(), 0);
  run
}

/// The words of an `AWAY`, if there are any.
struct Words(Option<Vec<u8>>);

fn words_of(rng: &mut Rng) -> Words {
  Words(rng.one_in(2).then(|| vec![b'x'; rng.size(0, 90)]))
}

impl Words {
  fn said(&self) -> AwayWords<'_> {
    AwayWords {
      text: self.0.as_deref(),
      ..AwayWords::default()
    }
  }
}

/// The frames of a client that knows more than this machine, and now and then a broken one.
#[derive(Default)]
struct Caller {
  /// How many numbers it has given to calls.
  calls: u64,
  has_broken_a_rule: bool,
  /// Frames without a use.
  has_wasted: bool,
}

impl Caller {
  /// The number of its latest call.
  fn call(&self) -> u64 {
    2 * self.calls
  }

  /// A frame for that call.
  fn frame(&self, kind: u8, body: &[u8]) -> Vec<u8> {
    let mut octets = vec![kind];
    let mut number = self.call();
    while number > 0x7f {
      octets.push(number as u8 | 0x80);
      number >>= 7;
    }
    octets.push(number as u8);
    octets.push(body.len() as u8);
    octets.extend(body);
    octets
  }

  fn says(&mut self, rng: &mut Rng) -> Vec<u8> {
    let mut octets = vec![];
    match rng.below(40) {
      // Calls with a request, some of them with a long head.
      0..12 => {
        for _ in 0..rng.size(1, 30) {
          self.calls += rng.below(3).max(1);
          let mut head = hex("0804 10b0ea01");
          if rng.one_in(4) {
            head.extend(hex("3228"));
            head.extend([b'f'; 40]);
          }
          octets.extend(self.frame(2, &head));
          octets.extend(self.frame(5, &hex("02080714")));
        }
      }
      // What is said for a call that is over: room, an item, a stop.
      12..18 if self.calls > 0 => {
        self.has_wasted = true;
        octets.extend(self.frame(9, &hex("808008")));
        octets.extend(self.frame(4, &[]));
        octets.extend(self.frame(8, &[0]));
      }
      // `PING`s, one or many.
      18..24 => {
        self.has_wasted = true;
        for _ in 0..rng.size(1, 40) {
          octets.extend(hex("0f0008 0900000000000000"));
        }
      }
      // Kinds that are passed over.
      24..34 => {
        self.has_wasted = true;
        octets.extend(hex("920703 010203 ff00 00"));
      }
      34 if rng.one_in(4) => {
        self.has_wasted = true;
        for _ in 0..1_100 {
          octets.extend(hex("9200 00"));
        }
      }
      // More calls than refusals can wait.
      36 if rng.one_in(4) => {
        for _ in 0..1_100 {
          self.calls += 1;
          octets.extend(self.frame(2, &hex("0804")));
        }
      }
      // A body that is too long.
      35 if rng.one_in(8) => {
        self.has_broken_a_rule = true;
        octets.extend(hex("0402 818001"));
      }
      _ => octets.extend(hex("090004 80808001")),
    }
    octets
  }
}

/// The frames that one side has said: the kind and the number of each, but for a last one that is not
/// whole.
fn frames(said: &[u8], side: Side, kind: PipeKind) -> Vec<(Kind, u64)> {
  let mut rest = said;
  if kind == PipeKind::Octets {
    let front = rest.len().min(PIPE_PREFACE.len());
    assert_eq!(rest[..front], PIPE_PREFACE[..front]);
    rest = &rest[front..];
  }

  let mut frames = vec![];
  let mut refused = 0;
  while let Some((header, len)) = match Header::read(rest, Form::Pipe) {
    // The broken one of `Caller`.
    Err(_) if side == Side::Client => None,
    read => read.unwrap(),
  } {
    let end = len + header.length() as usize;
    if rest.len() < end {
      assert_eq!(kind, PipeKind::Octets, "a message with a frame that is cut");
      break;
    }
    let number = header.number().unwrap().get();
    if header.kind() == Kind::Fail {
      // Each refusal says that nothing has begun, and they go in the order of their calls.
      let failure = Failure::read(&rest[len..end]).unwrap();
      assert!(failure.not_begun);
      assert!(number > refused);
      refused = number;
    }
    frames.push((header.kind(), number));
    rest = &rest[end..];
  }
  frames
}

/// Looks at all that one side has said: it begins and ends as it may.
fn look_at(frames: &[(Kind, u64)], side: Side) {
  let many = |kind| frames.iter().filter(|frame| frame.0 == kind).count();
  if let Some((first, _)) = frames.first() {
    assert!(*first == Kind::Hello || side == Side::Server && *first == Kind::Away);
    assert_eq!(many(Kind::Hello), usize::from(*first == Kind::Hello));
    // Behind an `AWAY` in place of a `HELLO` nothing goes any more.
    assert!(*first == Kind::Hello || frames.len() == 1);
  }
  assert!(many(Kind::Away) <= 2);
}

/// The seeds of this run of the tests.
pub(super) fn seeds() -> core::ops::Range<u64> {
  let number = |name| std::env::var(name).ok()?.parse().ok();
  if let Some(seed) = number("GRAPHRPC_SEED") {
    return seed..seed + 1;
  }
  0..number("GRAPHRPC_SEEDS").unwrap_or(2_000)
}

/// Says which seed it was when a run fails.
pub(super) struct Seed(pub(super) u64);

impl Drop for Seed {
  fn drop(&mut self) {
    if std::thread::panicking() {
      std::eprintln!("to see it again: GRAPHRPC_SEED={}", self.0);
    }
  }
}

#[test]
fn life_from_a_seed() {
  let mut taken = vec![0u64; MARKS.len()];
  let mut in_order = 0;
  let mut compared = 0;
  for seed in seeds() {
    let _seed = Seed(seed);
    let one = run(seed, false);
    for (bit, taken) in taken.iter_mut().enumerate() {
      *taken += (one.marks >> bit & 1) as u64;
    }
    if one.client.last() == Some(&Event::Closed(Code::DONE)) {
      in_order += 1;
    }
    compared += u64::from(one.was_compared);
    // The same seed is the same run, to the last number of the state.
    if seed % 32 == 0 {
      let (one, other) = (run(seed, true), run(seed, true));
      assert!(!one.digests.is_empty() || one.client.is_empty());
      assert_eq!(one, other);
    }
  }

  std::println!("{in_order:>7} came to an end in order");
  std::println!("{compared:>7} were compared: every call and every PING had its answer");
  for (mark, taken) in MARKS.iter().zip(&taken) {
    std::println!("{taken:>7} {mark}");
  }
  if seeds().count() >= 2_000 {
    assert!(in_order > 200, "{in_order} runs came to an end in order");
    assert!(compared > 200, "{compared} runs were compared");
    assert!(
      !taken[..LIFE_MARKS].contains(&0),
      "no seed has taken one of the rare ways"
    );
  }
}

/// Octets that no peer would send: any at all, or right ones with some of them changed.
fn strange_octets(rng: &mut Rng) -> Vec<u8> {
  let mut octets = match rng.below(3) {
    0 => vec![],
    _ => hex(super::CLIENT_FIRST),
  };
  let mut caller = Caller::default();
  for _ in 0..rng.size(0, 6) {
    octets.extend(caller.says(rng));
  }
  for _ in 0..rng.size(0, 40) {
    octets.push(rng.next() as u8);
  }
  for _ in 0..rng.size(0, 3) {
    if !octets.is_empty() {
      let place = rng.size(0, octets.len() - 1);
      octets[place] ^= 1 << rng.below(8);
    }
  }
  octets
}

#[test]
fn octets_from_a_seed() {
  for seed in seeds() {
    let _seed = Seed(seed);
    let mut rng = Rng(seed);
    let octets = strange_octets(&mut rng);
    let budget = Budget::new(usize::MAX);
    let mut server = Tried::<Server, Refusing>::new(
      super::server_options(),
      PipeKind::Octets,
      Refusing::new(budget.clone(), None),
    )
    .unwrap();
    let mut rest = &octets[..];
    let mut now = Duration::ZERO;
    while !rest.is_empty() {
      let some = rng.size(1, rest.len());
      let took = server.offer(now, &rest[..some]);
      rest = &rest[took.octets..];
      for event in server.events() {
        if event == Event::Hello {
          server.conn.accept(now, None);
        }
      }
      let _ = server.says(now);
      if took.then == Then::Never {
        break;
      }
      now += rng.millis(30);
    }
    let _ = server.hears_end(now);
    assert!(matches!(server.events().last(), Some(Event::Closed(_))));
    drop(server);
    assert_eq!(budget.taken(), 0);
  }
}

/// One moment at a server: what arrives, and how much room there is for its answer.
struct Moment {
  now: Duration,
  octets: Vec<u8>,
  room: usize,
}

/// These octets, spread over some time. Between two of them everybody may have been silent for long.
fn spread(rng: &mut Rng, octets: &[u8]) -> Vec<Moment> {
  let mut moments = vec![];
  let mut now = Duration::ZERO;
  let mut rest = octets;
  while !rest.is_empty() || moments.len() < 3 {
    let (octets, behind) = rest.split_at(rng.size(0, rest.len()));
    rest = behind;
    moments.push(Moment {
      now,
      octets: octets.to_vec(),
      room: [0, 5, 11, 300, 40_000, 40_000][rng.size(0, 5)],
    });
    now += match rng.below(8) {
      0 | 1 => at(18) + rng.millis(4_000),
      2 => rng.millis(9_000),
      _ => rng.millis(40),
    };
  }
  moments
}

/// What a server says and tells at one moment, how it goes on, and as long as it reads, all that it
/// knows then.
type Said = (Vec<u8>, Vec<Event>, Left, Option<u64>);

/// What a server makes of what arrives, when it is offered in pieces of the lengths that `cut` says.
/// Its program says yes, or nothing at all.
///
/// Whatever has arrived is offered at once: when a part of it has to wait, with more behind it.
fn told(moments: &[Moment], says_yes: bool, mut cut: impl FnMut(usize) -> usize) -> Vec<Said> {
  let mut server = super::new_server();
  let mut lying = vec![];
  let mut said = vec![];
  for moment in moments {
    let now = moment.now;
    lying.extend(&moment.octets);
    let mut offered = 0;
    while offered < lying.len() {
      offered += cut(lying.len() - offered);
      let took = server.offer(now, &lying[..offered]);
      lying.drain(..took.octets);
      offered -= took.octets;
      if took.then == Then::Never {
        lying.clear();
      }
    }
    if server.conn.due().is_some_and(|due| due <= now) {
      server.run(now);
    }

    let events = server.events();
    if says_yes && events.contains(&Event::Hello) {
      server.conn.accept(now, None);
    }
    let (octets, left) = server.output(now, moment.room);
    let reads = server.conn.life.is_reading();
    let state = reads.then(|| server.conn.digest());
    said.push((octets, events, left, state));
  }
  said
}

#[test]
fn the_same_in_every_cut() {
  let mut refused = 0;
  for seed in seeds() {
    let _seed = Seed(seed);
    let mut rng = Rng(seed);
    let octets = strange_octets(&mut rng);
    let moments = spread(&mut rng, &octets);
    for says_yes in [true, false] {
      let whole = told(&moments, says_yes, |rest| rest);
      let most = rng.size(1, 40);
      let cut = told(&moments, says_yes, |rest| rng.size(1, rest.min(most)));
      for (moment, (cut, whole)) in cut.iter().zip(&whole).enumerate() {
        assert_eq!(cut, whole, "at moment {moment}");
      }

      // Behind a gate that stays shut nothing is said but a refusal, in place of the `HELLO`.
      let said: Vec<u8> = whole.iter().flat_map(|said| said.0.clone()).collect();
      if !says_yes && said.len() > PIPE_PREFACE.len() {
        let kinds = frames(&said, Side::Server, PipeKind::Octets);
        assert!(kinds.len() <= 1 && !kinds.iter().any(|frame| frame.0 != Kind::Away));
        refused += 1;
      }
    }
  }
  assert!(refused > 0 || seeds().count() < 2_000);
}

/// Two machines with nothing to say but signs of life, for an hour of their time, on a way that takes
/// so long in each direction. Gives how many `PING`s each side has sent.
fn an_hour(quiet: [Duration; 2], way: Duration) -> [usize; 2] {
  let mut client = Tried::<Client>::new(
    ClientOptions {
      limits: Limits {
        quiet: quiet[0],
        ..Limits::CLIENT
      },
      ..super::client_options()
    },
    PipeKind::Octets,
    super::plain(),
  )
  .unwrap();
  let mut server = Tried::<Server>::new(
    ServerOptions {
      limits: Limits {
        quiet: quiet[1],
        ..Limits::SERVER
      },
      ..super::server_options()
    },
    PipeKind::Octets,
    super::plain(),
  )
  .unwrap();

  let (mut up, mut down) = (VecDeque::new(), VecDeque::new());
  let (mut from_client, mut from_server) = (vec![], vec![]);
  let mut now = Duration::ZERO;
  for step in 0.. {
    assert!(step < 100_000, "it does not get on");
    while up.front().is_some_and(|(arrives, _)| *arrives <= now) {
      let (_, octets): (_, Vec<u8>) = up.pop_front().unwrap();
      server.hears(now, &octets);
    }
    while down.front().is_some_and(|(arrives, _)| *arrives <= now) {
      let (_, octets): (_, Vec<u8>) = down.pop_front().unwrap();
      client.hears(now, &octets);
    }
    client.run(now);
    server.run(now);
    for event in server.events() {
      assert_eq!(event, Event::Hello);
      server.conn.accept(now, None);
    }
    assert!(client.events().iter().all(|event| *event == Event::Hello));

    let said = client.says(now);
    if !said.is_empty() {
      from_client.extend(&said);
      up.push_back((now + way, said));
    }
    let said = server.says(now);
    if !said.is_empty() {
      from_server.extend(&said);
      down.push_back((now + way, said));
    }
    // Nobody ever spends more than comes back.
    for left in [
      client.conn.life.patience_left(),
      server.conn.life.patience_left(),
    ] {
      assert!(left >= MOST_USELESS - 1, "{left} at {now:?}");
    }

    let arrives = [&up, &down].map(|way| way.front().map(|(arrives, _)| *arrives));
    let due = [client.conn.due(), server.conn.due()];
    now = arrives
      .into_iter()
      .chain(due)
      .flatten()
      .min()
      .unwrap()
      .max(now);
    if now > at(3_600) {
      break;
    }
  }

  [
    frames(&from_client, Side::Client, PipeKind::Octets),
    frames(&from_server, Side::Server, PipeKind::Octets),
  ]
  .map(|frames| frames.iter().filter(|frame| frame.0 == Kind::Ping).count())
}

#[test]
fn an_hour_of_signs_of_life() {
  // As often as anybody may ask, and as the defaults do it, on ways that are short and longer than
  // the silence between two of them.
  for millis in [0, 300, 700, 1_500, 4_000] {
    let way = Duration::from_millis(millis);
    for quiet in [[0, 0], [0, 25], [25, 0], [25, 25]] {
      let pings = an_hour(quiet.map(at), way);
      // Whoever is asked all the time has no silence of its own to end.
      let least = match quiet {
        [0, 0] => [360, 360],
        [0, _] => [360, 0],
        [_, 0] => [0, 360],
        _ => [100, 100],
      };
      let are_enough = pings[0] >= least[0] && pings[1] >= least[1];
      assert!(are_enough, "{pings:?} at {quiet:?} s, {way:?} away");
    }
  }
}

#[test]
fn a_digest_sees_the_whole_state() {
  // One octet more, one second more, or one event less is another state.
  let mut one = super::open_server();
  let mut other = super::open_server();
  assert_eq!(one.conn.digest(), other.conn.digest());
  one.hears(at(1), &[0x0f]);
  assert_ne!(one.conn.digest(), other.conn.digest());
  other.hears(at(1), &[0x0f]);
  assert_eq!(one.conn.digest(), other.conn.digest());
  one.run(at(2));
  assert_ne!(one.conn.digest(), other.conn.digest());
  other.run(at(2));
  one
    .conn
    .away(at(2), at(3), Code::DONE, &AwayWords::default());
  other
    .conn
    .away(at(2), at(4), Code::DONE, &AwayWords::default());
  assert_ne!(one.conn.digest(), other.conn.digest());
}

#[test]
fn every_mark_has_a_name() {
  for (bit, mark) in MARKS.iter().enumerate() {
    assert!(!mark.is_empty());
    assert!(!MARKS[..bit].contains(mark), "{mark}");
  }
}
