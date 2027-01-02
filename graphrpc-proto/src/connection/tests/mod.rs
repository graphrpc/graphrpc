//! Tests of a connection: octets as they stand on the wire against one machine, and two machines on
//! a pipe that a seed cuts, delays and breaks.

#![allow(
  clippy::arithmetic_side_effects,
  clippy::expect_used,
  clippy::indexing_slicing,
  clippy::panic,
  clippy::unwrap_used
)]

mod calls;
mod driven;
mod edges;
mod leaving;
mod life;
mod memory;
mod room;
mod room_runs;
mod seeds;

use core::time::Duration;
use std::{sync::Arc, sync::Mutex, vec, vec::Vec};

use crate::{
  Budget, Client, ClientOptions, Connection, Ending, Event, Fair, Growing, Input, Left, Limits,
  Memory, NoMemory, Out, Parts, Pipe, PipeKind, Plain, Role, Server, ServerOptions, Then, Took,
  record::Code,
};

/// The client's `HELLO` behind its four octets: `groto/1`, and `t0k3n` for who it is.
const CLIENT_FIRST: &str = "00677270 01001f 01 0a0767726f746f2f31 18808010 2080808002 3080808008
                            5a0574306b336e";

/// The server's: `groto/1` and `json/1`, its limits, and its schema.
const SERVER_FIRST: &str = "00677270 010032 01 0a0767726f746f2f31 0a066a736f6e2f31 108002 18808010
                            2080808002 3080808008 38808040 8204085d3a91c07be2f416";

/// The same, whose program lets the credentials hold for an hour.
const SERVER_FIRST_FOR_AN_HOUR: &str =
  "00677270 010035 01 0a0767726f746f2f31 0a066a736f6e2f31 108002 18808010 2080808002 3080808008
   38808040 60901c 8204085d3a91c07be2f416";

/// An `OPEN` of call 2: the query with the tag 1, and 30 s left.
const OPEN_2: &str = "020206 080410b0ea01";

/// It is refused for want of a place.
const BUSY_2: &str = "070204 080b1001";

const FLAVORS: &[&[u8]] = &[b"groto/1", b"json/1"];
const SCHEMA: &[u8] = &[0x5d, 0x3a, 0x91, 0xc0, 0x7b, 0xe2, 0xf4, 0x16];

fn hex(text: &str) -> Vec<u8> {
  let digits: Vec<u8> = text
    .chars()
    .filter(|digit| !digit.is_whitespace())
    .map(|digit| digit.to_digit(16).unwrap() as u8)
    .collect();
  assert_eq!(digits.len() % 2, 0, "half an octet in {text:?}");
  digits
    .chunks(2)
    .map(|pair| pair[0] << 4 | pair[1])
    .collect()
}

fn all(parts: &[&str]) -> Vec<u8> {
  parts.iter().flat_map(|part| hex(part)).collect()
}

const fn at(seconds: u64) -> Duration {
  Duration::from_secs(seconds)
}

const NANO: Duration = Duration::from_nanos(1);

fn client_options() -> ClientOptions<'static> {
  ClientOptions {
    limits: Limits::CLIENT,
    flavor: b"groto/1",
    who: Some(b"t0k3n"),
    schema: None,
  }
}

const fn server_options() -> ServerOptions {
  ServerOptions {
    limits: Limits::SERVER,
    flavors: FLAVORS,
    schema: Some(SCHEMA),
    busy_after: None,
  }
}

/// A connection that is asked for its own rules behind every call.
struct Tried<R: Role, P: Parts<Instant = Duration> = Plain> {
  conn: Connection<R, Pipe, P>,
}

impl<R: Role, P: Parts<Instant = Duration>> Tried<R, P> {
  fn new(options: R::Options<'_>, kind: PipeKind, parts: P) -> Result<Self, NoMemory> {
    let conn = Connection::on_pipe(options, kind, parts, Duration::ZERO)?;
    conn.check().unwrap();
    Ok(Self { conn })
  }

  fn offer(&mut self, now: Duration, octets: &[u8]) -> Took {
    let took = self.conn.input(now, Input::Octets(&mut octets.to_vec()));
    assert!(took.octets <= octets.len());
    self.conn.check().unwrap();
    took
  }

  /// Offers octets of which all have to be taken.
  fn hears(&mut self, now: Duration, octets: &[u8]) {
    let took = self.offer(now, octets);
    let expected = Took {
      octets: octets.len(),
      then: Then::More,
    };
    assert_eq!(took, expected);
  }

  fn hears_border(&mut self, now: Duration) -> Then {
    let took = self.conn.input(now, Input::Border);
    self.conn.check().unwrap();
    took.then
  }

  fn hears_end(&mut self, now: Duration) -> Then {
    let took = self.conn.input(now, Input::End);
    self.conn.check().unwrap();
    took.then
  }

  /// One call of `output`, with room for so many octets.
  fn output(&mut self, now: Duration, room: usize) -> (Vec<u8>, Left) {
    let mut place = vec![0xee; room];
    let mut out = Out::new(&mut place);
    let left = self.conn.output(now, &mut out);
    let written = out.written();
    self.conn.check().unwrap();
    place.truncate(written);
    (place, left)
  }

  /// All that can go now.
  fn says(&mut self, now: Duration) -> Vec<u8> {
    self.says_until(now).0
  }

  fn says_until(&mut self, now: Duration) -> (Vec<u8>, Left) {
    let mut said = Vec::new();
    loop {
      let (octets, left) = self.output(now, 32_768);
      let is_empty = octets.is_empty();
      said.extend(octets);
      if left != Left::More {
        return (said, left);
      }
      assert!(!is_empty, "there is room, and nothing goes");
    }
  }

  fn run(&mut self, now: Duration) {
    self.conn.run(now);
    self.conn.check().unwrap();
  }

  fn events(&mut self) -> Vec<Event> {
    core::iter::from_fn(|| self.conn.poll()).collect()
  }
}

fn new_client() -> Tried<Client> {
  Tried::new(client_options(), PipeKind::Octets, plain()).unwrap()
}

fn new_server() -> Tried<Server> {
  Tried::new(server_options(), PipeKind::Octets, plain()).unwrap()
}

fn plain() -> Plain {
  Plain::new(Budget::new(usize::MAX))
}

/// A client that has said its `HELLO` and heard the server's, at 0 s.
fn open_client() -> Tried<Client> {
  let mut client = new_client();
  assert_eq!(client.says(at(0)), hex(CLIENT_FIRST));
  client.hears(at(0), &hex(SERVER_FIRST));
  assert_eq!(client.events(), [Event::Hello]);
  client
}

/// A server whose program has said yes, at 0 s.
fn open_server() -> Tried<Server> {
  open_server_with(server_options())
}

fn open_server_with(options: ServerOptions) -> Tried<Server> {
  let mut server = Tried::new(options, PipeKind::Octets, plain()).unwrap();
  server.hears(at(0), &hex(CLIENT_FIRST));
  assert_eq!(server.events(), [Event::Hello]);
  server.conn.accept(at(0), None);
  let _ = server.says(at(0));
  server
}

/// A server whose budget is tight (90% out), so every `OPEN` goes through the refusal ring.
fn tight_plain() -> Plain {
  let mut budget = Budget::new(100 << 20);
  budget.take(90 << 20).unwrap();
  Plain::new(budget)
}

fn tight_server() -> Tried<Server> {
  tight_server_with(server_options())
}

fn tight_server_with(options: ServerOptions) -> Tried<Server> {
  let mut server = Tried::new(options, PipeKind::Octets, tight_plain()).unwrap();
  server.hears(at(0), &hex(CLIENT_FIRST));
  assert_eq!(server.events(), [Event::Hello]);
  server.conn.accept(at(0), None);
  assert_eq!(server.says(at(0)), hex(SERVER_FIRST));
  server
}

/// The connection has ended: it says so, reads nothing, and its last event has this code.
#[track_caller]
fn has_ended<R: Role>(tried: &mut Tried<R>, now: Duration, how: Ending, code: Code) {
  assert_eq!(tried.output(now, 64), (vec![], Left::End(how)));
  assert_eq!(tried.offer(now, &hex(OPEN_2)).then, Then::Never);
  assert_eq!(tried.events().last(), Some(&Event::Closed(code)));
  assert_eq!(tried.events(), []);
  assert_eq!(tried.conn.due(), None);
}

/// Parts whose memory refuses one asking, or none, and counts every asking and octet asked.
struct Refusing {
  memory: Counted,
  turns: Fair<Counted>,
}

#[derive(Clone)]
struct Counted {
  budget: Budget,
  state: Arc<Mutex<CountedState>>,
}

struct CountedState {
  /// How many askings there have been.
  asked: usize,
  /// How many octets were asked for in total.
  octets_asked: usize,
  refuses: Option<usize>,
  tight: bool,
}

struct CountedGrowing {
  inner: Growing,
  len: usize,
  cap: usize,
  most: usize,
}

impl Refusing {
  fn new(budget: Budget, refuses: Option<usize>) -> Self {
    Self::with_tight(budget, refuses, false)
  }

  fn with_tight(budget: Budget, refuses: Option<usize>, tight: bool) -> Self {
    let memory = Counted {
      budget,
      state: Arc::new(Mutex::new(CountedState {
        asked: 0,
        octets_asked: 0,
        refuses,
        tight,
      })),
    };
    let turns = Fair::new(memory.clone());
    Self { memory, turns }
  }

  fn asked(&self) -> usize {
    self.memory.state.lock().unwrap().asked
  }

  fn octets_asked(&self) -> usize {
    self.memory.state.lock().unwrap().octets_asked
  }

  fn reset_counts(&self) {
    let mut state = self.memory.state.lock().unwrap();
    state.asked = 0;
    state.octets_asked = 0;
  }

  fn refuse_next(&self) {
    self.refuse_in(1);
  }

  /// The asking that comes so many from now is refused, and no other one.
  fn refuse_in(&self, askings: usize) {
    let mut state = self.memory.state.lock().unwrap();
    state.refuses = Some(state.asked + askings);
  }
}

impl Counted {
  fn charge(&self, octets: usize) -> Result<(), NoMemory> {
    let mut state = self.state.lock().unwrap();
    state.asked += 1;
    state.octets_asked += octets;
    if state.refuses == Some(state.asked) {
      return Err(NoMemory);
    }
    Ok(())
  }
}

impl Memory for Counted {
  type Octets = packvec::Bytes;
  type Growing = CountedGrowing;

  fn take(&mut self, octets: usize) -> Result<(), NoMemory> {
    self.charge(octets)?;
    self.budget.take(octets)
  }

  fn back(&mut self, octets: usize) {
    self.budget.back(octets);
  }

  fn begin(&mut self, first: usize, most: usize) -> Result<Self::Growing, NoMemory> {
    if first > most {
      return Err(NoMemory);
    }
    self.charge(first)?;
    let inner = self.budget.begin(first, most)?;
    Ok(CountedGrowing {
      inner,
      len: 0,
      cap: first,
      most,
    })
  }

  fn reserve(&mut self, to: &mut Self::Growing, more: usize) -> Result<(), NoMemory> {
    let need = to.len.checked_add(more).ok_or(NoMemory)?;
    if need > to.most {
      return Err(NoMemory);
    }
    if need > to.cap {
      let cap = to.cap.saturating_mul(2).max(need).min(to.most);
      self.charge(cap - to.cap)?;
      self.budget.reserve(&mut to.inner, more)?;
      to.cap = cap;
    }
    Ok(())
  }

  fn add(&mut self, to: &mut Self::Growing, octets: &[u8]) -> Result<(), NoMemory> {
    self.reserve(to, octets.len())?;
    self.budget.add(&mut to.inner, octets)?;
    to.len += octets.len();
    Ok(())
  }

  fn whole(&mut self, item: Self::Growing) -> Result<Self::Octets, NoMemory> {
    if item.len > packvec::Bytes::INLINE_CAPACITY {
      self.charge(0)?;
    }
    self.budget.whole(item.inner)
  }

  fn is_tight(&self, kept: usize) -> bool {
    self.state.lock().unwrap().tight || self.budget.is_tight(kept)
  }
}

impl Parts for Refusing {
  type Instant = Duration;
  type Memory = Counted;
  type Turns = Fair<Counted>;

  fn memory(&mut self) -> &mut Counted {
    &mut self.memory
  }

  fn turns(&mut self) -> &mut Fair<Counted> {
    &mut self.turns
  }
}
