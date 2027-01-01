//! Drives two [`Connection`] machines through `graphrpc-sim` (`PipeSim` and `MessageSim`) with
//! deterministic seeded client and server programs and full book verification.
//!
//! To replay a single seed: `GRAPHRPC_SEED=<seed>`. To run more seeds: `GRAPHRPC_SEEDS=<count>`.

use core::time::Duration;
use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet, VecDeque},
  rc::Rc,
  string::{String, ToString},
  vec,
  vec::Vec,
};

use graphrpc_sim::{
  EndReason as SimEndReason, Ended as SimEnded, Input as SimInput, InputNeed, Left as SimLeft,
  Machine, MemoryGate, MessageConfig, MessageSim, OutputNeed, PipeConfig, PipeSim, ProgramAction,
  Rng as SimRng, Room as SimRoom, Took as SimTook,
};

use crate::{
  Back, Budget, Call, Client, ClientOptions, Connection, End, Ended, Event, Fair, Growing, Input,
  Left, Limits, Memory, NoMemory, Out, Parts, Pipe, PipeKind, Refused, Role, Sender, Server,
  ServerOptions, Taken, Then, Turns, When,
  connection::marks::{LIFE_MARKS, MARKS},
  frame::MAX_MESSAGE_LEN,
  record::{AwayWords, Code, Failure, Head, Method, Root},
};

use super::{FLAVORS, SCHEMA};

/// Single-threaded `Parts` backed by a real `Budget` plus a `graphrpc-sim` [`MemoryGate`].
struct GateParts {
  memory: GatedMemory,
  turns: Moody,
}

/// Turns that a program has made. They are those of [`Fair`], and now and then they name nobody, or
/// one that cannot go.
struct Moody {
  fair: Fair<GatedMemory>,
  here: Vec<Sender>,
  /// Who has left last, and still may be named.
  gone: Option<Sender>,
  rng: SimRng,
  /// One of so many answers is such a one.
  one_of: Option<u64>,
  /// The last answer was such a one: it is up to the program that `output` is called again.
  holds: bool,
}

impl Turns for Moody {
  fn enter(&mut self, sender: Sender) -> Result<(), NoMemory> {
    assert!(!self.here.contains(&sender), "{sender:?} enters twice");
    self.fair.enter(sender)?;
    self.here.push(sender);
    Ok(())
  }

  fn leave(&mut self, sender: Sender) {
    self.fair.leave(sender);
    self.here.retain(|one| *one != sender);
    self.gone = Some(sender);
  }

  fn next(&mut self, can: &mut dyn FnMut(Sender) -> bool) -> Option<Sender> {
    assert!(
      self.here.iter().any(|sender| can(*sender)),
      "asked though nobody can go"
    );
    self.holds = match self.one_of {
      Some(one_of) => self.rng.next_u64().is_multiple_of(one_of),
      None => false,
    };
    if !self.holds {
      return self.fair.next(can);
    }
    let mut all = self.here.iter().copied().chain(self.gone);
    let cannot = all.find(|sender| !can(*sender));
    cannot.filter(|_| self.rng.next_u64() % 2 == 0)
  }
}

#[derive(Clone)]
struct GatedMemory {
  budget: Budget,
  gate: MemoryGate,
}

struct GatedGrowing {
  inner: Growing,
  len: usize,
  cap: usize,
  most: usize,
}

impl GateParts {
  fn new(budget: Budget, gate: MemoryGate, moods: Option<u64>, seed: u64) -> Self {
    let memory = GatedMemory { budget, gate };
    let turns = Moody {
      fair: Fair::new(memory.clone()),
      here: vec![],
      gone: None,
      rng: SimRng::new(seed),
      one_of: moods,
      holds: false,
    };
    Self { memory, turns }
  }
}

impl Memory for GatedMemory {
  type Octets = packvec::Bytes;
  type Growing = GatedGrowing;

  fn take(&mut self, octets: usize) -> Result<(), NoMemory> {
    self.gate.ask().map_err(|_| NoMemory)?;
    self.budget.take(octets)
  }

  fn back(&mut self, octets: usize) {
    self.budget.back(octets);
  }

  fn begin(&mut self, first: usize, most: usize) -> Result<Self::Growing, NoMemory> {
    if first > most {
      return Err(NoMemory);
    }
    self.gate.ask().map_err(|_| NoMemory)?;
    let inner = self.budget.begin(first, most)?;
    Ok(GatedGrowing {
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
      self.gate.ask().map_err(|_| NoMemory)?;
      self.budget.reserve(&mut to.inner, more)?;
      to.cap = to.cap.saturating_mul(2).max(need).min(to.most);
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
      self.gate.ask().map_err(|_| NoMemory)?;
    }
    self.budget.whole(item.inner)
  }

  fn is_tight(&self, kept: usize) -> bool {
    self.budget.is_tight(kept)
  }
}

impl Parts for GateParts {
  type Instant = Duration;
  type Memory = GatedMemory;
  type Turns = Moody;

  fn memory(&mut self) -> &mut GatedMemory {
    &mut self.memory
  }

  fn turns(&mut self) -> &mut Moody {
    &mut self.turns
  }
}

impl<R: Role> Connection<R, Pipe, GateParts> {
  /// Whether `take` has something for this call.
  fn has_takeable(&self, call: Call) -> bool {
    let table = &self.life.table;
    let slot = table.resolve(call).and_then(|idx| table.slot(idx));
    slot.is_some_and(|slot| slot.line.has_takeable())
  }
}

/// `output`, and whether it has to be called again because the turns have held somebody back.
fn output<R: Role>(
  conn: &mut Connection<R, Pipe, GateParts>,
  now: Duration,
  room: &mut SimRoom<'_>,
) -> SimLeft {
  conn.life.own.turns().holds = false;
  let mut out = Out::new(room.spare_mut());
  let has_room = conn.form.kind == PipeKind::Octets || out.left() >= MAX_MESSAGE_LEN;
  let left = conn.output(now, &mut out);
  let written = out.written();
  let gets_on = left != Left::More || written > 0;
  assert!(gets_on || !has_room, "there is room, and nothing goes");
  room.advance(written);
  let need = match left {
    Left::More => OutputNeed::More,
    Left::Nothing if conn.life.own.turns().holds => OutputNeed::More,
    Left::Nothing => OutputNeed::Idle,
    Left::End(_) => OutputNeed::Closed,
  };
  SimLeft::new(written, need)
}

/// A verb that takes octets. That it has no memory is said only where memory was refused, and the
/// same verb goes through when there is some again.
fn insist<T>(
  gate: &MemoryGate,
  octets: packvec::Bytes,
  mut verb: impl FnMut(packvec::Bytes) -> Result<T, Back<GateParts>>,
) -> Result<T, Back<GateParts>> {
  let refusals = gate.refusals();
  let back = match verb(octets.clone()) {
    Err(back) if back.why == Refused::NoMemory => back.octets,
    done => return done,
  };
  assert!(
    gate.refusals() > refusals,
    "no memory, and none was refused"
  );
  assert_eq!(back, octets);
  let again = verb(back);
  let is_refused = again
    .as_ref()
    .is_err_and(|back| back.why == Refused::NoMemory);
  assert!(!is_refused, "no memory, though there is some again");
  again
}

/// With this a client stops a call that is over. The server never hears it.
const UNSAID: Code = Code::from_raw(4_000);

/// Deterministic payload for `(call_number, direction_is_server, item_index, len)`.
fn make_payload(call: u64, is_server: bool, index: usize, len: usize) -> Vec<u8> {
  let mut out = Vec::with_capacity(len);
  let mut state = call
    .wrapping_mul(0x517c_c1b7_2722_0a95)
    .wrapping_add((index as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15))
    .wrapping_add(u64::from(is_server));
  for i in 0..len {
    state = state
      .wrapping_mul(6_364_136_223_846_793_005)
      .wrapping_add(1_442_695_040_888_963_407);
    out.push(((state >> 24) as u8).wrapping_add(i as u8));
  }
  out
}

/// Shared oracle tracking every call number that has ever begun (`begin` == `true` or `give` ==
/// `Ok`) and every call number whose handler ran (`begin` == `true`).
#[derive(Default)]
struct SharedOracle {
  ever_begun: BTreeSet<u64>,
  handlers_ran: BTreeSet<u64>,
}

struct ClientCallBook {
  call: Call,
  /// An [`Event::Something`] has come since `take` last had nothing.
  is_told: bool,
  to_send: VecDeque<Vec<u8>>,
  end_with_last: bool,
  send_done: bool,
  sent: Vec<Vec<u8>>,
  taken: Vec<Vec<u8>>,
  ended: Option<ClientEnd>,
  stopped: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ClientEnd {
  End,
  Failed,
  Stopped,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ServerMode {
  Handler,
  CacheGive,
  RefuseAtHead,
  FailAfterTake,
  EndBeforeBegin,
}

struct ServerCallBook {
  call: Call,
  /// An [`Event::Something`] has come since `take` last had nothing.
  is_told: bool,
  begun: bool,
  handler_runs: bool,
  /// The handler goes on until it has seen how its request ends.
  reads_on: bool,
  over_called: bool,
  mode: ServerMode,
  to_send: VecDeque<Vec<u8>>,
  end_with_last: bool,
  fail_behind: Option<Code>,
  send_done: bool,
  sent: Vec<Vec<u8>>,
  taken: Vec<Vec<u8>>,
  recv_end: Option<bool>,
  stopped: bool,
  over_delay: u8,
}

fn to_sim_end(why: SimEndReason) -> End {
  match why {
    SimEndReason::Orderly => End::Closed,
    SimEndReason::Broken => End::Broken,
    SimEndReason::Shutdown => End::Shutdown,
  }
}

fn to_proto_input<'a>(input: SimInput<'a>) -> Input<'a> {
  match input {
    SimInput::Octets(buf) => Input::Octets(buf),
    SimInput::Border => Input::Border,
    SimInput::End => Input::End,
  }
}

fn to_sim_took(took: crate::Took) -> SimTook {
  let need = match took.then {
    Then::More => InputNeed::Ready,
    Then::NotYet => InputNeed::Paused,
    Then::Never => InputNeed::Closed,
  };
  SimTook::new(took.octets, need)
}

fn to_sim_ended(ended: Ended) -> SimEnded {
  match ended {
    Ended::Done => SimEnded::done(),
    Ended::Later => SimEnded::pending(),
  }
}

/// How often a program rests, for longer than a carrier may be stuck. Then it goes on without a word
/// of the time.
#[derive(Clone, Copy, Default)]
struct Rest {
  left: u32,
  until: Option<Duration>,
}

impl Rest {
  fn begins(&mut self, now: Duration, rng: &mut SimRng) {
    if self.left > 0 && rng.next_u64() % 16 == 0 {
      self.left -= 1;
      self.until = Some(now + Duration::from_secs(31 + rng.next_u64() % 50));
    }
  }

  const fn is_now(&self) -> bool {
    self.until.is_some()
  }

  fn due(&self, due: Option<Duration>) -> Option<Duration> {
    due.into_iter().chain(self.until).min()
  }

  fn ends(&mut self, now: Duration) -> bool {
    let ends = self.until.is_some_and(|until| until <= now);
    if ends {
      self.until = None;
    }
    ends
  }
}

/// Client [`Connection`] + scripted program implementing [`graphrpc_sim::Machine`].
struct DrivenClient {
  conn: Connection<Client, Pipe, GateParts>,
  gate: MemoryGate,
  rng: SimRng,
  rest: Rest,
  /// It stops most of its calls, and gives most of them no time.
  is_hasty: bool,
  oracle: Rc<RefCell<SharedOracle>>,
  target_calls: usize,
  leave_after: usize,
  attempts: usize,
  opened_client: usize,
  completed_clean: usize,
  checked_not_begun: usize,
  greeted: bool,
  away_sent: bool,
  closed: bool,
  events: Vec<Event>,
  calls: BTreeMap<u64, ClientCallBook>,
  /// Every call below this number has ended.
  oldest: u64,
  seed: u64,
}

impl DrivenClient {
  /// The calls that may not have ended.
  fn live(&self) -> impl Iterator<Item = (u64, &ClientCallBook)> {
    self
      .calls
      .range(self.oldest..)
      .map(|(&num, book)| (num, book))
  }

  fn drain_events(&mut self) {
    while let Some(event) = self.conn.poll() {
      match event {
        Event::Hello => self.greeted = true,
        Event::Enough(call, _) => {
          if let Some(book) = self.calls.get_mut(&call.number().get()) {
            book.send_done = true;
          }
        }
        Event::Something(call) => {
          let book = self.calls.get_mut(&call.number().get()).unwrap();
          assert!(!book.is_told && !book.stopped, "{event:?}");
          book.is_told = true;
        }
        Event::Closed(_) => self.closed = true,
        Event::Opened(_)
        | Event::Again(_)
        | Event::Stopped(_, _)
        | Event::Free
        | Event::Away(_) => {}
      }
      self.events.push(event);
    }
    for (num, book) in self.live() {
      assert!(book.is_told || !self.conn.has_takeable(book.call), "{num}");
    }
  }

  fn drain_takes(&mut self) {
    let nums: Vec<u64> = self
      .live()
      .filter_map(|(num, book)| book.ended.is_none().then_some(num))
      .collect();
    for num in nums {
      let Some(book) = self.calls.get_mut(&num) else {
        continue;
      };
      loop {
        match self.conn.take(book.call) {
          Taken::Item(octets) => book.taken.push(octets.as_ref().to_vec()),
          Taken::End => {
            book.ended = Some(ClientEnd::End);
            self.completed_clean += 1;
            break;
          }
          Taken::Failed(failed) => {
            if failed.not_begun() {
              assert!(
                !self.oracle.borrow().handlers_ran.contains(&num),
                "seed {}: call {num} ended as not_begun after a handler ran: {failed:?}",
                self.seed
              );
            }
            if failed.may_go_again(false) {
              self.checked_not_begun += 1;
              assert!(
                !self.oracle.borrow().ever_begun.contains(&num),
                "seed {}: call {num} allowed by may_go_again(false) after server had begun it: {failed:?}",
                self.seed
              );
            }
            book.ended = Some(ClientEnd::Failed);
            break;
          }
          Taken::Cut(_) => panic!("client must never take Cut"),
          Taken::Nothing => {
            book.is_told = false;
            break;
          }
        }
      }
    }
    self.forget_ended();
  }

  fn forget_ended(&mut self) {
    while let Some(book) = self.calls.get(&self.oldest)
      && book.ended.is_some()
    {
      self.oldest += 2;
    }
  }

  fn has_pending_work(&self) -> bool {
    if self.closed {
      return self.live().any(|(_, b)| b.ended.is_none());
    }
    if !self.greeted {
      return false;
    }
    let can_open_more = !self.away_sent && self.attempts < self.target_calls;
    let has_active_send = self.live().any(|(_, b)| b.ended.is_none() && !b.send_done);
    let can_leave = !self.away_sent
      && self.attempts >= self.target_calls
      && self.live().all(|(_, b)| b.ended.is_some());
    // Only request a program step to `take` when there is actually something ready (or a call
    // still needs sending / opening / leaving), so `PipeSim` doesn't spin on `ProgramClient`
    // while waiting for server bytes on a 1-byte/step pipe!
    let has_takeable = self
      .live()
      .any(|(_, b)| b.ended.is_none() && self.conn.has_takeable(b.call));
    can_open_more || has_active_send || can_leave || has_takeable
  }

  /// Stops one of the last calls, whether or not it is over.
  fn stop_one(&mut self) {
    let near: Vec<u64> = self.calls.keys().rev().take(16).copied().collect();
    if near.is_empty() {
      return;
    }
    let pick = near[self.rng.next_u64() as usize % near.len()];
    let book = self.calls.get_mut(&pick).unwrap();
    let table = &self.conn.life.table;
    let slot = table
      .resolve(book.call)
      .and_then(|idx| table.slot(idx))
      .filter(|slot| !slot.state.is_over());
    let code = if slot.is_some() { Code::DONE } else { UNSAID };
    self.conn.stop(book.call, code);
    assert_eq!(self.conn.take(book.call), Taken::Nothing);
    book.stopped = true;
    book.send_done = true;
    book.ended = book.ended.or(Some(ClientEnd::Stopped));
    self.forget_ended();
  }

  /// Gives the next item, or an end, for every call that still has request items.
  fn give_next(&mut self) {
    let sending: Vec<u64> = self
      .live()
      .filter_map(|(num, b)| (b.ended.is_none() && !b.send_done).then_some(num))
      .collect();
    for num in sending {
      let Some(book) = self.calls.get_mut(&num) else {
        continue;
      };
      if let Some(next_bytes) = book.to_send.front().cloned() {
        let last = book.to_send.len() == 1 && book.end_with_last;
        let payload = packvec::Bytes::try_copy_from_slice(&next_bytes).unwrap();
        let given = insist(&self.gate, payload, |payload| {
          self.conn.give(book.call, payload, last)
        });
        match given {
          Ok(()) => {
            let _ = book.to_send.pop_front();
            book.sent.push(next_bytes);
            if last {
              book.send_done = true;
            }
          }
          Err(back) => {
            assert_eq!(back.octets.as_ref(), next_bytes.as_slice());
            if back.why == Refused::Over {
              book.send_done = true;
            }
          }
        }
      } else {
        self.conn.finish(book.call);
        book.send_done = true;
      }
    }
  }
}

impl Machine for DrivenClient {
  type Instant = Duration;
  type Took = SimTook;
  type Room<'a> = SimRoom<'a>;
  type Left = SimLeft;
  type End = SimEndReason;
  type Ended = SimEnded;

  fn input(&mut self, now: Duration, input: SimInput<'_>) -> SimTook {
    let took = self.conn.input(now, to_proto_input(input));
    self.drain_events();
    to_sim_took(took)
  }

  fn output(&mut self, now: Duration, room: &mut SimRoom<'_>) -> SimLeft {
    let left = output(&mut self.conn, now, room);
    self.drain_events();
    left
  }

  fn due(&self) -> Option<Duration> {
    self.rest.due(self.conn.due())
  }

  fn run(&mut self, now: Duration) {
    if self.rest.ends(now) {
      self.give_next();
    } else {
      self.conn.run(now);
    }
    self.drain_events();
  }

  fn end(&mut self, now: Duration, why: SimEndReason) -> SimEnded {
    let ended = self.conn.end(now, to_sim_end(why));
    self.drain_events();
    self.drain_takes();
    to_sim_ended(ended)
  }

  fn can_program_step(&self) -> bool {
    !self.rest.is_now() && self.has_pending_work()
  }

  fn program_step(&mut self, now: Duration, action: ProgramAction) {
    self.drain_events();
    if self.closed {
      self.drain_takes();
      return;
    }

    match action {
      ProgramAction::Idle => self.rest.begins(now, &mut self.rng),
      ProgramAction::Take => {
        self.drain_takes();
      }
      ProgramAction::Stop => {
        if self.rng.next_u64() % 2 == 0 {
          self.drain_takes();
        }
        if self.is_hasty || self.rng.next_u64() % 4 == 0 {
          self.stop_one();
        }
      }
      ProgramAction::Give => {
        self.drain_takes();

        // 1. Open a new call if script still has attempts left.
        if self.greeted && !self.away_sent && self.attempts < self.target_calls {
          let root = match self.rng.next_u64() % 6 {
            0 => Root::Subscription,
            1..=3 => Root::Query,
            _ => Root::Mutation,
          };
          let method = Method::new(1, root).unwrap();
          let left = match self.rng.next_u64() % 12 {
            _ if self.rest.left > 0 || self.rest.is_now() => None,
            0 => None,
            _ if self.is_hasty => Some(0),
            1 => Some(0),
            2 => Some(300 + (self.rng.next_u64() % 1_200)),
            _ => Some(30_000),
          };
          let head = Head {
            left,
            lenient: self.rng.next_u64() % 5 == 0,
            ..Head::of(method)
          };
          let extra_items = match self.rng.next_u64() % 6 {
            0..=3 => 0,
            _ => 1 + (self.rng.next_u64() % 3) as usize,
          };
          let end_with_last = self.rng.next_u64() % 2 == 0;
          let first_last = extra_items == 0 && end_with_last;
          let first_len = match self.rng.next_u64() % 16 {
            0 => 0,
            1..=10 => 1 + (self.rng.next_u64() % 24) as usize,
            11..=14 => 31 + (self.rng.next_u64() % 370) as usize,
            _ => 16_385 + (self.rng.next_u64() % 256) as usize,
          };
          let next_num = self.conn.life.assigned.highest_or_zero().get() + 2;
          let first_bytes = make_payload(next_num, false, 0, first_len);
          let req = packvec::Bytes::try_copy_from_slice(&first_bytes).unwrap();

          self.attempts += 1;
          let opened = insist(&self.gate, req, |req| {
            self.conn.open(now, &head, req, first_last)
          });
          match opened {
            Ok(call) => {
              let num = call.number().get();
              assert_eq!(num, next_num);
              self.opened_client += 1;
              let mut to_send = VecDeque::new();
              for idx in 1..=extra_items {
                let len = match self.rng.next_u64() % 8 {
                  0 => 0,
                  1..=5 => 1 + (self.rng.next_u64() % 32) as usize,
                  _ => 33 + (self.rng.next_u64() % 268) as usize,
                };
                to_send.push_back(make_payload(num, false, idx, len));
              }
              self.calls.insert(
                num,
                ClientCallBook {
                  call,
                  is_told: false,
                  to_send,
                  end_with_last,
                  send_done: first_last,
                  sent: vec![first_bytes],
                  taken: vec![],
                  ended: None,
                  stopped: false,
                },
              );
            }
            Err(back) => {
              assert_eq!(back.octets.as_ref(), first_bytes.as_slice());
              assert!(matches!(back.why, Refused::Full | Refused::Over));
            }
          }
        }

        // 2. Give next item or finish on any open call that still has request items.
        self.give_next();

        // 3. Initiate orderly `away` once scripted calls are all settled (or randomly after leave_after).
        let all_settled =
          self.attempts >= self.target_calls && self.live().all(|(_, b)| b.ended.is_some());
        if self.greeted
          && !self.away_sent
          && (all_settled || (self.attempts >= self.leave_after && self.rng.next_u64() % 30 == 0))
        {
          self.away_sent = true;
          let code = if self.rng.next_u64() % 10 == 0 {
            Code::INTERNAL
          } else {
            Code::DONE
          };
          let until = now + Duration::from_millis(500 + (self.rng.next_u64() % 2_000));
          self.conn.away(now, until, code, &AwayWords::default());
        }
      }
    }
    // If peer already sent `AWAY(DONE)` and all of our calls have ended, mirror `away(DONE)` so
    // the connection closes cleanly instead of idling until `SILENT`.
    if self.greeted
      && !self.away_sent
      && self.conn.their_away().is_some()
      && self.live().all(|(_, b)| b.ended.is_some())
    {
      self.away_sent = true;
      self.conn.away(
        now,
        now + Duration::from_secs(5),
        Code::DONE,
        &AwayWords::default(),
      );
    }
    self.drain_events();
  }

  fn is_owed(&self) -> bool {
    !self.closed && (!self.away_sent || self.live().any(|(_, b)| b.ended.is_none()))
  }

  fn check(&self) -> Result<(), String> {
    self.conn.check().map_err(|b| b.to_string())
  }

  fn digest(&self) -> u64 {
    self.conn.digest()
  }

  fn marks(&self) -> u128 {
    self.conn.marks()
  }
}

/// Server [`Connection`] + scripted handlers implementing [`graphrpc_sim::Machine`].
struct DrivenServer {
  conn: Connection<Server, Pipe, GateParts>,
  gate: MemoryGate,
  rng: SimRng,
  rest: Rest,
  oracle: Rc<RefCell<SharedOracle>>,
  server_leave_at_opened: Option<usize>,
  opened_server: usize,
  accepted: bool,
  away_sent: bool,
  closed: bool,
  events: Vec<Event>,
  calls: BTreeMap<u64, ServerCallBook>,
  /// Nothing is done any more for a call below this number.
  oldest: u64,
}

impl DrivenServer {
  /// The calls for which something may still be done.
  fn live(&self) -> impl Iterator<Item = (u64, &ServerCallBook)> {
    self
      .calls
      .range(self.oldest..)
      .map(|(&num, book)| (num, book))
  }

  fn drain_events(&mut self, now: Duration) {
    while let Some(event) = self.conn.poll() {
      match event {
        Event::Hello => {
          self.conn.accept(now, None);
          self.accepted = true;
        }
        Event::Opened(call) => {
          let num = call.number().get();
          self.opened_server += 1;
          assert!(self.conn.head(call).is_some());
          let mode = match self.rng.next_u64() % 10 {
            0 => ServerMode::RefuseAtHead,
            1 => ServerMode::CacheGive,
            2 => ServerMode::FailAfterTake,
            3 => ServerMode::EndBeforeBegin,
            _ => ServerMode::Handler,
          };
          let item_count = match self.rng.next_u64() % 8 {
            0 => 0,
            1..=4 => 1,
            _ => 2 + (self.rng.next_u64() % 3) as usize,
          };
          let mut to_send = VecDeque::new();
          for idx in 0..item_count {
            let len = match self.rng.next_u64() % 16 {
              0 => 0,
              1..=10 => 1 + (self.rng.next_u64() % 24) as usize,
              11..=14 => 31 + (self.rng.next_u64() % 370) as usize,
              _ => 16_385 + (self.rng.next_u64() % 600) as usize,
            };
            to_send.push_back(make_payload(num, true, idx, len));
          }
          let end_with_last = item_count > 0 && self.rng.next_u64() % 2 == 0;
          let fail_behind = if !end_with_last && self.rng.next_u64() % 5 == 0 {
            Some(if self.rng.next_u64() % 2 == 0 {
              Code::ERROR
            } else {
              Code::INTERNAL
            })
          } else {
            None
          };
          let prev = self.calls.insert(
            num,
            ServerCallBook {
              call,
              is_told: false,
              begun: false,
              handler_runs: false,
              reads_on: self.rng.next_u64() % 3 == 0,
              over_called: false,
              mode,
              to_send,
              end_with_last,
              fail_behind,
              send_done: false,
              sent: vec![],
              taken: vec![],
              recv_end: None,
              stopped: false,
              over_delay: (self.rng.next_u64() % 3) as u8,
            },
          );
          assert!(prev.is_none(), "duplicate Opened for call {num}");
        }
        Event::Stopped(call, code) => {
          assert_ne!(code, UNSAID);
          let num = call.number().get();
          let book = self
            .calls
            .get_mut(&num)
            .expect("Stopped only for an Opened call");
          assert!(!book.stopped, "duplicate Stopped for call {num}");
          book.stopped = true;
        }
        Event::Something(call) => {
          let book = self.calls.get_mut(&call.number().get()).unwrap();
          assert!(!book.is_told, "{event:?}");
          book.is_told = true;
        }
        Event::Closed(_) => self.closed = true,
        Event::Away(Code::DONE) if !self.away_sent => {
          // Mirror peer's orderly departure once its calls drain.
          self.away_sent = true;
          self.conn.away(
            now,
            now + Duration::from_secs(5),
            Code::DONE,
            &AwayWords::default(),
          );
        }
        Event::Again(_) | Event::Enough(_, _) | Event::Free | Event::Away(_) => {}
      }
      self.events.push(event);
    }
    let oracle = self.oracle.borrow();
    for (num, book) in self.live() {
      // Where no handler runs and the answer has its end, nobody reads the request any more.
      let is_read = book.handler_runs || !book.send_done;
      let has_takeable = self.conn.has_takeable(book.call);
      assert!(book.is_told || !is_read || !has_takeable, "{num}");
      // And behind `over` there is nothing that could be read.
      let is_over = !book.handler_runs && oracle.handlers_ran.contains(&num);
      assert!(!is_over || !has_takeable, "{num}");
    }
  }

  /// Goes on with every call, as `action` says.
  fn answer(&mut self, action: ProgramAction) {
    let active: Vec<u64> = self
      .live()
      .filter_map(|(num, b)| (!b.over_called && (!b.stopped || b.handler_runs)).then_some(num))
      .collect();

    for num in active {
      let Some(book) = self.calls.get_mut(&num) else {
        continue;
      };

      // Take available incoming request items.
      if book.recv_end.is_none() {
        loop {
          match self.conn.take(book.call) {
            Taken::Item(octets) => book.taken.push(octets.as_ref().to_vec()),
            Taken::End => {
              book.recv_end = Some(true);
              break;
            }
            Taken::Cut(_) => {
              book.recv_end = Some(false);
              break;
            }
            Taken::Failed(_) => panic!("server must never take Failed"),
            Taken::Nothing => {
              book.is_told = false;
              break;
            }
          }
        }
      }

      if book.stopped {
        if book.handler_runs {
          if book.over_delay == 0 {
            self.conn.over(book.call);
            book.handler_runs = false;
            book.over_called = true;
          } else {
            book.over_delay -= 1;
          }
        }
        continue;
      }

      if matches!(action, ProgramAction::Take) {
        continue;
      }

      if book.mode == ServerMode::EndBeforeBegin && !book.begun && !book.send_done {
        let behind_item = self.rng.next_u64() % 2 == 0;
        if behind_item && let Some(first) = book.to_send.front().cloned() {
          let payload = packvec::Bytes::try_copy_from_slice(&first).unwrap();
          let given = insist(&self.gate, payload, |payload| {
            self.conn.give(book.call, payload, false)
          });
          if given.is_ok() {
            let _ = book.to_send.pop_front();
            self.oracle.borrow_mut().ever_begun.insert(num);
            book.sent.push(first);
          }
        }
        match self.rng.next_u64() % 3 {
          0 => {
            let f = Failure::new(Code::BUSY);
            self.conn.fail(book.call, &f, When::Behind);
          }
          1 => {
            self.conn.finish(book.call);
          }
          _ => {
            let last_bytes = book
              .to_send
              .front()
              .cloned()
              .unwrap_or_else(|| make_payload(num, true, book.sent.len(), 4));
            let payload = packvec::Bytes::try_copy_from_slice(&last_bytes).unwrap();
            let given = insist(&self.gate, payload, |payload| {
              self.conn.give(book.call, payload, true)
            });
            if given.is_ok() {
              let _ = book.to_send.pop_front();
              self.oracle.borrow_mut().ever_begun.insert(num);
              book.sent.push(last_bytes);
            }
          }
        }
        book.send_done = true;
        // Try `begin` behind the end: if the machine says yes, a handler runs and is recorded.
        if self.conn.begin(book.call) {
          book.begun = true;
          book.handler_runs = true;
          let mut oracle = self.oracle.borrow_mut();
          oracle.ever_begun.insert(num);
          oracle.handlers_ran.insert(num);
        } else {
          book.over_called = true;
        }
        continue;
      }

      if book.mode == ServerMode::RefuseAtHead && !book.begun && !book.send_done {
        let mut f = Failure::new(if self.rng.next_u64() % 2 == 0 {
          Code::BUSY
        } else {
          Code::NO_RIGHT
        });
        f.not_begun = self.rng.next_u64() % 2 == 0;
        self.conn.fail(book.call, &f, When::Now);
        book.send_done = true;
        if self.conn.begin(book.call) {
          book.begun = true;
          book.handler_runs = true;
          let mut oracle = self.oracle.borrow_mut();
          oracle.ever_begun.insert(num);
          oracle.handlers_ran.insert(num);
        } else {
          book.over_called = true;
        }
        continue;
      }

      if book.mode == ServerMode::FailAfterTake && !book.begun && !book.taken.is_empty() {
        let mut f = Failure::new(Code::RATE);
        f.not_begun = false;
        f.after = Some(50);
        self.conn.fail(book.call, &f, When::Now);
        book.send_done = true;
        if self.conn.begin(book.call) {
          book.begun = true;
          book.handler_runs = true;
          let mut oracle = self.oracle.borrow_mut();
          oracle.ever_begun.insert(num);
          oracle.handlers_ran.insert(num);
        } else {
          book.over_called = true;
        }
        continue;
      }

      if matches!(action, ProgramAction::Stop)
        && book.recv_end.is_none()
        && !book.taken.is_empty()
        && self.rng.next_u64() % 4 == 0
      {
        self.conn.stop(book.call, Code::DONE);
      }

      if !book.begun && (!book.taken.is_empty() || self.rng.next_u64() % 5 == 0) {
        match book.mode {
          ServerMode::Handler => {
            if self.conn.begin(book.call) {
              book.begun = true;
              book.handler_runs = true;
              let mut oracle = self.oracle.borrow_mut();
              oracle.ever_begun.insert(num);
              oracle.handlers_ran.insert(num);
              if self.rng.next_u64() % 8 == 0 {
                assert!(self.conn.begin(book.call));
              }
              assert_eq!(self.conn.head(book.call), None);
            } else {
              book.send_done = true;
              book.over_called = true;
              continue;
            }
          }
          ServerMode::CacheGive => {
            if let Some(first) = book.to_send.front().cloned() {
              let last = book.to_send.len() == 1 && book.end_with_last;
              let payload = packvec::Bytes::try_copy_from_slice(&first).unwrap();
              let given = insist(&self.gate, payload, |payload| {
                self.conn.give(book.call, payload, last)
              });
              match given {
                Ok(()) => {
                  let _ = book.to_send.pop_front();
                  book.begun = true;
                  self.oracle.borrow_mut().ever_begun.insert(num);
                  book.sent.push(first);
                  if last {
                    book.send_done = true;
                    book.over_called = true;
                  }
                }
                Err(back) => {
                  assert_eq!(back.octets.as_ref(), first.as_slice());
                  if back.why == Refused::Over {
                    book.send_done = true;
                    book.over_called = true;
                  }
                }
              }
              continue;
            }
            self.conn.finish(book.call);
            book.send_done = true;
            book.over_called = true;
            continue;
          }
          ServerMode::RefuseAtHead | ServerMode::FailAfterTake | ServerMode::EndBeforeBegin => {}
        }
      }

      if book.begun && !book.send_done {
        if matches!(action, ProgramAction::Stop) && self.rng.next_u64() % 8 == 0 {
          let mut f = Failure::new(Code::EXHAUSTED);
          // Deliberately pass `not_begun = true` — machine MUST force false because begun.
          f.not_begun = true;
          self.conn.fail(book.call, &f, When::Now);
          book.send_done = true;
        } else if let Some(next_bytes) = book.to_send.front().cloned() {
          let last = book.to_send.len() == 1 && book.end_with_last;
          let payload = packvec::Bytes::try_copy_from_slice(&next_bytes).unwrap();
          let given = insist(&self.gate, payload, |payload| {
            self.conn.give(book.call, payload, last)
          });
          match given {
            Ok(()) => {
              let _ = book.to_send.pop_front();
              book.sent.push(next_bytes);
              if last {
                book.send_done = true;
              }
            }
            Err(back) => {
              assert_eq!(back.octets.as_ref(), next_bytes.as_slice());
              if back.why == Refused::Over {
                book.send_done = true;
              }
            }
          }
        } else if let Some(code) = book.fail_behind {
          let mut f = Failure::new(code);
          f.not_begun = true;
          self.conn.fail(book.call, &f, When::Behind);
          book.send_done = true;
        } else {
          self.conn.finish(book.call);
          book.send_done = true;
        }
        if book.send_done && !book.handler_runs {
          book.over_called = true;
        }
      }

      if book.handler_runs && (book.send_done || self.rng.next_u64() % 40 == 0) {
        if book.reads_on && book.send_done && book.recv_end.is_none() {
          continue;
        }
        if book.over_delay == 0 {
          self.conn.over(book.call);
          book.handler_runs = false;
          book.over_called = true;
          book.send_done = true;
        } else {
          book.over_delay -= 1;
        }
      }
    }

    let is_live = |book: &ServerCallBook| book.handler_runs || !(book.over_called || book.stopped);
    let oldest = self.live().find(|(_, book)| is_live(book));
    let highest = self.calls.last_key_value().map_or(0, |(&num, _)| num);
    self.oldest = oldest.map_or(highest + 1, |(num, _)| num);
  }

  fn finish_handlers_for_end(&mut self) {
    let running: Vec<u64> = self
      .live()
      .filter_map(|(num, b)| b.handler_runs.then_some(num))
      .collect();
    for num in running {
      if let Some(book) = self.calls.get_mut(&num) {
        self.conn.over(book.call);
        book.handler_runs = false;
        book.over_called = true;
        book.send_done = true;
      }
    }
  }
}

impl Machine for DrivenServer {
  type Instant = Duration;
  type Took = SimTook;
  type Room<'a> = SimRoom<'a>;
  type Left = SimLeft;
  type End = SimEndReason;
  type Ended = SimEnded;

  fn input(&mut self, now: Duration, input: SimInput<'_>) -> SimTook {
    let took = self.conn.input(now, to_proto_input(input));
    self.drain_events(now);
    to_sim_took(took)
  }

  fn output(&mut self, now: Duration, room: &mut SimRoom<'_>) -> SimLeft {
    let left = output(&mut self.conn, now, room);
    self.drain_events(now);
    left
  }

  fn due(&self) -> Option<Duration> {
    self.rest.due(self.conn.due())
  }

  fn run(&mut self, now: Duration) {
    if self.rest.ends(now) {
      self.answer(ProgramAction::Give);
    } else {
      self.conn.run(now);
    }
    self.drain_events(now);
  }

  fn end(&mut self, now: Duration, why: SimEndReason) -> SimEnded {
    let ended = self.conn.end(now, to_sim_end(why));
    self.drain_events(now);
    to_sim_ended(ended)
  }

  fn can_program_step(&self) -> bool {
    if self.rest.is_now() {
      return false;
    }
    if self.closed {
      return self.live().any(|(_, b)| b.handler_runs);
    }
    let has_active = self.live().any(|(_, b)| {
      if b.over_called {
        return false;
      }
      if b.stopped {
        return b.handler_runs;
      }
      let has_takeable = b.recv_end.is_none() && self.conn.has_takeable(b.call);
      if b.reads_on && b.send_done && b.recv_end.is_none() {
        return has_takeable;
      }
      b.handler_runs || !b.send_done || !b.begun || has_takeable
    });
    let wants_away = self.accepted
      && !self.away_sent
      && self
        .server_leave_at_opened
        .is_some_and(|at| self.opened_server >= at);
    has_active || wants_away
  }

  fn program_step(&mut self, now: Duration, action: ProgramAction) {
    self.drain_events(now);
    if self.closed {
      self.finish_handlers_for_end();
      return;
    }

    if matches!(action, ProgramAction::Idle) {
      self.rest.begins(now, &mut self.rng);
      return;
    }

    self.answer(action);

    if self.accepted
      && !self.away_sent
      && self
        .server_leave_at_opened
        .is_some_and(|at| self.opened_server >= at)
    {
      self.away_sent = true;
      let code = if self.rng.next_u64() % 8 == 0 {
        Code::INTERNAL
      } else {
        Code::DONE
      };
      let until = now + Duration::from_millis(500 + (self.rng.next_u64() % 2_000));
      self.conn.away(now, until, code, &AwayWords::default());
    }

    self.drain_events(now);
  }

  fn is_owed(&self) -> bool {
    self.live().any(|(_, b)| b.handler_runs)
  }

  fn check(&self) -> Result<(), String> {
    self.conn.check().map_err(|b| b.to_string())
  }

  fn digest(&self) -> u64 {
    self.conn.digest()
  }

  fn marks(&self) -> u128 {
    self.conn.marks()
  }
}

/// Summary of one seeded `graphrpc-sim` calls run.
#[derive(Debug, Eq, PartialEq)]
pub(super) struct CallsRun {
  pub(super) opened_client: usize,
  pub(super) opened_server: usize,
  pub(super) completed_clean: usize,
  pub(super) checked_not_begun: usize,
  /// How many `STOP`s have crossed the end of their call.
  pub(super) crossed: u64,
  pub(super) client_digest: u64,
  pub(super) server_digest: u64,
  pub(super) marks: u128,
}

/// Runs one deterministic seeded simulation of `target_calls` calls via `PipeSim` or `MessageSim`.
///
/// A hasty client stops most of its calls, when the server has refused them already; and nobody
/// leaves before the last one.
pub(super) fn run_calls_seed(seed: u64, target_calls: usize, is_hasty: bool) -> CallsRun {
  let mut setup = SimRng::new(seed ^ 0x517c_c1b7_2722_0a95);
  let use_messages = setup.next_u64() % 3 == 0;
  let kind = if use_messages {
    PipeKind::Messages
  } else {
    PipeKind::Octets
  };

  let budget = Budget::new(usize::MAX);
  let client_gate = if setup.next_u64() % 12 == 0 {
    MemoryGate::refuse_only(1 + (setup.next_u64() % 40))
  } else {
    MemoryGate::unlimited()
  };
  let server_gate = if setup.next_u64() % 12 == 0 {
    MemoryGate::refuse_only(1 + (setup.next_u64() % 40))
  } else {
    MemoryGate::unlimited()
  };

  let max_calls = if setup.next_u64() % 4 == 0 { 16 } else { 64 };
  let server_time = if setup.next_u64() % 5 == 0 {
    Some(Duration::from_millis(500 + (setup.next_u64() % 1_500)))
  } else {
    Some(Duration::from_secs(30))
  };

  // Programs that rest for longer than a carrier may be stuck, with nothing that tells their
  // connections the time meanwhile.
  let rests = !is_hasty && setup.next_u64() % 8 == 0;
  let rest = Rest {
    left: if rests { 2 } else { 0 },
    until: None,
  };
  let server_time = server_time.filter(|_| !rests);
  let quiet = if rests {
    Duration::from_secs(120)
  } else {
    Limits::SERVER.quiet
  };
  let moods = (setup.next_u64() % 4 == 0).then(|| 2 + setup.next_u64() % 6);

  let oracle = Rc::new(RefCell::new(SharedOracle::default()));
  let client_conn = Connection::<Client, Pipe, GateParts>::on_pipe(
    ClientOptions {
      limits: Limits {
        quiet,
        ..Limits::CLIENT
      },
      flavor: b"groto/1",
      who: Some(b"t0k3n"),
      schema: None,
    },
    kind,
    GateParts::new(budget.clone(), client_gate.clone(), moods, setup.next_u64()),
    Duration::ZERO,
  );
  let server_conn = Connection::<Server, Pipe, GateParts>::on_pipe(
    ServerOptions {
      limits: Limits {
        calls: max_calls,
        time: server_time,
        quiet,
        ..Limits::SERVER
      },
      flavors: FLAVORS,
      schema: Some(SCHEMA),
      busy_after: (setup.next_u64() % 2 == 0).then_some(200),
    },
    kind,
    GateParts::new(budget.clone(), server_gate.clone(), moods, setup.next_u64()),
    Duration::ZERO,
  );
  let (Ok(client_conn), Ok(server_conn)) = (client_conn, server_conn) else {
    assert_eq!(budget.taken(), 0);
    return CallsRun {
      opened_client: 0,
      opened_server: 0,
      completed_clean: 0,
      checked_not_begun: 0,
      crossed: 0,
      client_digest: 0,
      server_digest: 0,
      marks: 0,
    };
  };

  let server_leave_at_opened = (!is_hasty && setup.next_u64() % 3 == 0)
    .then(|| (target_calls / 2) + (setup.next_u64() as usize % (target_calls / 2).max(1)));
  let leave_after = if is_hasty {
    target_calls
  } else {
    target_calls * 3 / 4
  };

  let mut client = DrivenClient {
    conn: client_conn,
    gate: client_gate,
    rng: SimRng::new(setup.next_u64()),
    rest,
    is_hasty,
    oracle: Rc::clone(&oracle),
    target_calls,
    leave_after,
    attempts: 0,
    opened_client: 0,
    completed_clean: 0,
    checked_not_begun: 0,
    greeted: false,
    away_sent: false,
    closed: false,
    events: vec![],
    calls: BTreeMap::new(),
    oldest: 2,
    seed,
  };
  let mut server = DrivenServer {
    conn: server_conn,
    gate: server_gate,
    rng: SimRng::new(setup.next_u64()),
    rest,
    oracle,
    server_leave_at_opened,
    opened_server: 0,
    accepted: false,
    away_sent: false,
    closed: false,
    events: vec![],
    calls: BTreeMap::new(),
    oldest: 0,
  };

  let break_pipe = !is_hasty && setup.next_u64() % 6 == 0;
  let report = if use_messages {
    let mut cfg = MessageConfig::new()
      .with_max_steps(100_000)
      .with_max_message_len(32_768)
      .with_delay_range(Duration::ZERO, Duration::from_millis(8))
      .with_slow_read_chance_pct(10)
      .with_max_read_pause(Duration::from_millis(12));
    if break_pipe {
      cfg = cfg.with_break_after_messages(Some(4 + (setup.next_u64() % 40) as usize));
    }
    MessageSim::run(seed, &cfg, &mut client, &mut server)
      .unwrap_or_else(|err| panic!("MessageSim failed on seed {seed}: {err}"))
  } else {
    let write_room = match setup.next_u64() % 4 {
      0 => 1 + (setup.next_u64() % 64) as usize,
      1 => 65 + (setup.next_u64() % 512) as usize,
      2 => 577 + (setup.next_u64() % 4_096) as usize,
      _ => 20_000,
    };
    let max_chunk = match setup.next_u64() % 4 {
      0 => 1 + (setup.next_u64() % 64) as usize,
      1 => 65 + (setup.next_u64() % 512) as usize,
      2 => 577 + (setup.next_u64() % 4_096) as usize,
      _ => 8_192,
    };
    let mut cfg = PipeConfig::new()
      .with_max_steps(1_000_000)
      .with_max_chunk(max_chunk)
      .with_max_write_room(write_room)
      .with_delay_range(Duration::ZERO, Duration::from_millis(8))
      .with_slow_read_chance_pct(10)
      .with_max_read_pause(Duration::from_millis(12));
    if break_pipe {
      cfg = cfg.with_break_after_octets(Some(64 + (setup.next_u64() % 4_096)));
    }
    PipeSim::run(seed, &cfg, &mut client, &mut server)
      .unwrap_or_else(|err| panic!("PipeSim failed on seed {seed}: {err}"))
  };

  // Drain any trailing takes/events after carrier end.
  client.drain_events();
  client.drain_takes();
  server.drain_events(report.at().as_duration());
  server.finish_handlers_for_end();

  // ---- Verify all books
  for events in [&client.events, &server.events] {
    let closed = events
      .iter()
      .filter(|event| matches!(event, Event::Closed(_)))
      .count();
    assert_eq!(closed, 1, "seed {seed}: Closed must fire once: {events:?}");
    assert!(matches!(events.last(), Some(Event::Closed(_))));
    for code in [Code::PROTOCOL, Code::FLOOD, Code::SILENT] {
      assert!(
        !events.contains(&Event::Closed(code)),
        "seed {seed}: unexpected {code:?}: {events:?}"
      );
    }
  }

  for (&num, cbook) in &client.calls {
    assert!(
      cbook.ended.is_some(),
      "seed {seed}: client call {num} never ended"
    );
    if let Some(sbook) = server.calls.get(&num) {
      assert!(sbook.taken.len() <= cbook.sent.len());
      for (idx, (got, want)) in sbook.taken.iter().zip(&cbook.sent).enumerate() {
        assert_eq!(got, want, "seed {seed}: req item {idx} mismatch on {num}");
      }
      if sbook.recv_end == Some(true) {
        assert_eq!(
          sbook.taken, cbook.sent,
          "seed {seed}: server got End without all sent request items on {num}"
        );
      }
      assert!(cbook.taken.len() <= sbook.sent.len());
      for (idx, (got, want)) in cbook.taken.iter().zip(&sbook.sent).enumerate() {
        assert_eq!(got, want, "seed {seed}: ans item {idx} mismatch on {num}");
      }
      if cbook.ended == Some(ClientEnd::End) {
        assert_eq!(
          cbook.taken, sbook.sent,
          "seed {seed}: client got End without all sent answer items on {num}"
        );
      }
    } else {
      assert!(cbook.taken.is_empty());
      assert_ne!(cbook.ended, Some(ClientEnd::End));
    }
  }

  for (&num, sbook) in &server.calls {
    assert!(
      sbook.stopped || sbook.over_called,
      "seed {seed}: server call {num} opened without reaching an end"
    );
  }

  assert_eq!(
    client.conn.life.table.active_count(),
    0,
    "seed {seed}: client call place leaked"
  );
  assert_eq!(
    server.conn.life.table.active_count(),
    0,
    "seed {seed}: server call place leaked"
  );
  assert_eq!(server.conn.life.table.running_handlers(), 0);

  let out = CallsRun {
    opened_client: client.opened_client,
    opened_server: server.opened_server,
    completed_clean: client.completed_clean,
    checked_not_begun: client.checked_not_begun,
    crossed: server.conn.life.calls.highest_or_zero().get() / 2 - server.conn.life.free_stops,
    client_digest: report.client_digest(),
    server_digest: report.server_digest(),
    marks: report.marks(),
  };
  drop((client, server));
  assert_eq!(budget.taken(), 0, "seed {seed}: budget leaked");
  out
}

pub(super) fn call_seeds() -> core::ops::Range<u64> {
  let number = |name| std::env::var(name).ok()?.parse().ok();
  if let Some(seed) = number("GRAPHRPC_SEED") {
    return seed..seed + 1;
  }
  0..number("GRAPHRPC_SEEDS").unwrap_or(2_000)
}

/// Prints how many seeds have taken each way of a call, and gives those that none has.
pub(super) fn ways_not_taken(taken: &[u64]) -> Vec<&'static str> {
  let marks = MARKS[LIFE_MARKS..].iter().zip(&taken[LIFE_MARKS..]);
  for (mark, count) in marks.clone() {
    std::println!("{count:>7} {mark}");
  }
  let not_taken = marks.filter(|(_, count)| **count == 0);
  not_taken.map(|(mark, _)| *mark).collect()
}
