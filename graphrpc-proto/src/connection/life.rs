//! A connection from its first octet to its last, whatever carries it: what each side has said,
//! what has to be said next, and when it is over.

use core::time::Duration;

use crate::{
  Ending, Event, Instant, Left, Limits, NoMemory, Octets, Parts, Turns,
  frame::{
    self, Form, Header, Kind, MAX_BODY, Number, NumberOrder, Numbers, Ping, Pong, RawNumber, Side,
    TopicBody,
  },
  memory::{Buffer, Own},
  options::Said,
  queue::NEED_OF_ANY,
  record::{AwayWords, Code, Hello, List, RecordError, Takes},
  table::CallTable,
  window::Window,
};

#[cfg(any(feature = "simulation", test))]
use super::owed::{MOST_PONGS, MOST_REFUSALS, MOST_USELESS};
use super::{
  few::Few,
  marks::{Mark, Marks},
  owed::{Patience, Pongs, Refusals, Why},
  reader::{Body, Come, Keep},
  room::room_frame,
  silence::Silence,
  writer::Frame,
};

/// The word `one_way` in the head of a call.
pub(super) const ONE_WAY: u32 = 5;

/// The word `step` in the head of a call.
pub(super) const STEP: u32 = 11;

/// A piece of an item or of an event, or a `ROOM`, has no use when it is smaller than this.
pub(super) const LEAST: u32 = 1_024;

/// How far a connection has come.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Stage {
  /// One of the two `HELLO`s is missing.
  Greeting,
  /// Both are there.
  Open,
  /// This side has said that it takes nothing new. What runs goes on.
  Leaving,
  /// Nothing is read any more. An `AWAY` may still have to go, and nothing else.
  Ending,
  /// Nothing is read or written any more.
  Over,
}

/// The `HELLO` of this side.
enum Mine {
  /// A server's place for it. It is written when the program has said yes.
  Place(Buffer),
  /// It goes next.
  Due(Buffer),
  /// Its first octet has gone, or none ever will.
  Gone,
}

/// An `AWAY` of this side that has not begun.
struct Farewell {
  code: Code,
  words: Buffer,
}

/// The latest `AWAY` of the peer.
pub(super) struct Theirs {
  number: Number,
  code: Code,
  /// Its body, or nothing: it had no words, or there was no memory for them.
  body: Buffer,
}

impl Theirs {
  /// The highest call that the peer has taken.
  pub(super) const fn number(&self) -> Number {
    self.number
  }
}

/// What the program has not been told yet.
pub(super) struct Events {
  pub(super) hello: bool,
  pub(super) free: bool,
  pub(super) away: Option<Code>,
  pub(super) closed: Option<Code>,
  /// The last event has been made, and no other one is.
  pub(super) is_closed: bool,
}

/// What can go next.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Next {
  Hello,
  Away,
  Pong,
  Ping,
  Room,
  Refusal,
  CallSmall(usize),
  Item,
}

/// What becomes of a frame of which the head is there.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Judgement {
  Read,
  /// Octets stream straight into the call's growing item.
  Item,
  /// Its body is thrown away.
  Pass,
  /// It may not begin before something has been written.
  NotYet,
}

/// Owned octets slice held by `Life` while the writer finishes writing a frame that has begun.
pub(super) struct WritingOctets<P: Parts> {
  pub(super) octets: Octets<P>,
  pub(super) start: usize,
  pub(super) end: usize,
}

impl<P: Parts> WritingOctets<P> {
  pub(super) fn as_slice(&self) -> &[u8] {
    self
      .octets
      .as_ref()
      .get(self.start..self.end)
      .unwrap_or_default()
  }
}

/// What a connection is beside its carrier.
pub(super) struct Life<P: Parts> {
  pub(super) side: Side,
  pub(super) limits: Limits,
  /// What a server says of itself. A client has written it into its `HELLO`.
  flavors: &'static [&'static [u8]],
  schema: Option<&'static [u8]>,
  pub(super) busy_after: Option<u32>,

  pub(super) stage: Stage,
  /// Nobody waits for what still has to go: the peer is dead, or the carrier takes nothing.
  is_cut: bool,

  began: P::Instant,
  pub(super) now: P::Instant,
  /// The call that is running has said what time it is.
  is_told: bool,
  silence: Silence<P::Instant>,
  /// When the peer's credentials end.
  expires: Option<P::Instant>,
  /// Until when the calls that run may go on behind an `AWAY` of this side.
  leave_by: Option<P::Instant>,
  /// That time is over and the calls have ended. What waits to be written still goes, until the last
  /// time.
  pub(super) is_past_leaving: bool,
  /// No call is over by its time, or for want of room, before this moment.
  pub(super) call_due: Option<P::Instant>,
  pub(super) patience: Patience,
  /// So many `STOP`s for a call that is over cost nothing: one for each `OPEN` that this side has read
  /// or sent, since both sides may give up a call at the same time.
  pub(super) free_stops: u64,

  mine: Mine,
  farewell: Option<Farewell>,
  /// The code of the latest `AWAY` of this side.
  my_code: Option<Code>,
  /// Frozen number of this side's first `AWAY`.
  away_number: Option<Number>,

  /// The peer's `HELLO` has come.
  is_greeted: bool,
  /// The peer's `HELLO`, as long as the program may ask for it.
  hello: Option<Buffer>,
  /// Limits advertised by the peer (wire minimums before its `HELLO`).
  pub(super) peer_takes: Takes,
  pub(super) theirs: Option<Theirs>,

  /// Connection-wide send room (from peer's `HELLO` + incoming `ROOM(0)`).
  pub(super) send_conn_room: u32,
  /// Since when that is not enough for a frame of any item.
  pub(super) short_since: Option<P::Instant>,
  /// The room of the connection towards this side (from our `HELLO`).
  pub(super) window: Window,

  /// Wire-highest client call number (at server: opened by peer; at client: whose `OPEN` began).
  pub(super) calls: Numbers,
  /// Client's local counter of assigned call numbers (may lead `calls` before `OPEN` begins).
  pub(super) assigned: Numbers,
  /// Server: highest client call number ever taken into the table.
  pub(super) highest_taken: Number,
  /// Client: the highest call of which something has come that says that the server had taken it.
  pub(super) answered: Number,
  /// Client: `open` returned `Full`, so `Event::Free` is owed once a call can open again.
  pub(super) wants_free: bool,

  pub(super) table: CallTable<P>,
  pub(super) writing_octets: Option<WritingOctets<P>>,
  /// `Turns` was asked while a call could go, and named none. It is asked again when `output` is
  /// called, and until something changes nothing waits for the carrier.
  pub(super) is_held: bool,

  pongs: Pongs,
  pub(super) refusals: Refusals,
  /// Of a refusal and a small frame of a call the refusal went last, so the call comes next.
  refusal_went: bool,

  pub(super) events: Events,
  pub(super) marks: Marks,

  /// Behind everything that lies in memory: it gives all of it back when it is dropped.
  pub(super) own: Own<P>,
}

impl<P: Parts> Life<P> {
  pub(super) fn new(said: Said<'_>, parts: P, now: P::Instant) -> Result<Self, NoMemory> {
    let (side, limits, flavors, schema, busy_after): (_, _, &'static [&'static [u8]], _, _) =
      match &said {
        Said::Client(options) => (Side::Client, options.limits, &[], None, None),
        Said::Server(options) => (
          Side::Server,
          options.limits,
          options.flavors,
          options.schema,
          options.busy_after,
        ),
      };
    let peer = match side {
      Side::Client => Side::Server,
      Side::Server => Side::Client,
    };
    let limits = limits.raised(side);
    let peer_takes = Hello::default().takes(peer);

    let mut life = Self {
      side,
      limits,
      flavors,
      schema,
      busy_after,
      stage: Stage::Greeting,
      is_cut: false,
      began: now,
      now,
      is_told: false,
      silence: Silence::new(now),
      expires: None,
      leave_by: None,
      is_past_leaving: false,
      call_due: None,
      patience: Patience::new(),
      free_stops: 0,
      mine: Mine::Gone,
      farewell: None,
      my_code: None,
      away_number: None,
      is_greeted: false,
      hello: None,
      peer_takes,
      theirs: None,
      send_conn_room: peer_takes.room_of_all,
      short_since: None,
      window: Window::new(limits.room_of_all),
      calls: Numbers::new(Side::Client),
      assigned: Numbers::new(Side::Client),
      highest_taken: Number::CONNECTION,
      answered: Number::CONNECTION,
      wants_free: false,
      table: CallTable::new(&limits),
      writing_octets: None,
      is_held: false,
      pongs: Pongs::new(),
      refusals: Refusals::new(),
      refusal_went: false,
      events: Events {
        hello: false,
        free: false,
        away: None,
        closed: None,
        is_closed: false,
      },
      marks: Marks::default(),
      own: Own::new(parts),
    };

    match said {
      Said::Client(options) => {
        let flavor = [options.flavor];
        let hello = Hello {
          flavors: List::of(&flavor),
          room: Some(life.limits.room),
          room_of_all: Some(life.limits.room_of_all),
          item: Some(life.limits.item),
          who: options.who,
          schema: options.schema,
          ..Hello::default()
        };
        if let Some(mut place) = life.place_for(&hello)? {
          let written = place.fill(hello.encoded_len(), |out| hello.write(Side::Client, out));
          life.mine = Mine::Due(place);
          if written.is_err() {
            life.cannot_say(Code::INTERNAL);
          }
        }
      }
      Said::Server(_) => {
        // The longest that it can become.
        let hello = life.hello_of_server(Some(u32::MAX));
        if let Some(place) = life.place_for(&hello)? {
          life.mine = Mine::Place(place);
        }
        life.refusals.begin(&mut life.own)?;
      }
    }

    Ok(life)
  }

  /// Memory for a `HELLO` of this side. One that is longer than a body can be is never said: the
  /// connection is over, and its program reads why.
  fn place_for(&mut self, hello: &Hello<'_>) -> Result<Option<Buffer>, NoMemory> {
    let len = hello.encoded_len();
    if len > MAX_BODY as usize {
      self.cannot_say(Code::TOO_LONG);
      return Ok(None);
    }
    self.own.buffer(len).map(Some)
  }

  fn cannot_say(&mut self, why: Code) {
    self.my_code = Some(why);
    self.over();
  }

  const fn hello_of_server(&self, until: Option<u32>) -> Hello<'static> {
    Hello {
      flavors: List::of(self.flavors),
      calls: Some(self.limits.calls),
      room: Some(self.limits.room),
      room_of_all: Some(self.limits.room_of_all),
      room_of_blob: None,
      item: Some(self.limits.item),
      request: Some(self.limits.request),
      blobs: None,
      topics: None,
      can: None,
      who: None,
      until,
      schema: self.schema,
    }
  }

  const fn peer(&self) -> Side {
    match self.side {
      Side::Client => Side::Server,
      Side::Server => Side::Client,
    }
  }

  /// It is `now`. A moment that lies before the last one counts as that one.
  ///
  /// Credentials end here and not in `run`: whoever comes late with that must not let the peer go on
  /// behind the end.
  pub(super) fn tick(&mut self, now: P::Instant) {
    self.is_told = true;
    self.now = self.now.max(now);
    if self.is_due(self.expires_at()) {
      self.marks.set(Mark::Expired);
      self.breaks(Code::UNAUTHENTICATED);
    }
  }

  // ---- how far it has come

  pub(super) const fn is_reading(&self) -> bool {
    matches!(self.stage, Stage::Greeting | Stage::Open | Stage::Leaving)
  }

  pub(super) const fn is_over(&self) -> bool {
    matches!(self.stage, Stage::Over)
  }

  /// Both `HELLO`s are there, and what comes is read.
  pub(super) const fn is_open(&self) -> bool {
    matches!(self.stage, Stage::Open | Stage::Leaving)
  }

  pub(super) const fn is_leaving(&self) -> bool {
    matches!(self.stage, Stage::Leaving)
  }

  pub(super) const fn has_running_handlers(&self) -> bool {
    self.table.running_handlers() > 0
  }

  /// Whether so much memory is out that no new call is taken. What the tables of this connection and
  /// its turns hold does not count: it stays when the calls have gone, so they would never be taken
  /// again.
  pub(super) fn is_tight(&mut self) -> bool {
    let tables = self.table.kept().saturating_add(self.refusals.asked());
    let kept = tables.saturating_add(self.own.turns().kept());
    self.own.is_tight(kept)
  }

  pub(super) fn writing_octets(&self) -> &[u8] {
    self
      .writing_octets
      .as_ref()
      .map_or(&[], WritingOctets::as_slice)
  }

  /// The connection ends with this code, if it has not ended already.
  pub(super) fn ends(&mut self, code: Code, words: &AwayWords<'_>) {
    if self.is_reading() {
      self.ends_with(code, words);
    }
  }

  /// Nothing more is read, and what may still have to go is the `AWAY` with this code. It takes the
  /// place of one that has not begun.
  ///
  /// `SILENT` has one end, whoever says it: the peer is given up.
  fn ends_with(&mut self, code: Code, words: &AwayWords<'_>) {
    let had_open = self.table.open_count() > 0;
    self.my_code = Some(code);
    self.away_number.get_or_insert(self.highest_taken);
    self.wants_free = false;
    self.events.free = false;
    self.end_all_calls_on_close();
    self.stop();
    if !self.is_over() {
      let farewell = self.farewell(code, words);
      if let Some(before) = self.farewell.replace(farewell) {
        self.own.release(before.words);
        self.marks.set(Mark::AwayReplaced);
      }
    }
    if code == Code::SILENT {
      self.give_up(had_open);
    }
  }

  /// What still has to go is tried once, and nobody waits for it.
  fn give_up(&mut self, had_open: bool) {
    self.is_cut = true;
    self.close(had_open);
  }

  /// Nothing is read any more, and a `HELLO` that has not begun never goes. An `AWAY` in its place is
  /// a refusal, and only a server can refuse: a client that has said nothing yet goes without a word.
  fn stop(&mut self) {
    self.stage = Stage::Ending;
    if self.take_back_hello() && self.side == Side::Client {
      self.marks.set(Mark::Unsaid);
      self.over();
    }
  }

  /// Whether the `HELLO` of this side had not begun.
  fn take_back_hello(&mut self) -> bool {
    match core::mem::replace(&mut self.mine, Mine::Gone) {
      Mine::Place(place) | Mine::Due(place) => {
        self.own.release(place);
        true
      }
      Mine::Gone => false,
    }
  }

  pub(super) fn breaks(&mut self, code: Code) {
    let after = self.after_of(code);
    self.ends(
      code,
      &AwayWords {
        after,
        ..AwayWords::default()
      },
    );
  }

  /// When somebody may come again to whom this machine says this code: there is a time for `BUSY`.
  pub(super) fn after_of(&self, code: Code) -> Option<u32> {
    self.busy_after.filter(|_| code == Code::BUSY)
  }

  /// Without memory for the words, or room for them in one body, the two numbers go alone.
  fn farewell(&mut self, code: Code, words: &AwayWords<'_>) -> Farewell {
    let number = self.my_away_number();
    let len = words.encoded_len();
    let numbers = frame::Away::new(number, code.raw()).encoded_len();
    let fits = numbers
      .checked_add(len)
      .is_some_and(|len| len <= MAX_BODY as usize);

    let mut place = Buffer::new();
    if len > 0 && fits {
      match self.own.buffer(len) {
        Ok(memory) => place = memory,
        Err(NoMemory) => self.marks.set(Mark::WordsRefused),
      }
    }
    if place.fill(len, |out| words.write(out)).is_err() {
      self.own.release(core::mem::take(&mut place));
    }
    Farewell { code, words: place }
  }

  /// The number every `AWAY` of this side carries: frozen at the first `AWAY`.
  const fn my_away_number(&self) -> Number {
    match self.away_number {
      Some(number) => number,
      None => self.highest_taken,
    }
  }

  /// Nothing is read or written any more. What was not said is never said.
  pub(super) fn over(&mut self) {
    let had_open = self.table.open_count() > 0;
    self.stage = Stage::Over;
    self.wants_free = false;
    self.events.free = false;
    self.take_back_hello();
    if let Some(farewell) = self.farewell.take() {
      self.own.release(farewell.words);
    }
    self.end_all_calls_on_close();
    self.writing_octets = None;
    self.close(had_open);
  }

  fn close(&mut self, had_open: bool) {
    if self.events.is_closed {
      return;
    }

    let theirs = self.theirs.as_ref().map(|theirs| theirs.code);
    let is_error = |code: &Code| *code != Code::DONE;
    let orderly = if had_open {
      None
    } else {
      self.my_code.or(theirs)
    };
    let code = self
      .my_code
      .filter(is_error)
      .or(theirs.filter(is_error))
      .or(orderly)
      .unwrap_or(Code::CUT);
    self.events.is_closed = true;
    self.events.closed = Some(code);
  }

  /// The peer is dead, or the carrier.
  ///
  /// An `AWAY` that was to end the connection gives way to `SILENT` as long as it has not begun. It has
  /// begun with the first octet that goes out in it, the four in front of the first frame among them.
  /// From there on it keeps its code, since the peer may still read it.
  fn cut(&mut self) {
    let had_open = self.table.open_count() > 0;
    if self.is_reading() || self.farewell.is_some() {
      self.ends_with(Code::SILENT, &AwayWords::default());
    } else {
      self.give_up(had_open);
    }
  }

  // ---- what the program says

  pub(super) fn accept(&mut self, now: P::Instant, until: Option<Duration>) {
    self.tick(now);
    if self.stage != Stage::Greeting || !self.is_greeted {
      return;
    }

    let Mine::Place(mut place) = core::mem::replace(&mut self.mine, Mine::Gone) else {
      return;
    };
    let seconds = until.map(|until| u32::try_from(until.as_secs()).unwrap_or(u32::MAX));
    let hello = self.hello_of_server(seconds);
    if place
      .fill(hello.encoded_len(), |out| hello.write(Side::Server, out))
      .is_err()
    {
      self.own.release(place);
      return self.breaks(Code::INTERNAL);
    }

    self.mine = Mine::Due(place);
    self.expires = until.and_then(|until| self.now.checked_add_duration(until));
    self.stage = Stage::Open;
    self.forget_hello();
  }

  pub(super) fn refuse(&mut self, now: P::Instant, code: Code, words: &AwayWords<'_>) {
    self.tick(now);
    if self.stage == Stage::Greeting {
      self.ends(code, words);
      self.forget_hello();
    }
  }

  pub(super) fn away(
    &mut self,
    now: P::Instant,
    until: P::Instant,
    code: Code,
    words: &AwayWords<'_>,
  ) {
    self.tick(now);
    if !self.is_open() {
      return self.refuse(now, code, words);
    }
    if code != Code::DONE {
      return self.ends(code, words);
    }

    // Behind `leave_by` the last time hangs on it, and no later moment moves it.
    let until = until.max(self.now);
    self.leave_by = Some(self.leave_by.map_or(until, |by| by.min(until)));
    if self.stage == Stage::Open {
      self.stage = Stage::Leaving;
      self.my_code = Some(code);
      self.away_number.get_or_insert(self.highest_taken);
      self.wants_free = false;
      self.events.free = false;
      self.farewell = Some(self.farewell(code, words));
      self.end_subscriptions_on_away();
    }
  }

  pub(super) fn end(&mut self, now: P::Instant) {
    self.tick(now);
    self.over();
  }

  fn forget_hello(&mut self) {
    if let Some(hello) = self.hello.take() {
      self.own.release(hello);
    }
  }

  // ---- what the program is told

  pub(super) fn poll(&mut self) -> Option<Event> {
    if core::mem::take(&mut self.events.hello) {
      return Some(Event::Hello);
    }
    if let Some((idx, event)) = self.table.poll_event() {
      self.try_free_place(idx);
      return Some(event);
    }
    if core::mem::take(&mut self.events.free) {
      return Some(Event::Free);
    }
    if let Some(code) = self.events.away.take() {
      return Some(Event::Away(code));
    }
    self.events.closed.take().map(Event::Closed)
  }

  pub(super) fn hello(&self) -> Option<Hello<'_>> {
    let hello = self.hello.as_ref()?;
    Hello::read(hello.as_slice(), self.peer()).ok()
  }

  pub(super) fn their_away(&self) -> Option<AwayWords<'_>> {
    let theirs = self.theirs.as_ref()?;
    let words = frame::Away::read(theirs.body.as_slice()).map(|away| away.records());
    Some(words.map(AwayWords::read).unwrap_or_default())
  }

  // ---- what comes

  /// When the last octet of the peer came.
  pub(super) const fn heard(&self) -> P::Instant {
    self.silence.heard()
  }

  /// Octets of the peer are there that had not been there before.
  pub(super) fn hears(&mut self) {
    self.silence.hears(self.now);
  }

  /// Whether a frame whose first octet is read now ends a long silence, so that a `PING` has a use:
  /// nothing had come or nothing had gone for long, and no `PONG` waits. `heard`: when the octet in
  /// front of it came, or nothing where that is read at this moment too.
  ///
  /// So what has lain unread behind a frame that had to wait is judged by what holds now, and not by
  /// what held when it was offered first.
  pub(super) fn ends_silence(&self, heard: Option<P::Instant>) -> bool {
    self.pongs.is_empty() && self.silence.is_long(self.now, heard.unwrap_or(self.now))
  }

  /// Judges a frame by its head, before an octet of its body is read. The reader has looked at the
  /// length.
  ///
  /// # Errors
  ///
  /// The code with which the connection ends.
  pub(super) fn judge(&mut self, header: &Header) -> Result<Judgement, Code> {
    let kind = header.kind();
    let number = number_of(header);
    let length = header.length();

    if !self.is_greeted {
      let is_first = match kind {
        Kind::Hello => true,
        // A server that refuses says so in place of its `HELLO`.
        Kind::Away => self.side == Side::Client,
        _ => false,
      };
      return if is_first && number.is_connection() {
        Ok(Judgement::Read)
      } else {
        Err(Code::PROTOCOL)
      };
    }

    let is_from_server = self.side == Side::Client;
    match kind {
      Kind::Unknown(_) => {
        self.marks.set(Mark::PassedOver);
        self.useless()?;
        Ok(Judgement::Pass)
      }

      // A second one; and blobs, of which nobody has said that he takes them.
      Kind::Hello | Kind::BlobPiece | Kind::BlobLast => Err(Code::PROTOCOL),

      Kind::Ping | Kind::Pong | Kind::Away if !number.is_connection() => Err(Code::PROTOCOL),
      Kind::Ping if self.pongs.is_full() => {
        self.marks.set(Mark::PingHeld);
        Ok(Judgement::NotYet)
      }
      Kind::Ping | Kind::Pong | Kind::Away => Ok(Judgement::Read),

      // From a server it would be a push, and nobody has said that he takes one.
      Kind::Open if is_from_server => Err(Code::PROTOCOL),
      Kind::Open => self.judge_open(number),

      Kind::Room if number.is_connection() => Ok(Judgement::Read),

      Kind::Fail | Kind::EventPiece | Kind::Event | Kind::Topic if !is_from_server => {
        Err(Code::PROTOCOL)
      }

      Kind::ItemPiece
      | Kind::Item
      | Kind::ItemLast
      | Kind::End
      | Kind::Fail
      | Kind::Stop
      | Kind::Room => self.judge_call_frame(header),

      // No call of this side hears the topic: a `STOP` may have been on its way.
      Kind::EventPiece | Kind::Event => {
        self.counts(kind, length)?;
        Ok(Judgement::Pass)
      }
      Kind::Topic => Ok(Judgement::Read),
    }
  }

  /// A frame for a call that is over is dropped. One for a call that never was breaks a rule, and so
  /// does one for a call that is open, since no call hears a topic in this part.
  fn must_be_over(&self, call: Number) -> Result<(), Code> {
    let place = self.table.find_number(call);
    let is_open = place
      .and_then(|idx| self.table.slot(idx))
      .is_some_and(|slot| !slot.state.is_over());
    match self.calls.check(call) {
      Ok(NumberOrder::NotAboveHighest) if !is_open => Ok(()),
      _ => Err(Code::PROTOCOL),
    }
  }

  /// There is no memory to gather the body of this frame. Says what is kept of it instead.
  ///
  /// # Errors
  ///
  /// The code with which the connection ends.
  pub(super) fn cannot_gather(&mut self, header: &Header) -> Result<Keep, Code> {
    match header.kind() {
      Kind::Open => {
        if self.stage == Stage::Leaving {
          self.marks.set(Mark::OpenDropped);
        } else {
          self.marks.set(Mark::OpenRefused);
          self.push_refusal(number_of(header), Why::Busy(self.busy_after));
        }
        Ok(Keep::Nothing)
      }
      // Why the call ended stands in front of everything else.
      Kind::Fail => Ok(Keep::Front),
      Kind::End => {
        self.end_without_memory(number_of(header));
        Ok(Keep::Nothing)
      }
      Kind::Away => {
        self.marks.set(Mark::AwayRefused);
        Ok(Keep::Front)
      }
      _ => {
        self.marks.set(Mark::HelloRefused);
        Err(Code::BUSY)
      }
    }
  }

  /// All of a frame has come.
  ///
  /// # Errors
  ///
  /// The code with which the connection ends.
  pub(super) fn has_come(&mut self, frame: Come<'_>) -> Result<(), Code> {
    let Come {
      header,
      ends_silence,
      body,
    } = frame;
    match header.kind() {
      _ if matches!(body, Body::Gone) => Ok(()),
      _ if matches!(body, Body::Item) => self.item_has_come(&header),
      Kind::Hello => self.hello_has_come(body),
      Kind::Away => self.away_has_come(body),
      kind => {
        // What becomes of a frame does not hang on whether it came whole. So what it took to put it
        // together is not out any more when it is read.
        let mut body = body;
        body.uncount(&mut self.own);
        self.read(kind, number_of(&header), ends_silence, &body)
      }
    }
  }

  fn hello_has_come(&mut self, body: Body<'_>) -> Result<(), Code> {
    match Hello::read(body.as_slice(), self.peer()) {
      Ok(hello) if self.side == Side::Server && !self.has_flavor_of(&hello) => self.ends(
        Code::FLAVOR,
        &AwayWords {
          flavors: List::of(self.flavors),
          ..AwayWords::default()
        },
      ),
      Ok(hello) => {
        let takes = hello.takes(self.peer());
        let Ok(kept) = body.keep(&mut self.own) else {
          self.marks.set(Mark::HelloRefused);
          return Err(Code::BUSY);
        };
        self.hello = Some(kept);
        self.peer_takes = takes;
        self.send_conn_room = takes.room_of_all;
        self.is_greeted = true;
        self.events.hello = true;
        if self.side == Side::Client {
          self.stage = Stage::Open;
          self.check_free();
        }
        return Ok(());
      }
      Err(RecordError::Protocol) => self.breaks(Code::PROTOCOL),
      Err(RecordError::Version(_)) => self.breaks(Code::VERSION),
      Err(RecordError::UnknownWord { word, .. }) => self.ends(
        Code::UNKNOWN_WORD,
        &AwayWords {
          word: Some(word),
          ..AwayWords::default()
        },
      ),
    }

    body.release(&mut self.own);
    Ok(())
  }

  fn has_flavor_of(&self, hello: &Hello<'_>) -> bool {
    let flavors: &[&[u8]] = self.flavors;
    hello
      .flavors
      .iter()
      .next()
      .is_some_and(|flavor| flavors.contains(&flavor))
  }

  fn away_has_come(&mut self, body: Body<'_>) -> Result<(), Code> {
    let read = frame::Away::read(body.as_slice()).map(|away| {
      let code = Code::from_raw(away.code());
      (away.highest(), code, away.records().is_empty())
    });
    let Ok((number, code, is_bare)) = read else {
      body.release(&mut self.own);
      return Err(Code::PROTOCOL);
    };

    // The first one says which calls were never taken, and no later one can say it anew: a call that
    // was taken would be sent a second time. So would one of which something has come already.
    let is_first = self.theirs.is_none();
    let is_right = match &self.theirs {
      Some(first) => number == first.number,
      None => self.is_mine(number) && number >= self.answered,
    };
    if !is_right {
      body.release(&mut self.own);
      return Err(Code::PROTOCOL);
    }

    let body = match body {
      // There was no memory to gather it.
      Body::Front(_) => Buffer::new(),
      body if is_bare => {
        body.release(&mut self.own);
        Buffer::new()
      }
      body => body.keep(&mut self.own).unwrap_or_else(|NoMemory| {
        self.marks.set(Mark::AwayRefused);
        Buffer::new()
      }),
    };
    let theirs = Theirs { number, code, body };
    if let Some(before) = self.theirs.replace(theirs) {
      self.marks.set(Mark::AwayAgain);
      self.own.release(before.body);
    }

    self.wants_free = false;
    self.events.free = false;
    self.events.away = Some(code);

    if is_first {
      self.on_their_first_away(number);
    }
    if self.stage == Stage::Greeting || code != Code::DONE {
      self.over();
    }
    Ok(())
  }

  /// A number that this side has given to a call on the wire, or 0.
  fn is_mine(&self, number: Number) -> bool {
    let highest = match self.side {
      Side::Client => self.calls.highest_or_zero(),
      Side::Server => Number::CONNECTION,
    };
    number.is_connection() || number.opener() == Some(self.side) && number <= highest
  }

  fn read(
    &mut self,
    kind: Kind,
    number: Number,
    ends_silence: bool,
    body: &Body<'_>,
  ) -> Result<(), Code> {
    const BROKEN: Code = Code::PROTOCOL;
    if kind == Kind::Fail {
      return self.fail_has_come(number, body);
    }
    let body = body.as_slice();
    match kind {
      Kind::Open => self.open_has_come(number, body),
      Kind::End => self.end_has_come(number, body),
      Kind::Ping => {
        let ping = Ping::read(body).map_err(|_| BROKEN)?;
        if !ends_silence {
          self.useless()?;
        }
        self.pongs.push(ping.payload());
        Ok(())
      }
      Kind::Pong => {
        let pong = Pong::read(body).map_err(|_| BROKEN)?;
        if self.silence.is_answer(pong.payload()) {
          Ok(())
        } else {
          self.useless()
        }
      }
      Kind::Stop => self.stop_has_come(number, body),
      Kind::Room => self.room_has_come(number, body),
      Kind::Topic => match TopicBody::read(body, Form::Pipe) {
        Ok(TopicBody::Attach(call) | TopicBody::Detach(call)) => self.must_be_over(call),
        Ok(TopicBody::Lost(lost)) => self.must_be_over(lost.call()),
        Ok(TopicBody::Stream(_)) | Err(_) => Err(BROKEN),
      },
      _ => Ok(()),
    }
  }

  /// A frame without a use has come.
  pub(super) fn useless(&mut self) -> Result<(), Code> {
    let seconds = self
      .now
      .checked_duration_since(self.began)
      .map_or(0, |since| since.as_secs());
    if self.patience.bears(seconds) {
      return Ok(());
    }
    self.marks.set(Mark::Flood);
    Err(Code::FLOOD)
  }

  // ---- what goes

  /// What priority-1 or priority-2 frame goes next, if any. Nothing overtakes.
  pub(super) fn next_small(&self) -> Option<Next> {
    if self.is_over() {
      return None;
    }
    if matches!(self.mine, Mine::Due(_)) {
      return Some(Next::Hello);
    }
    if self.farewell.is_some() {
      return Some(Next::Away);
    }
    if !self.is_open() {
      return None;
    }
    if !self.pongs.is_empty() {
      return Some(Next::Pong);
    }
    if self.silence.ping().is_some() {
      return Some(Next::Ping);
    }
    if self.owes_room() {
      return Some(Next::Room);
    }

    // One and one, as long as there are both. So neither waits for ever behind the other, however many
    // calls the peer opens that are refused.
    let refusal = self.refusals.first().map(|_| Next::Refusal);
    let call = self.table.first_small().map(Next::CallSmall);
    if self.refusal_went {
      call.or(refusal)
    } else {
      refusal.or(call)
    }
  }

  /// Whether anything (small frame or sendable item) can currently be written.
  pub(super) fn has_output(&self) -> bool {
    self.next_small().is_some() || (self.is_open() && !self.is_held && self.has_item())
  }

  /// Whether a call can write a frame of an item, by its own room and by that of the connection.
  ///
  /// The connection's has to be enough for any item. With less, those with a short one could go and
  /// the others could not, and the turns would go over all the others for each frame.
  pub(super) const fn has_item(&self) -> bool {
    self.send_conn_room >= NEED_OF_ANY && self.table.has_ready()
  }

  /// The frame that `next` would be. Looking takes nothing.
  pub(super) fn frame(&self, next: Next) -> Option<Frame> {
    let mut small = Few::new();
    match next {
      Next::Hello => match &self.mine {
        Mine::Due(hello) => Frame::new(Kind::Hello, small, hello.len()),
        Mine::Place(_) | Mine::Gone => None,
      },
      Next::Away => {
        let farewell = self.farewell.as_ref()?;
        let mut numbers = [0; frame::Away::PREFIX_MAX_LEN];
        let len =
          frame::Away::new(self.my_away_number(), farewell.code.raw()).write_prefix(&mut numbers);
        small.push(numbers.get(..len)?);
        Frame::new(Kind::Away, small, farewell.words.len())
      }
      Next::Pong => {
        small.push(&self.pongs.first()?);
        Frame::new(Kind::Pong, small, 0)
      }
      Next::Ping => {
        small.push(&self.silence.ping()?.payload());
        Frame::new(Kind::Ping, small, 0)
      }
      Next::Room => room_frame(Number::CONNECTION, self.window.granted()),
      Next::Refusal => {
        let refusal = self.refusals.first()?;
        let mut body = [0; super::writer::SMALL];
        let len = refusal.failure().write(&mut body).ok()?;
        small.push(body.get(..len)?);
        Frame::numbered(Kind::Fail, refusal.call.raw(), small, 0)
      }
      Next::CallSmall(idx) => self.call_small_frame(idx),
      Next::Item => None,
    }
  }

  /// The first octet of `next` goes: from here on it is not waiting any more. Gives `(buffer,
  /// extra_len)` standing behind its small body.
  pub(super) fn begins(&mut self, next: Next) -> (Buffer, usize) {
    match next {
      Next::Hello => {
        if let Mine::Due(hello) = core::mem::replace(&mut self.mine, Mine::Gone) {
          return (hello, 0);
        }
      }
      Next::Away => {
        if let Some(farewell) = self.farewell.take() {
          return (farewell.words, 0);
        }
      }
      Next::Pong => self.pongs.take_first(),
      Next::Ping => self.silence.ping_begins(),
      Next::Room => self.window.room_begins(),
      Next::Refusal => {
        self.refusal_went = true;
        self.refusals.take_first();
      }
      Next::CallSmall(idx) => {
        self.refusal_went = false;
        return self.begins_call_small(idx);
      }
      Next::Item => {}
    }
    (Buffer::new(), 0)
  }

  /// The last octet of `next` has gone.
  pub(super) fn has_gone(&mut self, next: Next, rest: Buffer) {
    self.own.release(rest);
    self.writing_octets = None;
    if next == Next::Ping && self.silence.ping_has_gone(self.now) {
      self.marks.set(Mark::HeardBeforeAsked);
    }
  }

  /// Octets have gone.
  pub(super) fn says(&mut self) {
    self.silence.says(self.now);
  }

  /// Looks where the connection stands, behind every call. `is_writing`: a frame has begun, and its
  /// last octet has not gone.
  pub(super) fn settle(&mut self, is_writing: bool) {
    self.leaves_if_done(is_writing);
    let waits = self.waits(is_writing);
    if !waits && self.stage == Stage::Ending {
      self.close(false);
    }

    // Behind a call without a time `now` may lie far back, and nobody has asked the carrier since.
    let now = core::mem::take(&mut self.is_told).then_some(self.now);
    self.silence.waits(now, waits);
    if let Some(now) = now {
      self.times_who_waits(now);
    }
  }

  /// A side that leaves has come to its end when no call is open and nothing waits to be written. It
  /// reads nothing more then, wherever the carrier has cut what lies behind.
  pub(super) fn leaves_if_done(&mut self, is_writing: bool) {
    let has_open = self.table.open_count() > 0;
    if self.stage == Stage::Leaving && !has_open && !self.waits(is_writing) {
      self.stage = Stage::Ending;
    }
  }

  /// Whether something could go now, if the carrier took it.
  fn waits(&self, is_writing: bool) -> bool {
    !self.is_over() && (is_writing || self.has_output())
  }

  /// What the carrier is told behind a call of `output`.
  pub(super) fn left(&self, is_writing: bool) -> Left {
    if self.is_cut {
      return Left::End(Ending::Abort);
    }
    if self.is_over() {
      return Left::End(Ending::Close);
    }
    if is_writing || self.has_output() {
      return Left::More;
    }
    if self.stage == Stage::Ending {
      return Left::End(Ending::Linger);
    }
    Left::Nothing
  }

  #[cfg(test)]
  pub(super) const fn patience_left(&self) -> u32 {
    self.patience.left()
  }

  /// As if the program had opened every call up to this one.
  #[cfg(test)]
  pub(super) fn has_opened(&mut self, call: Number) {
    let _ = self.calls.accept(call);
    let _ = self.assigned.accept(call);
  }

  // ---- time

  pub(super) fn due(&self) -> Option<P::Instant> {
    [
      self.late_at(),
      self.expires_at(),
      self.dead_at(),
      self.stuck_at(),
      self.leave_at(),
      self.call_at(),
      self.ping_at(),
    ]
    .into_iter()
    .flatten()
    .min()
  }

  fn is_due(&self, at: Option<P::Instant>) -> bool {
    at.is_some_and(|at| at <= self.now)
  }

  pub(super) fn run(&mut self, now: P::Instant) {
    self.tick(now);
    if self.is_due(self.late_at()) {
      self.marks.set(Mark::Late);
      self.breaks(Code::TIME);
    }
    if self.is_due(self.dead_at()) {
      self.marks.set(Mark::Dead);
      self.cut();
    }
    if self.is_due(self.stuck_at()) {
      self.marks.set(Mark::Stuck);
      self.cut();
    }
    if self.is_due(self.leave_at()) {
      if self.is_past_leaving {
        self.end_all_calls_on_close();
        self.stop();
      } else {
        // One step for each `run`: whoever is late even for the last time writes once in between.
        self.marks.set(Mark::LeftUnfinished);
        self.is_past_leaving = true;
        self.end_open_calls_on_leave_timeout();
      }
    }
    if self.is_due(self.call_at()) {
      self.expire_calls();
    }
    if self.is_due(self.ping_at()) {
      self.silence.ask();
    }
  }

  /// When the peer's `HELLO` is too late. A server that waits for its own program has no limit.
  fn late_at(&self) -> Option<P::Instant> {
    if self.stage != Stage::Greeting || self.is_greeted {
      return None;
    }
    self.began.checked_add_duration(self.limits.hello)
  }

  /// When the credentials end.
  fn expires_at(&self) -> Option<P::Instant> {
    self.expires.filter(|_| self.is_open())
  }

  /// When a peer that is asked and says nothing is dead.
  fn dead_at(&self) -> Option<P::Instant> {
    if !self.is_open() {
      return None;
    }
    self.silence.dead_at(self.limits.answer)
  }

  /// When a carrier that takes nothing is given up.
  fn stuck_at(&self) -> Option<P::Instant> {
    if self.is_over() || self.is_cut {
      return None;
    }
    self.silence.stuck_at(self.limits.stuck)
  }

  /// When this side has been leaving for long enough: first the calls end, and after as long as a
  /// carrier may take nothing what still waits is cut.
  fn leave_at(&self) -> Option<P::Instant> {
    let by = self.leave_by.filter(|_| self.stage == Stage::Leaving)?;
    if self.is_past_leaving {
      by.checked_add_duration(self.limits.stuck)
    } else {
      Some(by)
    }
  }

  /// When to look which calls are over by their time, or for want of room.
  fn call_at(&self) -> Option<P::Instant> {
    self.call_due.filter(|_| self.is_open())
  }

  /// When the peer has to be asked for a sign of life.
  fn ping_at(&self) -> Option<P::Instant> {
    if !self.is_open() {
      return None;
    }
    self.silence.ping_at(self.limits.quiet)
  }
}

#[cfg(any(feature = "simulation", test))]
impl<P: Parts> Life<P> {
  /// `asked`: what the form of the connection has asked for.
  pub(super) fn check(&self, asked: usize, is_writing: bool) -> Result<(), super::Broken> {
    let limit_calls = match self.side {
      Side::Server => self.limits.calls as usize,
      Side::Client => {
        if self.is_greeted {
          self.peer_takes.calls as usize
        } else {
          0
        }
      }
    };
    self.table.check(self.side == Side::Server, limit_calls)?;

    let asked = [
      match &self.mine {
        Mine::Place(place) | Mine::Due(place) => place.asked(),
        Mine::Gone => 0,
      },
      self
        .farewell
        .as_ref()
        .map_or(0, |farewell| farewell.words.asked()),
      self.hello.as_ref().map_or(0, Buffer::asked),
      self.theirs.as_ref().map_or(0, |theirs| theirs.body.asked()),
      self.refusals.asked(),
      self.table.asked(),
    ]
    .into_iter()
    .fold(asked, usize::saturating_add);
    let has_said = !matches!(self.mine, Mine::Place(_) | Mine::Due(_));

    let rules = [
      (
        self.own.octets() == asked,
        "what the connection has taken is what its buffers and tables have asked for",
      ),
      (
        (self.send_conn_room < NEED_OF_ANY) == self.short_since.is_some(),
        "it is known since when the connection has no room for an item",
      ),
      (
        !self.is_open() || self.knows_who_starves(),
        "whoever waits for room has a time at which that ends",
      ),
      (
        self.table.octets() <= self.limits.memory as usize,
        "a connection keeps no more octets of the peer than it may",
      ),
      (
        self.window.adds_up(0),
        "the room of the connection is open or owed, and nobody holds any",
      ),
      (
        is_writing || self.writing_octets.is_none(),
        "no writing octets handle stays behind once no frame is writing",
      ),
      (
        self.pongs.len() <= MOST_PONGS,
        "no more than 16 `PONG`s wait",
      ),
      (
        self.refusals.len() <= MOST_REFUSALS,
        "no more than 1,024 refusals wait",
      ),
      (
        self.side == Side::Client || self.refusals.room() > 0,
        "a server always has memory for a refusal",
      ),
      (
        self.patience.left() <= MOST_USELESS,
        "the budget of frames without a use is never above its beginning",
      ),
      (
        !self.is_open() || self.is_greeted,
        "a connection is open only behind the `HELLO` of the peer",
      ),
      (
        self.side == Side::Client || !self.is_open() || !matches!(self.mine, Mine::Place(_)),
        "a server is open only when its program has said yes",
      ),
      (
        self.stage != Stage::Greeting || self.side == Side::Client || !has_said,
        "a server says nothing before its program has",
      ),
      (
        self.stage != Stage::Greeting || !self.silence.is_asking(),
        "nobody is asked for a sign of life before both `HELLO`s are there",
      ),
      (
        matches!(self.stage, Stage::Greeting | Stage::Open) == self.my_code.is_none()
          || self.is_over(),
        "whoever has said `AWAY` is leaving, and whoever is leaving has said it",
      ),
      (
        self.farewell.is_none() || self.my_code.is_some(),
        "an `AWAY` that waits has a code",
      ),
      (
        self.stage != Stage::Ending || has_said,
        "behind the end no `HELLO` goes any more",
      ),
      (
        !self.is_over() || self.events.is_closed,
        "whoever is over has said so",
      ),
      (
        !self.is_past_leaving || self.table.open_count() == 0,
        "no call is open behind the time to leave",
      ),
      (
        !self.is_over() || (self.table.open_count() == 0 && self.table.first_small().is_none()),
        "a connection that is over has no open call and no owed small frame",
      ),
      (
        !self.events.is_closed || !self.is_reading(),
        "behind the last event nothing is read",
      ),
      (
        self.side == Side::Server || self.refusals.len() == 0,
        "only a server refuses calls",
      ),
      (
        self.side == Side::Client || self.highest_taken <= self.calls.highest_or_zero(),
        "highest_taken never exceeds the highest client OPEN seen",
      ),
      (
        self.side == Side::Server
          || self.calls.highest_or_zero() <= self.assigned.highest_or_zero(),
        "sent client call number never exceeds assigned call number",
      ),
      (
        self.answered <= self.calls.highest_or_zero(),
        "nothing has come for a call that was never sent",
      ),
      (
        !self.is_cut || self.events.is_closed,
        "nobody waits for a connection that is cut",
      ),
      (
        self.my_code != Some(Code::SILENT) || self.is_cut,
        "whoever has said `SILENT` has given the peer up",
      ),
    ];
    match rules.into_iter().find(|(holds, _)| !holds) {
      Some((_, rule)) => Err(super::Broken::new(rule)),
      None => Ok(()),
    }
  }

  pub(super) fn digest(&self, digest: &mut super::simulation::Digest) {
    digest.flag(self.side == Side::Server);
    digest.number(match self.stage {
      Stage::Greeting => 0,
      Stage::Open => 1,
      Stage::Leaving => 2,
      Stage::Ending => 3,
      Stage::Over => 4,
    });
    digest.flag(self.is_cut);
    digest.moment(self.began, Some(self.now));
    self.silence.digest(digest, self.began);
    digest.moment(self.began, self.expires);
    digest.moment(self.began, self.leave_by);
    digest.flag(self.is_past_leaving);
    digest.moment(self.began, self.call_due);
    digest.number(u64::from(self.patience.left()));
    digest.number(self.patience.seconds());
    digest.number(self.free_stops);

    let (mine, place) = match &self.mine {
      Mine::Place(_) => (0, None),
      Mine::Due(place) => (1, Some(place)),
      Mine::Gone => (2, None),
    };
    digest.number(mine);
    digest.octets(place.map_or(&[], Buffer::as_slice));
    digest.flag(self.farewell.is_some());
    if let Some(farewell) = &self.farewell {
      digest.number(u64::from(farewell.code.raw()));
      digest.octets(farewell.words.as_slice());
    }
    digest.code(self.my_code);
    digest.flag(self.away_number.is_some());
    digest.number(self.away_number.map_or(0, Number::get));

    digest.flag(self.is_greeted);
    digest.octets(self.hello.as_ref().map_or(&[], Buffer::as_slice));
    digest.code(self.theirs.as_ref().map(|theirs| theirs.code));
    if let Some(theirs) = &self.theirs {
      digest.number(theirs.number.get());
      digest.octets(theirs.body.as_slice());
    }

    digest.number(u64::from(self.send_conn_room));
    digest.moment(self.began, self.short_since);
    self.window.digest(digest);
    digest.number(self.calls.highest_or_zero().get());
    digest.number(self.assigned.highest_or_zero().get());
    digest.number(self.highest_taken.get());
    digest.number(self.answered.get());
    digest.flag(self.wants_free);
    digest.octets(self.writing_octets());
    digest.flag(self.is_held);

    digest.size(self.pongs.len());
    for pong in self.pongs.iter() {
      digest.octets(pong);
    }
    // Not what was asked for them: how large a row is depends on the machine.
    digest.size(self.refusals.room());
    digest.flag(self.refusals.is_refused());
    digest.flag(self.refusal_went);
    digest.size(self.refusals.len());
    for refusal in self.refusals.iter() {
      let (why, more) = match refusal.why {
        Why::Busy(after) => (0, after),
        Why::UnknownWord(word) => (1, Some(word)),
        Why::Time => (2, None),
      };
      digest.number(refusal.call.get());
      digest.number(why);
      digest.flag(more.is_some());
      digest.number(u64::from(more.unwrap_or_default()));
    }

    self.table.digest(digest, self.began);

    digest.flag(self.events.hello);
    digest.flag(self.events.free);
    digest.code(self.events.away);
    digest.code(self.events.closed);
    digest.flag(self.events.is_closed);
  }
}

pub(super) fn number_of(header: &Header) -> Number {
  Number::from_raw(header.number().unwrap_or(RawNumber::ZERO))
}
