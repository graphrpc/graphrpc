//! A connection from its first octet to its last, whatever carries it: what each side has said,
//! what has to be said next, and when it is over.

use core::time::Duration;

use crate::{
  Ending, Event, Instant, Left, Limits, NoMemory, Parts,
  frame::{
    self, Form, Header, Kind, MAX_BODY, Number, NumberOrder, Numbers, Ping, Pong, RawNumber, Room,
    Side, Stop, TopicBody,
  },
  memory::{Buffer, Own},
  options::Said,
  record::{AwayWords, Code, Head, Hello, List, RecordError, Root, What},
};

#[cfg(any(feature = "simulation", test))]
use super::owed::{MOST_PONGS, MOST_REFUSALS, MOST_USELESS};
use super::{
  few::Few,
  marks::{Mark, Marks},
  owed::{Patience, Place, Pongs, Refusal, Refusals, Why},
  reader::{Body, Come, Keep},
  silence::Silence,
  writer::Frame,
};

/// The word `one_way` in the head of a call.
const ONE_WAY: u32 = 5;

/// The word `step` in the head of a call.
const STEP: u32 = 11;

/// A piece of an item or of an event, or a `ROOM`, has no use when it is smaller than this.
const LEAST: u32 = 1_024;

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
struct Theirs {
  number: Number,
  code: Code,
  /// Its body, or nothing: it had no words, or there was no memory for them.
  body: Buffer,
}

/// What the program has not been told yet.
struct Events {
  hello: bool,
  away: Option<Code>,
  closed: Option<Code>,
  /// The last event has been made, and no other one is.
  is_closed: bool,
}

/// What can go next.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Next {
  Hello,
  Away,
  Pong,
  Ping,
  Refusal,
}

/// What becomes of a frame of which the head is there.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Judgement {
  Read,
  /// Its body is thrown away.
  Pass,
  /// It may not begin before something has been written.
  NotYet,
}

/// How much of an `OPEN` with a right number is there.
enum Opening<'a> {
  /// Its head.
  Head,
  /// Its head, and no memory to gather the rest.
  Alone,
  /// All of it.
  Whole(&'a [u8]),
}

/// What a connection is beside its carrier.
pub(super) struct Life<P: Parts> {
  side: Side,
  limits: Limits,
  /// What a server says of itself. A client has written it into its `HELLO`.
  flavors: &'static [&'static [u8]],
  schema: Option<&'static [u8]>,
  busy_after: Option<u32>,

  stage: Stage,
  /// Nobody waits for what still has to go: the peer is dead, or the carrier takes nothing.
  is_cut: bool,

  began: P::Instant,
  now: P::Instant,
  silence: Silence<P::Instant>,
  /// When the peer's credentials end.
  expires: Option<P::Instant>,
  /// Until when this side may go on leaving.
  leave_by: Option<P::Instant>,
  patience: Patience,

  mine: Mine,
  farewell: Option<Farewell>,
  /// The code of the latest `AWAY` of this side.
  my_code: Option<Code>,

  /// The peer's `HELLO` has come.
  is_greeted: bool,
  /// The peer's `HELLO`, as long as the program may ask for it.
  hello: Option<Buffer>,
  theirs: Option<Theirs>,

  /// The numbers of the calls that the client has opened.
  calls: Numbers,
  pongs: Pongs,
  refusals: Refusals,

  events: Events,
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

    let mut life = Self {
      side,
      limits: limits.raised(side),
      flavors,
      schema,
      busy_after,
      stage: Stage::Greeting,
      is_cut: false,
      began: now,
      now,
      silence: Silence::new(now),
      expires: None,
      leave_by: None,
      patience: Patience::new(),
      mine: Mine::Gone,
      farewell: None,
      my_code: None,
      is_greeted: false,
      hello: None,
      theirs: None,
      calls: Numbers::new(Side::Client),
      pongs: Pongs::new(),
      refusals: Refusals::new(),
      events: Events {
        hello: false,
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
  const fn is_open(&self) -> bool {
    matches!(self.stage, Stage::Open | Stage::Leaving)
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
    self.my_code = Some(code);
    self.stop();
    if !self.is_over() {
      let farewell = self.farewell(code, words);
      if let Some(before) = self.farewell.replace(farewell) {
        self.own.release(before.words);
        self.marks.set(Mark::AwayReplaced);
      }
    }
    if code == Code::SILENT {
      self.give_up();
    }
  }

  /// What still has to go is tried once, and nobody waits for it.
  fn give_up(&mut self) {
    self.is_cut = true;
    self.close();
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
    self.ends(code, &AwayWords::default());
  }

  /// Without memory for the words, or room for them in one body, the two numbers go alone.
  fn farewell(&mut self, code: Code, words: &AwayWords<'_>) -> Farewell {
    let len = words.encoded_len();
    let numbers = frame::Away::new(self.highest_taken(), code.raw()).encoded_len();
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

  /// The highest call of the peer that this side has ever taken, open now or not. It is what each
  /// `AWAY` of this side says: the peer sends every call above it again. A call that was refused was
  /// not taken, and this machine refuses them all.
  const fn highest_taken(&self) -> Number {
    Number::CONNECTION
  }

  /// Nothing is read or written any more. What was not said is never said.
  pub(super) fn over(&mut self) {
    self.stage = Stage::Over;
    self.take_back_hello();
    if let Some(farewell) = self.farewell.take() {
      self.own.release(farewell.words);
    }
    self.close();
  }

  fn close(&mut self) {
    if self.events.is_closed {
      return;
    }

    let theirs = self.theirs.as_ref().map(|theirs| theirs.code);
    let is_error = |code: &Code| *code != Code::DONE;
    let code = self
      .my_code
      .filter(is_error)
      .or(theirs.filter(is_error))
      .or(self.my_code)
      .or(theirs)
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
    if self.is_reading() || self.farewell.is_some() {
      self.ends_with(Code::SILENT, &AwayWords::default());
    } else {
      self.give_up();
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

    self.leave_by = Some(self.leave_by.map_or(until, |by| by.min(until)));
    if self.stage == Stage::Open {
      self.stage = Stage::Leaving;
      self.my_code = Some(code);
      self.farewell = Some(self.farewell(code, words));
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
      Kind::Room | Kind::Stop => {
        self.must_be_over(number)?;
        Ok(Judgement::Read)
      }

      Kind::Fail | Kind::EventPiece | Kind::Event | Kind::Topic if !is_from_server => {
        Err(Code::PROTOCOL)
      }
      Kind::ItemPiece | Kind::Item | Kind::ItemLast | Kind::End | Kind::Fail => {
        self.must_be_over(number)?;
        if kind == Kind::ItemPiece && length < LEAST {
          self.useless()?;
        }
        Ok(Judgement::Pass)
      }
      // No call of this side hears the topic: a `STOP` may have been on its way.
      Kind::EventPiece | Kind::Event => {
        if kind == Kind::EventPiece && length < LEAST {
          self.useless()?;
        }
        Ok(Judgement::Pass)
      }
      Kind::Topic => Ok(Judgement::Read),
    }
  }

  fn judge_open(&mut self, call: Number) -> Result<Judgement, Code> {
    if self.calls.check(call) != Ok(NumberOrder::AboveHighest) {
      return Err(Code::PROTOCOL);
    }

    let judgement = self.becomes(call, Opening::Head)?;
    if judgement != Judgement::NotYet {
      // What follows for this call is dropped from here on, whatever becomes of it.
      self.calls.accept(call).map_err(|_| Code::PROTOCOL)?;
      if self.stage == Stage::Greeting {
        self.marks.set(Mark::EarlyOpen);
      }
    }
    Ok(judgement)
  }

  /// Decides what becomes of an `OPEN`, however much of it is there. Every path of one comes through
  /// here, and no other place answers one.
  ///
  /// This machine has no place for a call. So every one is refused, but what cannot be read or may not
  /// be said ends the connection.
  fn becomes(&mut self, call: Number, opening: Opening<'_>) -> Result<Judgement, Code> {
    // Behind the `AWAY` of this side nothing is decided any more. An `OPEN` is dropped without a word,
    // also one that began before: the number in that has told the caller. What was decided before
    // still goes: such a refusal says only what is true, that the call has not begun.
    if self.stage == Stage::Leaving {
      self.marks.set(Mark::OpenDropped);
      return Ok(Judgement::Pass);
    }

    let why = match opening {
      // A place for its refusal has to be there before it is read.
      Opening::Head => {
        return match self.refusals.place(&mut self.own, &mut self.marks) {
          Place::Free => Ok(Judgement::Read),
          Place::Full => Ok(Judgement::NotYet),
          Place::Never => Err(Code::BUSY),
        };
      }
      Opening::Alone => {
        self.marks.set(Mark::OpenRefused);
        Why::Busy(self.busy_after)
      }
      Opening::Whole(body) => self.why(body)?,
    };
    self.refusals.push(Refusal { call, why });
    Ok(Judgement::Pass)
  }

  /// Why a call with this head is refused.
  ///
  /// # Errors
  ///
  /// It cannot be read, or may not be said.
  fn why(&self, head: &[u8]) -> Result<Why, Code> {
    let why = match Head::read(head) {
      Ok(head) if head.bare || head.number.is_some() => return Err(Code::PROTOCOL),
      Ok(head) => match head.what {
        What::Blob(_) => return Err(Code::PROTOCOL),
        What::Method(method) if method.root() == Root::Push => return Err(Code::PROTOCOL),
        What::Chain(_) => Why::UnknownWord(STEP),
        What::Method(_) if head.one_way => Why::UnknownWord(ONE_WAY),
        What::Method(_) => Why::Busy(self.busy_after),
      },
      Err(RecordError::UnknownWord { step: Some(_), .. }) => Why::UnknownWord(STEP),
      Err(RecordError::UnknownWord { word, .. }) => Why::UnknownWord(word),
      Err(RecordError::Protocol | RecordError::Version(_)) => return Err(Code::PROTOCOL),
    };
    Ok(why)
  }

  /// A frame for a call whose number has been there is dropped, since no call is open. One for a call
  /// that never was breaks a rule.
  fn must_be_over(&self, call: Number) -> Result<(), Code> {
    match self.calls.check(call) {
      Ok(NumberOrder::NotAboveHighest) => Ok(()),
      Ok(NumberOrder::AboveHighest) | Err(_) => Err(Code::PROTOCOL),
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
        self.becomes(number_of(header), Opening::Alone)?;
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
      Kind::Hello => self.hello_has_come(body),
      Kind::Away => self.away_has_come(body),
      kind => {
        let read = self.read(kind, number_of(&header), ends_silence, body.as_slice());
        body.release(&mut self.own);
        read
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
      Ok(_) => {
        let Ok(hello) = body.keep(&mut self.own) else {
          self.marks.set(Mark::HelloRefused);
          return Err(Code::BUSY);
        };
        self.hello = Some(hello);
        self.is_greeted = true;
        self.events.hello = true;
        if self.side == Side::Client {
          self.stage = Stage::Open;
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
    // was taken would be sent a second time.
    let is_right = match &self.theirs {
      Some(first) => number == first.number,
      None => self.is_mine(number),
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

    self.events.away = Some(code);
    if self.stage == Stage::Greeting || code != Code::DONE {
      self.over();
    }
    Ok(())
  }

  /// A number that this side has given to a call, or 0.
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
    body: &[u8],
  ) -> Result<(), Code> {
    const BROKEN: Code = Code::PROTOCOL;
    match kind {
      Kind::Open => self.becomes(number, Opening::Whole(body)).map(|_| ()),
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
      Kind::Stop => {
        Stop::read(body).map_err(|_| BROKEN)?;
        self.useless()
      }
      Kind::Room => {
        let room = Room::read(body).map_err(|_| BROKEN)?;
        if room.octets().get() < LEAST {
          self.useless()?;
        }
        Ok(())
      }
      Kind::Topic => match TopicBody::read(body, Form::Pipe) {
        Ok(TopicBody::Attach(call) | TopicBody::Detach(call)) => self.must_be_over(call),
        Ok(TopicBody::Lost(lost)) => self.must_be_over(lost.call()),
        Ok(TopicBody::Stream(_)) | Err(_) => Err(BROKEN),
      },
      _ => Ok(()),
    }
  }

  /// A frame without a use has come.
  fn useless(&mut self) -> Result<(), Code> {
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

  /// What goes next, if anything can go. Nothing overtakes: it is this one or none.
  pub(super) fn next(&self) -> Option<Next> {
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
    self.refusals.first().map(|_| Next::Refusal)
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
          frame::Away::new(self.highest_taken(), farewell.code.raw()).write_prefix(&mut numbers);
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
      Next::Refusal => {
        let refusal = self.refusals.first()?;
        let mut body = [0; super::writer::SMALL];
        let len = refusal.failure().write(&mut body).ok()?;
        small.push(body.get(..len)?);
        Frame::numbered(Kind::Fail, refusal.call.raw(), small, 0)
      }
    }
  }

  /// The first octet of `next` goes: from here on it is not waiting any more. Gives what the frame has
  /// behind its small body.
  pub(super) fn begins(&mut self, next: Next) -> Buffer {
    match next {
      Next::Hello => {
        if let Mine::Due(hello) = core::mem::replace(&mut self.mine, Mine::Gone) {
          return hello;
        }
      }
      Next::Away => {
        if let Some(farewell) = self.farewell.take() {
          return farewell.words;
        }
      }
      Next::Pong => self.pongs.take_first(),
      Next::Ping => self.silence.ping_begins(),
      Next::Refusal => self.refusals.take_first(),
    }
    Buffer::new()
  }

  /// The last octet of `next` has gone.
  pub(super) fn has_gone(&mut self, next: Next, rest: Buffer) {
    self.own.release(rest);
    if next == Next::Ping && self.silence.ping_has_gone(self.now) {
      self.marks.set(Mark::HeardBeforeAsked);
    }
  }

  /// Octets have gone.
  pub(super) fn says(&mut self) {
    self.silence.says(self.now);
  }

  /// Looks where the connection stands. `is_writing`: a frame has begun, and its last octet has not
  /// gone.
  pub(super) fn settle(&mut self, is_writing: bool) {
    let waits = !self.is_over() && (is_writing || self.next().is_some());
    if !waits && self.stage == Stage::Leaving {
      self.stage = Stage::Ending;
    }
    if !waits && self.stage == Stage::Ending {
      self.close();
    }
    self.silence.waits(self.now, waits);
  }

  /// What the carrier is told behind a call of `output`.
  pub(super) fn left(&self, is_writing: bool) -> Left {
    if self.is_cut {
      return Left::End(Ending::Abort);
    }
    if self.is_over() {
      return Left::End(Ending::Close);
    }
    if is_writing || self.next().is_some() {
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
  }

  // ---- time

  pub(super) fn due(&self) -> Option<P::Instant> {
    [
      self.late_at(),
      self.expires_at(),
      self.dead_at(),
      self.stuck_at(),
      self.leave_at(),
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
      self.marks.set(Mark::LeftUnfinished);
      self.stop();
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

  /// When this side has been leaving for long enough: what still waits is not written any more.
  fn leave_at(&self) -> Option<P::Instant> {
    self.leave_by.filter(|_| self.stage == Stage::Leaving)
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
  pub(super) fn check(&self, asked: usize) -> Result<(), super::Broken> {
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
        self.pongs.len() <= MOST_PONGS,
        "no more than 16 `PONG`s wait",
      ),
      (
        self.refusals.len() <= MOST_REFUSALS,
        "no more than 1,024 refusals wait",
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
        !self.events.is_closed || !self.is_reading(),
        "behind the last event nothing is read",
      ),
      (
        self.side == Side::Server || self.refusals.len() == 0,
        "only a server refuses calls",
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
    digest.number(u64::from(self.patience.left()));
    digest.number(self.patience.seconds());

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

    digest.flag(self.is_greeted);
    digest.octets(self.hello.as_ref().map_or(&[], Buffer::as_slice));
    digest.code(self.theirs.as_ref().map(|theirs| theirs.code));
    if let Some(theirs) = &self.theirs {
      digest.number(theirs.number.get());
      digest.octets(theirs.body.as_slice());
    }

    digest.number(self.calls.highest_or_zero().get());
    digest.size(self.pongs.len());
    for pong in self.pongs.iter() {
      digest.octets(pong);
    }
    // Not what was asked for them: how large a row is depends on the machine.
    digest.size(self.refusals.room());
    digest.flag(self.refusals.is_refused());
    digest.size(self.refusals.len());
    for refusal in self.refusals.iter() {
      let (why, more) = match refusal.why {
        Why::Busy(after) => (0, after),
        Why::UnknownWord(word) => (1, Some(word)),
      };
      digest.number(refusal.call.get());
      digest.number(why);
      digest.flag(more.is_some());
      digest.number(u64::from(more.unwrap_or_default()));
    }

    digest.flag(self.events.hello);
    digest.code(self.events.away);
    digest.code(self.events.closed);
    digest.flag(self.events.is_closed);
  }
}

fn number_of(header: &Header) -> Number {
  Number::from_raw(header.number().unwrap_or(RawNumber::ZERO))
}
