//! The machine: one connection, from its first octet to its last.

#![deny(
  clippy::arithmetic_side_effects,
  clippy::expect_used,
  clippy::indexing_slicing,
  clippy::panic,
  clippy::todo,
  clippy::unreachable,
  clippy::unwrap_used
)]

use core::{marker::PhantomData, time::Duration};

use crate::{
  Call, Form, NoMemory, Parts, Plain, Role, Server,
  frame::{MAX_BODY, MAX_MESSAGE_LEN, MAX_NUMBER_VARINT_LEN},
  record::{AwayWords, Code, Hello},
  role::sealed,
};

mod calls;
pub(crate) mod few;
mod life;
mod marks;
mod owed;
mod reader;
mod room;
mod silence;
mod verbs;
mod writer;

#[cfg(any(feature = "simulation", test))]
pub(crate) mod simulation;
#[cfg(any(feature = "simulation", test))]
pub use simulation::Broken;

#[cfg(test)]
mod tests;

use life::{Judgement, Life, Next};
use marks::Mark;
use reader::{Keep, Reader};
use writer::Writer;

/// Longest single pipe frame: 1 kind + 9 number + 3 length (`16,384`) + `16,384` body = `16,397`.
const MAX_FRAME_LEN: usize = 1 + MAX_NUMBER_VARINT_LEN + 3 + MAX_BODY as usize;

const _: () = assert!(MAX_FRAME_LEN == 16_397);

/// What a pipe hands over at a time.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum PipeKind {
  /// Octets, cut wherever it happens: TCP, or TLS over it. Each side begins with the four octets
  /// `00 67 72 70`.
  Octets,
  /// Messages, as a WebSocket has them. Each one holds whole frames, and at most 32,768 octets.
  Messages,
}

/// Something that a carrier has for a connection.
#[derive(Debug)]
pub enum Input<'i> {
  /// Octets of the peer, in their order. They are not changed.
  Octets(&'i mut [u8]),
  /// A message ends here. Of octets without borders this is never said.
  Border,
  /// The octets of the peer have ended. All of them have been taken, and none will come any more.
  End,
}

/// What a connection has taken of an [`Input`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[must_use = "octets that were not taken have to be offered again"]
pub struct Took {
  /// How many octets.
  pub octets: usize,
  /// What becomes of those that come next.
  pub then: Then,
}

/// Whether a connection takes more octets.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum Then {
  /// All were taken, and more may come.
  More,
  /// No more is taken now. What is left is offered again, from its first octet on and perhaps with
  /// more behind it, when [`Connection::output`], [`Connection::run`] or a call of the program has
  /// been made.
  NotYet,
  /// No octet is taken any more.
  Never,
}

/// What is left to do behind a call of [`Connection::output`].
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[must_use = "it says when the carrier has to be closed"]
pub enum Left {
  /// More could go now, if there were room for it.
  More,
  /// Nothing can go now.
  Nothing,
  /// Nothing will ever go any more.
  ///
  /// This is about the carrier alone. Events and the ends of calls may still wait for
  /// [`Connection::poll`] and [`Connection::take`].
  End(Ending),
}

/// How a carrier is ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum Ending {
  /// Close it.
  Close,
  /// End the octets of this side. Then read on for up to 5 s, and throw away what comes: where a
  /// pipe is closed while octets of the peer still lie in it, the peer may never see the last ones
  /// of this side, and these say why the connection ends.
  Linger,
  /// Reset it, so that the peer does not take what was cut for whole. The call that says so first has
  /// written what still fitted, and none behind it writes anything.
  Abort,
}

/// A place for the octets of a connection.
#[derive(Debug)]
pub struct Out<'o> {
  octets: &'o mut [u8],
  written: usize,
}

impl<'o> Out<'o> {
  /// A place that begins at the front of `octets`.
  pub const fn new(octets: &'o mut [u8]) -> Self {
    Self { octets, written: 0 }
  }

  /// How many octets can still be written.
  pub const fn left(&self) -> usize {
    self.octets.len().saturating_sub(self.written)
  }

  /// How many octets have been written.
  pub const fn written(&self) -> usize {
    self.written
  }

  /// Writes as many of `octets` as there is room for, and says how many.
  pub fn put(&mut self, octets: &[u8]) -> usize {
    let room = self.octets.get_mut(self.written..).unwrap_or_default();
    let put = few::put(room, octets);
    self.written = self.written.saturating_add(put);
    put
  }
}

/// How a carrier has ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum End {
  /// It was closed in order.
  Closed,
  /// It broke.
  Broken,
  /// Whoever carries the connection gives it up, as when a server shuts down.
  Shutdown,
}

/// Whether a connection whose carrier has ended can be dropped.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[must_use = "a connection that says `Later` is asked again"]
pub enum Ended {
  /// Yes.
  Done,
  /// Not yet: something that the program does for it still runs. Ask again.
  Later,
}

/// What a connection tells its program.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[non_exhaustive]
pub enum Event {
  /// The `HELLO` of the peer is there: [`Connection::hello`] gives it. A server's program now says
  /// [`Connection::accept`] or [`Connection::refuse`], and nothing is answered before.
  Hello,
  /// The peer opened a call whose head is there: [`Connection::head`] gives it.
  Opened(Call),
  /// [`Connection::take`] now has an item or an end for this call. Said once until `take` returns
  /// [`Taken::Nothing`](crate::Taken::Nothing).
  Something(Call),
  /// [`Connection::give`] takes again for this call after a [`Refused::Full`](crate::Refused::Full).
  Again(Call),
  /// The peer wants no more items sent on this call. Never said behind the end of the call.
  Enough(Call, Code),
  /// A server call ended otherwise than by a verb of the program.
  ///
  /// Where [`begin`](crate::Connection::begin) had said `true` for it, the call holds its place
  /// until [`over`](crate::Connection::over), behind this event too. So a program that drops a
  /// handler here still says `over` for it.
  Stopped(Call, Code),
  /// [`Connection::open`] takes again after a [`Refused::Full`](crate::Refused::Full).
  Free,
  /// The peer takes nothing new, or ends the connection: [`Connection::their_away`] has its words.
  /// With [`Code::DONE`] what runs goes on, and with every other code it is cut.
  ///
  /// When two have come since the last time, this is the later one.
  Away(Code),
  /// The connection is over, and this is the last event.
  ///
  /// The code is the one that a side gave which ended it for a reason; [`Code::DONE`], if one side
  /// said that it would leave and no call was open; else [`Code::CUT`].
  Closed(Code),
}

/// One end of a connection.
///
/// It has no socket, no clock and no thread. Whoever carries it hands in what the peer has sent
/// ([`input`](Connection::input)), takes out what has to be sent ([`output`](Connection::output)),
/// and wakes it when time has passed ([`due`](Connection::due), [`run`](Connection::run)). Its
/// program asks what has happened ([`poll`](Connection::poll)).
///
/// `R` is the side, [`Client`](crate::Client) or [`Server`]. `F` is how it lies on its carrier, and
/// `P` what a program can exchange. `Connection<Server>` names neither.
///
/// # The gate
///
/// A server's connection answers nothing before its program has said
/// [`accept`](Connection::accept). It reads the peer's `HELLO`, refuses by itself a version, a
/// flavor or a first frame that is wrong, and asks its program for the rest: who the peer is stands
/// in [`Hello::who`].
///
/// # Time
///
/// The machine is told what time it is, by the clock of [`Parts`], and never asks for it. A moment
/// that lies before the one that it was told last counts as that one.
///
/// The calls that tell it are those with a `now`. All others, such as [`poll`](Connection::poll),
/// [`give`](Connection::give) and [`over`](Connection::over), go on with the moment that was told
/// last, and start no clock. What they leave for the carrier waits from the next call on that tells
/// the time, which as a rule is the [`output`](Connection::output) behind them.
///
/// # Calls and items
///
/// Both sides move calls and streamed items under the state tables, negotiated limits, and call
/// deadlines. Every call that fails before [`begin`](Connection::begin) or
/// [`give`](Connection::give) carries the *not begun* mark set by the machine itself.
///
/// # Memory
///
/// Every table and buffer of a connection asks [`Memory`](crate::Memory) before it grows. A refusal
/// never aborts: a connection that cannot keep the peer's `HELLO` ends with [`Code::BUSY`], a call
/// whose head or place cannot be kept is refused, and one of which an item or an end cannot be kept
/// ends. Of a failure and of an `AWAY` only the words are left out.
///
/// What becomes of the peer's octets does not hang on where the carrier has cut them, but where
/// memory is refused. A frame that lies whole in the carrier needs none to be read, and one that
/// comes in pieces does. So the head of a call that is not right may be answered with what is wrong
/// with it, or with [`Code::BUSY`] and *not begun*. Each such answer lets the caller come again, or
/// names a fault that is there.
///
/// # Example
///
/// ```
/// use core::time::Duration;
///
/// use graphrpc_proto::{
///   Budget, Client, ClientOptions, Connection, Event, Input, Out, PipeKind, Plain, Server,
///   ServerOptions,
/// };
///
/// const TOKEN: &[u8] = b"t0k3n";
///
/// let budget = Budget::new(1 << 20);
/// let now = Duration::ZERO;
///
/// let options = ClientOptions::new(b"sheer/1").with_who(TOKEN);
/// let mut client =
///   Connection::<Client>::on_pipe(options, PipeKind::Octets, Plain::new(budget.clone()), now)?;
///
/// let options = ServerOptions::new(&[b"sheer/1", b"json/1"]);
/// let mut server =
///   Connection::<Server>::on_pipe(options, PipeKind::Octets, Plain::new(budget), now)?;
///
/// let mut pipe = [0; 1_024];
///
/// // Behind every call that may change something, a program asks `poll` until it says `None`:
/// // an event can come of `output` and of the program's own calls too, not of `input` and `run`
/// // alone.
///
/// // The client speaks first.
/// let mut out = Out::new(&mut pipe);
/// let _ = client.output(now, &mut out);
/// let len = out.written();
/// assert_eq!(client.poll(), None);
/// let _ = server.input(now, Input::Octets(&mut pipe[..len]));
///
/// // The server's program looks who it is.
/// assert_eq!(server.poll(), Some(Event::Hello));
/// assert_eq!(server.poll(), None);
/// let is_known = server.hello().is_some_and(|hello| hello.who == Some(TOKEN));
/// assert!(is_known);
/// server.accept(now, Some(Duration::from_secs(3_600)));
/// assert_eq!(server.poll(), None);
///
/// let mut out = Out::new(&mut pipe);
/// let _ = server.output(now, &mut out);
/// let len = out.written();
/// assert_eq!(server.poll(), None);
/// let _ = client.input(now, Input::Octets(&mut pipe[..len]));
///
/// assert_eq!(client.poll(), Some(Event::Hello));
/// assert_eq!(client.poll(), None);
/// assert_eq!(client.hello().and_then(|hello| hello.until), Some(3_600));
/// # Ok::<(), graphrpc_proto::NoMemory>(())
/// ```
pub struct Connection<R: Role, F: Form = Pipe, P: Parts = Plain> {
  form: F,
  life: Life<P>,
  role: PhantomData<fn() -> R>,
}

/// A connection on one pipe, where every frame says whose it is.
pub struct Pipe {
  kind: PipeKind,
  reader: Reader,
  writer: Writer,
  /// How many octets of the message that is coming have been taken. Octets without borders have none.
  message: usize,
  /// So many of the octets that come next have been offered before, and were not taken.
  seen: usize,
}

impl Form for Pipe {}

impl sealed::OfForm for Pipe {
  fn is_writing(&self) -> bool {
    self.writer.is_writing()
  }

  fn let_go(&mut self, is_over: bool) -> usize {
    let read = self.reader.let_go();
    let written = if is_over { self.writer.let_go() } else { 0 };
    read.saturating_add(written)
  }
}

impl<R: Role, P: Parts> Connection<R, Pipe, P> {
  /// A connection on a pipe that was made at `now`.
  ///
  /// A client's `HELLO` can go at once. A server waits for that of its peer.
  ///
  /// Where the `HELLO` of this side would be longer than 16,384 octets, because of `who` or of the
  /// flavors, nothing is ever said: the connection is over, and its only event is
  /// [`Event::Closed`] with [`Code::TOO_LONG`].
  ///
  /// # Errors
  ///
  /// [`NoMemory`] when there is none for the `HELLO` of this side.
  pub fn on_pipe(
    options: R::Options<'_>,
    kind: PipeKind,
    parts: P,
    now: P::Instant,
  ) -> Result<Self, NoMemory> {
    let has_preface = kind == PipeKind::Octets;
    Ok(Self {
      form: Pipe {
        kind,
        reader: Reader::new(has_preface),
        writer: Writer::new(has_preface),
        message: 0,
        seen: 0,
      },
      life: Life::new(<R as sealed::OfRole>::said(options), parts, now)?,
      role: PhantomData,
    })
  }

  /// Takes what the carrier has.
  ///
  /// Octets may be cut anywhere, and that changes nothing of what becomes of them, as long as no
  /// memory is refused: see [`Connection`]. Those that are not taken stay with the carrier, and
  /// [`Took::then`] says when they are offered again. [`Then::NotYet`] is rare: 16 `PONG`s wait to be
  /// written, or 1,024 refusals or as many as there is memory for, and the peer has sent more that
  /// asks for one.
  ///
  /// Octets that are offered again are no new sign of life. More behind them is one, so whoever still
  /// reads meanwhile offers all that it has. What lies unread behind a frame that has to wait is judged
  /// when it is read, by what holds then.
  ///
  /// [`Input::End`] ends the connection. It is in order when one of the two sides had said that it
  /// would leave and no call was open.
  pub fn input(&mut self, now: P::Instant, input: Input<'_>) -> Took {
    self.life.tick(now);
    let mut octets = 0;
    let mut is_held = false;
    match input {
      Input::Octets(offered) => (octets, is_held) = self.octets(offered),
      Input::Border => {
        if self.form.kind == PipeKind::Messages {
          self.form.message = 0;
          if self.form.reader.is_inside() {
            self.life.breaks(Code::PROTOCOL);
          }
        }
      }
      Input::End => {
        if self.life.is_reading() {
          self.life.over();
        }
      }
    }
    self.settle();

    let then = if !self.life.is_reading() {
      Then::Never
    } else if is_held {
      Then::NotYet
    } else {
      Then::More
    };
    Took { octets, then }
  }

  /// Reads frame by frame. Says how many octets were taken, and whether the next frame is held.
  fn octets(&mut self, offered: &[u8]) -> (usize, bool) {
    let Self { form, life, .. } = self;
    if !life.is_reading() {
      return (0, false);
    }

    let (seen, heard) = (form.seen, life.heard());
    if offered.len() > seen {
      life.hears();
    } else if !offered.is_empty() {
      life.marks.set(Mark::OfferedAgain);
    }

    // What lies behind the longest message is not looked at: the peer has broken a rule, wherever the
    // carrier has cut it.
    let room = match form.kind {
      PipeKind::Octets => usize::MAX,
      PipeKind::Messages => MAX_MESSAGE_LEN.saturating_sub(form.message),
    };
    let (mut rest, is_too_long) = match offered.split_at_checked(room) {
      Some((front, behind)) => (front, !behind.is_empty()),
      None => (offered, false),
    };
    let had = rest.len();

    let mut is_held = false;
    while life.is_reading() {
      if !form.reader.is_inside() && !rest.is_empty() {
        // It is judged now that it is read. Only the first octet that had not been offered before can
        // end a silence of the peer: every other one is read together with the one in front of it.
        let in_front = had.saturating_sub(rest.len());
        let heard = (in_front == seen).then_some(heard);
        form.reader.begins(life.ends_silence(heard));
      }

      match form.reader.head(&mut rest, &mut life.marks) {
        Ok(Some(header)) => match life.judge(&header) {
          Ok(Judgement::Read) => form.reader.begin(header, Keep::All),
          Ok(Judgement::Item) => form.reader.begin(header, Keep::Item),
          Ok(Judgement::Pass) => form.reader.begin(header, Keep::Nothing),
          Ok(Judgement::NotYet) => {
            form.reader.hold(header);
            is_held = true;
            break;
          }
          Err(code) => {
            life.breaks(code);
            break;
          }
        },
        Ok(None) => {}
        Err(_) => {
          life.breaks(Code::PROTOCOL);
          break;
        }
      }

      // Stream item octets into `life` without borrowing `life.own` twice.
      let mut item_chunk: Option<(crate::frame::Number, &[u8])> = None;
      let body_res = form
        .reader
        .body(&mut rest, &mut life.own, &mut life.marks, |num, chunk| {
          item_chunk = Some((num, chunk));
        });
      if let Some((num, chunk)) = item_chunk {
        life.feed_item(num, chunk);
      }

      match body_res {
        Ok(Some(frame)) => match life.has_come(frame) {
          Ok(()) => life.leaves_if_done(form.writer.is_writing()),
          Err(code) => life.breaks(code),
        },
        Ok(None) => break,
        Err(header) => match life.cannot_gather(&header) {
          Ok(keep) => form.reader.begin(header, keep),
          Err(code) => life.breaks(code),
        },
      }
    }

    let taken = had.saturating_sub(rest.len());
    form.seen = seen.max(offered.len()).saturating_sub(taken);
    if form.kind == PipeKind::Messages {
      form.message = form.message.saturating_add(taken);
    }
    if is_too_long && rest.is_empty() {
      life.breaks(Code::PROTOCOL);
    }
    (taken, is_held)
  }

  /// Writes what has to go into `out`, as much as there is room for.
  ///
  /// It is called behind every [`input`](Self::input), every [`run`](Self::run) and every call of the
  /// program, and again as long as it says [`Left::More`] and the carrier takes octets. **When the
  /// carrier's own buffer is full, it is called all the same, with a place of no octets:** a carrier
  /// that takes nothing any more learns of [`Ending::Abort`] in no other way.
  ///
  /// Writing can make an event, such as [`Event::Free`]: [`poll`](Self::poll) is asked behind this
  /// call too.
  ///
  /// With [`PipeKind::Messages`] what one call has written is one message, and `out` has to have
  /// room for 32,768 octets, or for none.
  pub fn output(&mut self, now: P::Instant, out: &mut Out<'_>) -> Left {
    self.life.tick(now);
    if !self.life.is_over() {
      self.write(out);
    }
    self.settle();

    let left = self.life.left(self.form.writer.is_writing());
    if left == Left::End(Ending::Abort) {
      // That was the last chance to write.
      self.life.over();
      self.settle();
    }
    left
  }

  fn write(&mut self, out: &mut Out<'_>) {
    let Self { form, life, .. } = self;
    let before = out.written();
    loop {
      if form.writer.is_writing() {
        let Some((next, rest)) = form.writer.write(out, life.writing_octets()) else {
          break;
        };
        life.has_gone(next, rest);
      }

      // Priority 1 & 2: connection frames, refusals, and call small frames.
      if let Some(next) = life.next_small() {
        let Some(frame) = life.frame(next) else {
          break;
        };
        let can_begin = match form.kind {
          PipeKind::Octets => out.left() > 0,
          PipeKind::Messages => {
            let gone = out.written().saturating_sub(before);
            let room = out.left().min(MAX_MESSAGE_LEN.saturating_sub(gone));
            form.writer.len(&frame) <= room
          }
        };
        if !can_begin {
          break;
        }
        let (rest, extra_len) = life.begins(next);
        form.writer.begin(next, frame, rest, extra_len);
        continue;
      }

      // Priority 3: one frame from `Turns`, checking room before asking `Turns`.
      if !life.is_open() {
        break;
      }
      let can_begin_turn = match form.kind {
        PipeKind::Octets => out.left() > 0,
        PipeKind::Messages => {
          let gone = out.written().saturating_sub(before);
          let room = out.left().min(MAX_MESSAGE_LEN.saturating_sub(gone));
          MAX_FRAME_LEN.saturating_add(form.writer.preface_len()) <= room
        }
      };
      if !can_begin_turn {
        break;
      }
      let Some((frame, extra_len)) = life.next_turn() else {
        break;
      };
      form
        .writer
        .begin(Next::Item, frame, crate::memory::Buffer::new(), extra_len);
    }

    if out.written() > before {
      life.says();
    }
  }
}

impl<R: Role, F: Form, P: Parts> Connection<R, F, P> {
  /// When [`run`](Self::run) has to be called, if nothing else happens before. `None`: never.
  ///
  /// It is asked again behind every other call. It is never too late, and may be too early.
  pub fn due(&self) -> Option<P::Instant> {
    self.life.due()
  }

  /// Time has passed. Before [`due`](Self::due) this does nothing.
  ///
  /// Where octets of the peer are there as well, [`input`](Connection::input) comes first: what has
  /// come is a sign of life. Behind `run` comes [`output`](Connection::output), if need be with a
  /// place of no octets.
  pub fn run(&mut self, now: P::Instant) {
    self.life.run(now);
    self.settle();
  }

  /// The carrier is no more. What was not said is never said.
  ///
  /// As long as it answers [`Ended::Later`], the connection is not dropped and this is called again.
  /// Behind [`Ended::Done`] events and the ends of calls may still wait for [`poll`](Self::poll) and
  /// [`take`](Self::take): who wants them asks before the connection is dropped.
  pub fn end(&mut self, now: P::Instant, why: End) -> Ended {
    let (End::Closed | End::Broken | End::Shutdown) = why;
    self.life.end(now);
    self.settle();
    if self.life.has_running_handlers() {
      self.life.marks.set(Mark::CallHandlerLater);
      Ended::Later
    } else {
      Ended::Done
    }
  }

  /// What has happened, one event at a time, until there is none.
  ///
  /// [`input`](Connection::input) and [`run`](Self::run) are not alone in making events:
  /// [`output`](Connection::output) and the calls of the program make them too. So `poll` is asked
  /// until it says `None` behind every other call that may change something.
  pub fn poll(&mut self) -> Option<Event> {
    self.life.poll()
  }

  /// The `HELLO` of the peer.
  ///
  /// A client has it from [`Event::Hello`] on. A server has it until its program has answered.
  pub fn hello(&self) -> Option<Hello<'_>> {
    self.life.hello()
  }

  /// The words of the latest `AWAY` of the peer, from [`Event::Away`] on: when to come back, or
  /// which flavors there are.
  ///
  /// They are empty when there were none, and when there was no memory for them.
  pub fn their_away(&self) -> Option<AwayWords<'_>> {
    self.life.their_away()
  }

  /// This side takes nothing new.
  ///
  /// With [`Code::DONE`] what runs goes on to its end, and then the connection ends. What waits to be
  /// written goes behind the `AWAY`, also a refusal that was decided before. A call of which nothing
  /// was decided is dropped without a word: the number in the `AWAY` has told its caller.
  ///
  /// A subscription has no end of its own, so a server ends each one at once with [`Code::AWAY`], and
  /// its program hears [`Event::Stopped`]. One to which the program has given its end before, by a
  /// last item, [`finish`](Connection::finish) or [`fail`](Connection::fail), goes on to that end.
  ///
  /// At `until` every call that is still open ends, with [`Code::AWAY`] at a server and with
  /// [`Code::TIME`] at a client. At a server that is so also for a call whose program has given its
  /// end, where the last frame of the answer still waits for the carrier: the peer reads `AWAY` in
  /// place of that end. Only the `FAIL` of a [`fail`](Connection::fail) with
  /// [`When::Now`](crate::When::Now), or of an [`over`](Connection::over) that came before any end,
  /// still goes as it was said.
  ///
  /// What then waits for the carrier still goes, but not for ever:
  /// [`Limits::stuck`](crate::Limits::stuck) behind `until` the connection stops, whatever its
  /// carrier has taken. Said again, the earlier `until` holds, and behind it nothing makes that
  /// last time longer.
  ///
  /// With every other code all is cut at once. [`Code::SILENT`] gives the peer up, as the machine does
  /// by itself when the peer or the carrier is dead: [`Event::Closed`] is there at once, and the next
  /// [`output`](Connection::output) says [`Ending::Abort`].
  ///
  /// Before both `HELLO`s are there, a server refuses the peer by this, as with
  /// [`refuse`](Connection::refuse); and a client that has not begun its own goes without a word.
  ///
  /// The `words` are left out when there is no memory for them, or when they do not fit into one body
  /// of 16,384 octets.
  pub fn away(&mut self, now: P::Instant, until: P::Instant, code: Code, words: &AwayWords<'_>) {
    self.life.away(now, until, code, words);
    self.settle();
  }

  /// The last step of every call that may change something.
  pub(super) fn settle(&mut self) {
    self.life.settle(self.form.is_writing());
    if !self.life.is_reading() {
      let octets = self.form.let_go(self.life.is_over());
      self.life.own.back(octets);
    }
  }
}

impl<F: Form, P: Parts> Connection<Server, F, P> {
  /// Yes to the peer whose `HELLO` is there. From here on this side answers.
  ///
  /// `until`: for so long its credentials hold. The peer is told in whole seconds, rounded down. When
  /// the time is over, the connection ends with [`Code::UNAUTHENTICATED`] and all is cut, whichever
  /// call is the first to come behind that moment.
  ///
  /// It does nothing before [`Event::Hello`], and nothing when it was answered already.
  pub fn accept(&mut self, now: P::Instant, until: Option<Duration>) {
    self.life.accept(now, until);
    self.settle();
  }

  /// No to the peer, before or behind its `HELLO`: `code` says why, and `words` say more, as in
  /// [`away`](Connection::away).
  ///
  /// It does nothing when the peer was answered already.
  pub fn refuse(&mut self, now: P::Instant, code: Code, words: &AwayWords<'_>) {
    self.life.refuse(now, code, words);
    self.settle();
  }
}
