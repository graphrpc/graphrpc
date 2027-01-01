//! Program verbs for opening, driving, and ending calls on a [`Connection`].

use crate::{
  Back, Call, Client, Connection, Form, Octets, Parts, Role, Server, Taken, When,
  record::{Code, Failure, Head},
};

impl<F: Form, P: Parts> Connection<Client, F, P> {
  /// Opens a new call, queueing its `OPEN` head and first request item.
  ///
  /// `last`: the request is the only item the caller sends.
  ///
  /// [`Head::left`] is what is left at `now`. It goes as it is, also when the `OPEN` has to wait for
  /// the carrier. A subscription keeps no time at this side.
  ///
  /// The call holds a place, one of those that the server takes at once, until the program has
  /// taken its end, [`Taken::End`] or [`Taken::Failed`], or has said [`stop`](Connection::stop);
  /// and where a `STOP` then still has to go, until that has begun. A call of which neither happens
  /// keeps its place though it is over. While all places are held so, `open` says `Full`, and no
  /// [`Event::Free`](crate::Event::Free) comes.
  ///
  /// # Errors
  ///
  /// Returns the request octets in [`Back`] when the call cannot be opened:
  /// [`Refused::NotSaid`](crate::Refused::NotSaid) for unbuilt or forbidden head words,
  /// [`Refused::Over`](crate::Refused::Over) behind an `AWAY` or end,
  /// [`Refused::Full`](crate::Refused::Full) before the server's `HELLO` or at its `calls` limit
  /// or while [`Limits::given_of_all`](crate::Limits::given_of_all) waits to be sent (after which
  /// [`Event::Free`](crate::Event::Free) follows when a call can be opened again),
  /// [`Refused::TooLong`](crate::Refused::TooLong) above `request` or `16,384` octets for the head,
  /// [`Refused::NoNumbers`](crate::Refused::NoNumbers) behind `2^62 - 2`, or
  /// [`Refused::NoMemory`](crate::Refused::NoMemory) without changing state.
  pub fn open(
    &mut self,
    now: P::Instant,
    head: &Head<'_>,
    request: Octets<P>,
    last: bool,
  ) -> Result<Call, Back<P>> {
    let result = self.life.open(now, head, request, last);
    self.settle();
    result
  }
}

impl<R: Role, F: Form, P: Parts> Connection<R, F, P> {
  /// The head of a call that the peer opened, until [`begin`](Connection::begin),
  /// [`give`](Connection::give), or the end of the call.
  pub fn head(&self, call: Call) -> Option<Head<'_>> {
    self.life.head(call)
  }

  /// Takes the next whole item or end of `call`, or [`Taken::Nothing`] when none waits.
  ///
  /// At a server the end is [`Taken::Cut`] when the answer had its own end before the request was
  /// whole: nothing more of the request is read then. A handler is told of it by
  /// [`Event::Something`](crate::Event::Something); where none runs, the call is gone with its answer.
  ///
  /// At a client the end of a call, [`Taken::End`] or [`Taken::Failed`], gives its place back: a
  /// program takes until it has that, or says [`stop`](Self::stop), as [`open`](Connection::open)
  /// says. At a server the end of a request gives no place back: a call for which
  /// [`begin`](Connection::begin) said `true` holds it until [`over`](Connection::over).
  pub fn take(&mut self, call: Call) -> Taken<P> {
    let taken = self.life.take(call);
    self.settle();
    taken
  }

  /// Queues a whole outgoing item for `call`.
  ///
  /// `last`: this direction ends with this item (`ITEM_LAST`). At a server, `give` also marks the
  /// call as begun (for an answer produced without a handler, such as from a cache).
  ///
  /// # Errors
  ///
  /// Hands `octets` back in [`Back`] with [`Refused::Over`](crate::Refused::Over),
  /// [`Refused::TooLong`](crate::Refused::TooLong), [`Refused::Full`](crate::Refused::Full), or
  /// [`Refused::NoMemory`](crate::Refused::NoMemory). Nothing of the item is kept then, and the call
  /// has not begun by it.
  ///
  /// `Full` says that [`Limits::given`](crate::Limits::given) octets of this call wait to be sent, or
  /// [`Limits::given_of_all`](crate::Limits::given_of_all) of all while this call already has an item
  /// waiting. [`Event::Again`](crate::Event::Again) follows when that is over, unless this direction
  /// ends before; a `give` that is taken answers every `Full` before it, so its `Again` may not come.
  pub fn give(&mut self, call: Call, octets: Octets<P>, last: bool) -> Result<(), Back<P>> {
    let result = self.life.give(call, octets, last);
    self.settle();
    result
  }

  /// Ends this direction of `call` without another item (`END`), behind every item already queued.
  pub fn finish(&mut self, call: Call) {
    self.life.finish(call);
    self.settle();
  }

  /// Gives up `call` (at a client) or asks the caller to stop sending request items (at a server).
  ///
  /// At a client nothing more comes of the call, and its place is free as soon as the peer knows. A
  /// call that is over already is let go: the peer is told no other reason than the one that stands.
  pub fn stop(&mut self, call: Call, code: Code) {
    self.life.stop_call(call, code);
    self.settle();
  }
}

impl<F: Form, P: Parts> Connection<Server, F, P> {
  /// Marks that a handler is beginning work on `call`.
  ///
  /// Returns `false` if the call is already over or has already been given an end (`fail`,
  /// `finish`, or a last `give`); no handler may start then because the caller may have been told
  /// *not begun* and may send the call again. Saying it twice on an open call before an end
  /// returns `true` twice.
  ///
  /// Where it returns `true`, the call holds its place, one of
  /// [`Limits::calls`](crate::Limits::calls), until the program says [`over`](Self::over), however
  /// the call ends: by a verb of the program, by what [`Event::Stopped`](crate::Event::Stopped)
  /// tells, or with the connection. A program that forgets `over` keeps the place: while all places
  /// are held so, each further call is refused with `BUSY`, and [`end`](Connection::end) says
  /// [`Ended::Later`](crate::Ended::Later).
  #[must_use = "no handler may start when `begin` returns false"]
  pub fn begin(&mut self, call: Call) -> bool {
    let ok = self.life.begin(call);
    self.settle();
    ok
  }

  /// Ends `call` with `failure`, either [`When::Behind`] queued items or [`When::Now`].
  ///
  /// The machine itself sets `not_begun` whenever neither [`begin`](Self::begin) nor
  /// [`give`](Connection::give) has touched the call, ignoring `failure.not_begun`.
  pub fn fail(&mut self, call: Call, failure: &Failure<'_>, when: When) {
    self.life.fail(call, failure, when);
    self.settle();
  }

  /// Marks that the handler for `call` has ended, allowing its place to be freed.
  ///
  /// If no end was given yet, sends `FAIL` with [`Code::INTERNAL`]. Nothing further is emitted for
  /// `call` behind `over`, and what still comes of its request is dropped.
  pub fn over(&mut self, call: Call) {
    self.life.over_call(call);
    self.settle();
  }
}
