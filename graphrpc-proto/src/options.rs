//! What a connection is made with.

#![deny(
  clippy::arithmetic_side_effects,
  clippy::expect_used,
  clippy::indexing_slicing,
  clippy::panic,
  clippy::todo,
  clippy::unreachable,
  clippy::unwrap_used
)]

use core::{fmt, time::Duration};

use crate::{frame::Side, record::Hello};

/// The limits of a connection.
///
/// [`Limits::CLIENT`] and [`Limits::SERVER`] have the defaults. What `HELLO` says to the peer has a
/// least value in the protocol: 65,536 octets, and 16 calls at a server. So has `quiet`: one second.
/// What is smaller is raised to it when the connection is made.
///
/// ```
/// use graphrpc_proto::Limits;
///
/// let mut limits = Limits::SERVER;
/// limits.calls = 1_024;
/// ```
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct Limits {
  /// How many calls of the peer may be open at once. `HELLO` says it; for a server alone.
  ///
  /// Beside the rooms a call holds its head until [`begin`](crate::Connection::begin): up to 16,384
  /// octets.
  pub calls: u32,

  /// The room of a new call towards this side, in octets. `HELLO` says it.
  ///
  /// The least reading rate that keeps a call alive is a sixteenth of the receiver's `room` in the
  /// sender's [`slow`](Self::slow).
  pub room: u32,

  /// The room of the whole connection towards this side, in octets. `HELLO` says it.
  pub room_of_all: u32,

  /// The largest item that this side takes, in octets. `HELLO` says it.
  pub item: u32,

  /// The largest first item of a call, in octets. `HELLO` says it; for a server alone.
  pub request: u32,

  /// So many octets of the peer are kept at most, all calls together: items that grow or that nobody
  /// has taken yet, and heads. An item that would pass it ends its call as one does for which there is
  /// no memory, and a call is refused with [`BUSY`](crate::record::Code::BUSY). The others go on.
  ///
  /// The tables of the connection, what this side sends, and the words of a `FAIL` (up to 16 KiB
  /// for a call) do not count here. An item larger than this never comes, whatever `item` says.
  pub memory: u32,

  /// So many octets of one call may wait to be sent. From there on
  /// [`give`](crate::Connection::give) says [`Full`](crate::Refused::Full), until fewer do. Each item
  /// counts 32 octets more than it has. At least 1.
  ///
  /// An item is taken whole as long as less than this waits, so one may go above.
  pub given: u32,

  /// The same for all calls together. [`open`](crate::Connection::open) says `Full` too.
  ///
  /// A call of which nothing waits may always give one item, whatever waits of the others; this
  /// sum decides from its second item on, so what waits across all calls is at most this sum and
  /// one item for each call.
  pub given_of_all: u32,

  /// How long the peer has until its `HELLO` is whole. Then the connection ends with
  /// [`TIME`](crate::record::Code::TIME).
  pub hello: Duration,

  /// After so long without an octet in, or without one out, the peer is asked for a sign of life
  /// by a `PING`. At least [`Limits::LEAST_QUIET`].
  pub quiet: Duration,

  /// How long a peer that was asked may be silent. Then it is dead, and the connection ends with
  /// [`SILENT`](crate::record::Code::SILENT).
  pub answer: Duration,

  /// How long the carrier may take nothing, though something waits to be written. Then the
  /// connection ends with [`SILENT`](crate::record::Code::SILENT).
  ///
  /// As long as nothing waits, a carrier that is dead looks like one that is at rest. The `PING`
  /// behind `quiet` is then the first that waits, so a dead carrier is found within `quiet` and
  /// `stuck` together.
  pub stuck: Duration,

  /// How long an item may wait without one octet of it going, since the peer gives no room. Then the
  /// call ends with [`SLOW`](crate::record::Code::SLOW).
  ///
  /// It is so for a call that has no time of its own, such as a subscription. Every other one waits
  /// until its time is over.
  ///
  /// `slow` counts from the first octet of the last frame that began to go for the call. The least
  /// rate that goes on is a sixteenth of the receiver's [`room`](Self::room) in the sender's `slow`.
  pub slow: Duration,

  /// How long a call may run at a server when the caller says no shorter time. `None`: no limit.
  ///
  /// When that time, or the caller's, is over, the call ends with
  /// [`TIME`](crate::record::Code::TIME). So does a call whose program has given its end, unless
  /// with [`When::Now`](crate::When::Now), while the last frame of the answer still waits for the
  /// carrier.
  ///
  /// A subscription is freed of both times once [`begin`](crate::Connection::begin) has said `true`
  /// for it, or with the first item that [`give`](crate::Connection::give) takes.
  pub time: Option<Duration>,
}

impl Limits {
  /// The least value of `quiet`.
  ///
  /// A `PING` that ends no long silence is a frame without a use. Its receiver bears 1,024 of those,
  /// and one more for each second. So a side that asks as often as it can is still never cut for it.
  pub const LEAST_QUIET: Duration = Duration::from_secs(1);

  /// The defaults of a server.
  pub const SERVER: Self = Self {
    calls: 256,
    room: 262_144,
    room_of_all: 4_194_304,
    item: 16_777_216,
    request: 1_048_576,
    memory: 67_108_864,
    given: 262_144,
    given_of_all: 16_777_216,
    hello: Duration::from_secs(5),
    quiet: Duration::from_secs(25),
    answer: Duration::from_secs(10),
    stuck: Duration::from_secs(30),
    slow: Duration::from_secs(30),
    time: Some(Duration::from_secs(30)),
  };

  /// The defaults of a client.
  pub const CLIENT: Self = Self {
    calls: 0,
    request: 0,
    hello: Duration::from_secs(10),
    time: None,
    ..Self::SERVER
  };

  /// What has a least value is raised to it.
  pub(crate) fn raised(self, side: Side) -> Self {
    let least = Hello::default().takes(side);
    Self {
      calls: self.calls.max(least.calls),
      room: self.room.max(least.room),
      room_of_all: self.room_of_all.max(least.room_of_all),
      item: self.item.max(least.item),
      request: self.request.max(least.request),
      given: self.given.max(1),
      given_of_all: self.given_of_all.max(1),
      quiet: self.quiet.max(Self::LEAST_QUIET),
      ..self
    }
  }
}

/// What a client's connection is made with.
#[derive(Clone, Copy)]
#[non_exhaustive]
pub struct ClientOptions<'o> {
  /// The limits.
  pub limits: Limits,

  /// How arguments and answers are laid on this connection, such as `sheer/1`.
  pub flavor: &'o [u8],

  /// Who is calling, in the application's own words: credentials, such as a token.
  pub who: Option<&'o [u8]>,

  /// The fingerprint of the client's schema, 8 to 32 octets.
  pub schema: Option<&'o [u8]>,
}

impl<'o> ClientOptions<'o> {
  /// Options with this flavor and [`Limits::CLIENT`], without credentials and without a schema.
  pub const fn new(flavor: &'o [u8]) -> Self {
    Self {
      limits: Limits::CLIENT,
      flavor,
      who: None,
      schema: None,
    }
  }

  /// With other limits.
  #[must_use]
  pub const fn with_limits(mut self, limits: Limits) -> Self {
    self.limits = limits;
    self
  }

  /// With credentials.
  #[must_use]
  pub const fn with_who(mut self, who: &'o [u8]) -> Self {
    self.who = Some(who);
    self
  }

  /// With the fingerprint of a schema.
  #[must_use]
  pub const fn with_schema(mut self, schema: &'o [u8]) -> Self {
    self.schema = Some(schema);
    self
  }
}

/// Prints whether there are credentials, and never the credentials.
impl fmt::Debug for ClientOptions<'_> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("ClientOptions")
      .field("limits", &self.limits)
      .field("flavor", &self.flavor)
      .field("who", &self.who.map(|_| ".."))
      .field("schema", &self.schema)
      .finish()
  }
}

/// What a server's connection is made with.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct ServerOptions {
  /// The limits.
  pub limits: Limits,

  /// Every flavor that this server has. A client that says another one is refused, and told these.
  pub flavors: &'static [&'static [u8]],

  /// The fingerprint of the server's schema, 8 to 32 octets.
  pub schema: Option<&'static [u8]>,

  /// After how many milliseconds a caller may come back who was refused for want of a place or of
  /// memory. It stands in every [`BUSY`](crate::record::Code::BUSY) that the connection says by
  /// itself. A program that says one puts its own time there.
  pub busy_after: Option<u32>,
}

impl ServerOptions {
  /// Options with these flavors and [`Limits::SERVER`], without a schema.
  pub const fn new(flavors: &'static [&'static [u8]]) -> Self {
    Self {
      limits: Limits::SERVER,
      flavors,
      schema: None,
      busy_after: None,
    }
  }

  /// With other limits.
  #[must_use]
  pub const fn with_limits(mut self, limits: Limits) -> Self {
    self.limits = limits;
    self
  }

  /// With the fingerprint of a schema.
  #[must_use]
  pub const fn with_schema(mut self, schema: &'static [u8]) -> Self {
    self.schema = Some(schema);
    self
  }

  /// With a time after which a caller may come back who was refused for want of a place.
  #[must_use]
  pub const fn with_busy_after(mut self, milliseconds: u32) -> Self {
    self.busy_after = Some(milliseconds);
    self
  }
}

/// The options of either side.
pub enum Said<'o> {
  Client(ClientOptions<'o>),
  Server(ServerOptions),
}
