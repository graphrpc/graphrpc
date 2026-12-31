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
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Limits {
  /// How many calls of the peer may be open at once. `HELLO` says it; for a server alone.
  pub calls: u32,

  /// The room of a new call towards this side, in octets. `HELLO` says it.
  pub room: u32,

  /// The room of the whole connection towards this side, in octets. `HELLO` says it.
  pub room_of_all: u32,

  /// The largest item that this side takes, in octets. `HELLO` says it.
  pub item: u32,

  /// The largest first item of a call, in octets. `HELLO` says it; for a server alone.
  pub request: u32,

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
  pub stuck: Duration,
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
    hello: Duration::from_secs(5),
    quiet: Duration::from_secs(25),
    answer: Duration::from_secs(10),
    stuck: Duration::from_secs(30),
  };

  /// The defaults of a client.
  pub const CLIENT: Self = Self {
    calls: 0,
    request: 0,
    hello: Duration::from_secs(10),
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
      quiet: self.quiet.max(Self::LEAST_QUIET),
      ..self
    }
  }
}

/// What a client's connection is made with.
#[derive(Clone, Copy)]
pub struct ClientOptions<'o> {
  /// The limits.
  pub limits: Limits,

  /// How arguments and answers are laid on this connection, such as `groto/1`.
  pub flavor: &'o [u8],

  /// Who is calling, in the application's own words: credentials, such as a token.
  pub who: Option<&'o [u8]>,

  /// The fingerprint of the client's schema, 8 to 32 octets.
  pub schema: Option<&'o [u8]>,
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
pub struct ServerOptions {
  /// The limits.
  pub limits: Limits,

  /// Every flavor that this server has. A client that says another one is refused, and told these.
  pub flavors: &'static [&'static [u8]],

  /// The fingerprint of the server's schema, 8 to 32 octets.
  pub schema: Option<&'static [u8]>,

  /// After how many milliseconds a caller may come back who was refused for want of a place.
  pub busy_after: Option<u32>,
}

/// The options of either side.
pub enum Said<'o> {
  Client(ClientOptions<'o>),
  Server(ServerOptions),
}
