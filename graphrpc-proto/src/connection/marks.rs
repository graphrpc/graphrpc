//! The rare ways that a connection can take, so that a simulator can tell which ones it has met.

macro_rules! marks {
  ($($name:ident: $says:literal,)*) => {
    /// A way that a connection seldom takes.
    #[derive(Clone, Copy)]
    pub(super) enum Mark {
      $($name,)*
    }

    /// What each bit of [`Marks`] stands for, from the lowest on.
    #[cfg(any(feature = "simulation", test))]
    pub(super) const MARKS: &[&str] = &[$($says,)*];
  };
}

marks! {
  HeadCut: "the head of a frame came in pieces",
  BodyCut: "a small body came in pieces",
  BodyGathered: "a body was gathered in a buffer",
  PassedOver: "a frame of an unknown kind was passed over",
  OfferedAgain: "octets that had to wait were offered again, with nothing new behind them",
  PingHeld: "a PING had to wait behind sixteen PONGs",
  EarlyOpen: "an OPEN came before the server had said yes",
  OpenDropped: "an OPEN was dropped behind an AWAY of ours",
  RefusalsGrew: "the row of refusals grew beyond its first step",
  RefusalsMost: "an OPEN had to wait behind 1,024 refusals",
  RefusalsFull: "an OPEN had to wait, since the row of refusals was refused more memory",
  RefusalsNone: "the row of refusals was refused its first memory",
  HelloRefused: "there was no memory for the peer's HELLO",
  OpenRefused: "there was no memory for the body of an OPEN",
  AwayRefused: "there was no memory for the words of the peer's AWAY",
  WordsRefused: "there was no memory for the words of our AWAY",
  AwayReplaced: "an AWAY took the place of one that had not begun",
  AwayAgain: "a second AWAY came",
  Unsaid: "a client ended before an octet of its HELLO had gone",
  HeardBeforeAsked: "an octet came before a PING that was due had gone",
  Late: "the peer's HELLO came too late",
  Expired: "the credentials ended",
  Dead: "the peer did not answer a PING",
  Stuck: "the carrier took nothing for too long",
  Flood: "the peer sent too many frames without a use",
  LeftUnfinished: "the time to leave was over before all was written",
}

#[cfg(any(feature = "simulation", test))]
const _: () = assert!(MARKS.len() <= u128::BITS as usize);

/// The rare ways that a connection has taken.
///
/// Without the feature `simulation` nothing is kept, and setting one does nothing.
#[derive(Clone, Copy, Default)]
pub(super) struct Marks {
  #[cfg(any(feature = "simulation", test))]
  set: u128,
}

impl Marks {
  #[cfg(any(feature = "simulation", test))]
  pub(super) fn set(&mut self, mark: Mark) {
    self.set |= 1u128.checked_shl(mark as u32).unwrap_or_default();
  }

  #[cfg(not(any(feature = "simulation", test)))]
  #[inline(always)]
  pub(super) const fn set(&mut self, _: Mark) {}

  #[cfg(any(feature = "simulation", test))]
  pub(super) const fn bits(self) -> u128 {
    self.set
  }
}
