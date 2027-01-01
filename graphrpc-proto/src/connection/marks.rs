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

/// Number of connection-life marks before the call marks.
#[cfg(test)]
pub(super) const LIFE_MARKS: usize = 25;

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
  // Calls and items.
  CallTaken: "a server took a call into its table",
  CallRefusedFull: "an OPEN was refused because all call places were taken",
  CallRefusedTight: "an OPEN was refused because memory was tight",
  CallRefusedTime: "an OPEN with left == 0 was refused with TIME",
  CallRefusedMemory: "an OPEN was refused for lack of memory for its place or head",
  CallTooLong: "an incoming item exceeded the negotiated limit",
  CallTimedOut: "a call ended because its deadline expired",
  CallStopped: "a call ended on an incoming STOP",
  CallEnough: "a caller was told STOP while still sending",
  CallFailedWire: "a client received a FAIL frame",
  CallFailedNoMem: "a client received a FAIL whose body had no memory",
  CallAwayAbove: "a client call above the peer's AWAY number ended as not begun",
  CallNeverLeft: "a client call ended before an octet of its OPEN was written",
  CallHandlerLater: "end returned Later because a handler was still running",
  CallOverInternal: "over ended a call with INTERNAL because no end had been given",
  CallFailFallback: "fail fell back to bare code for size or memory",
  CallBothGaveUp: "a STOP arrived for a call that was already over",
  CallEmptyItem: "an empty item was sent or received",
  CallItemNoMem: "memory was refused while receiving an item",
  CallStopFree: "a STOP that had crossed the end of its call cost nothing",
  CallLetGo: "a call that was over was let go by stop",
  CallRequestCut: "an answer ended before its request was whole",
  TurnPassedOver: "a sender was named that could not go",
  TurnsHeld: "nobody was named though one could go",
  GiveFull: "give said Full",
  MemoryMost: "a call ended or was refused, since the connection keeps as much as it may",
  CallSlow: "a call ended because nothing of it could go for too long",
  OpenFull: "open said Full, since too much waits to be sent",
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
