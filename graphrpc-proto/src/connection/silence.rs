//! Who has been silent for how long: the peer, this side, and the carrier.

use core::time::Duration;

use crate::{Instant, frame::Ping};

/// After so long without an octet in, or without one out, a `PING` has a use.
const LONG: Duration = Duration::from_secs(20);

/// When octets came and went, and whether the peer is asked for a sign of life.
pub(super) struct Silence<I> {
  /// When the last octet came.
  heard: I,
  /// When the last octet went.
  said: I,
  asking: Asking<I>,
  /// How many `PING`s have begun. The last one carries this number.
  pings: u64,
  /// The number of the latest one that was answered.
  answered: u64,
  /// Since when something could go, and the carrier has taken nothing.
  lying: Option<I>,
}

/// `heard`: an octet has come since the `PING` was found due. That was the sign of life, and nobody
/// is asked when the `PING` has gone.
#[derive(Clone, Copy)]
enum Asking<I> {
  No,
  /// A `PING` has to go.
  Due {
    heard: bool,
  },
  /// It has begun.
  Going {
    heard: bool,
  },
  /// Its last octet went then, and nothing has come since.
  Since(I),
}

impl<I: Instant> Silence<I> {
  pub(super) const fn new(now: I) -> Self {
    Self {
      heard: now,
      said: now,
      asking: Asking::No,
      pings: 0,
      answered: 0,
      lying: None,
    }
  }

  /// When the last octet came.
  pub(super) const fn heard(&self) -> I {
    self.heard
  }

  /// Octets have come that had not been there before.
  pub(super) fn hears(&mut self, now: I) {
    self.heard = now;
    match &mut self.asking {
      Asking::No => {}
      Asking::Due { heard } | Asking::Going { heard } => *heard = true,
      Asking::Since(_) => self.asking = Asking::No,
    }
  }

  /// Octets have gone.
  pub(super) fn says(&mut self, now: I) {
    self.said = now;
    self.lying = None;
  }

  /// `waits`: something could go now, if the carrier took it. That it lies there begins at `now`, or
  /// when somebody knows what time it is.
  pub(super) fn waits(&mut self, now: Option<I>, waits: bool) {
    if waits {
      self.lying = self.lying.or(now);
    } else {
      self.lying = None;
    }
  }

  /// Nothing has come, or nothing has gone, for so long that a `PING` has a use. `heard`: when the
  /// octet in front of that `PING` came.
  pub(super) fn is_long(&self, now: I, heard: I) -> bool {
    now
      .checked_duration_since(heard.min(self.said))
      .is_some_and(|quiet| quiet >= LONG)
  }

  /// When a `PING` is due, as long as none waits and nobody is asked.
  pub(super) fn ping_at(&self, quiet: Duration) -> Option<I> {
    match self.asking {
      Asking::No => self.heard.min(self.said).checked_add_duration(quiet),
      _ => None,
    }
  }

  /// When a peer that is asked is dead.
  pub(super) fn dead_at(&self, answer: Duration) -> Option<I> {
    match self.asking {
      Asking::Since(since) => since.checked_add_duration(answer),
      _ => None,
    }
  }

  /// When a carrier that takes nothing is given up.
  pub(super) fn stuck_at(&self, stuck: Duration) -> Option<I> {
    self
      .lying
      .and_then(|lying| lying.checked_add_duration(stuck))
  }

  /// A `PING` is due.
  pub(super) fn ask(&mut self) {
    self.asking = Asking::Due { heard: false };
  }

  /// The `PING` that has to go, unless it has begun.
  pub(super) fn ping(&self) -> Option<Ping> {
    match self.asking {
      Asking::Due { .. } => Some(Ping::new(self.pings.wrapping_add(1).to_le_bytes())),
      _ => None,
    }
  }

  /// The first octet of the `PING` goes.
  pub(super) fn ping_begins(&mut self) {
    if let Asking::Due { heard } = self.asking {
      self.asking = Asking::Going { heard };
      self.pings = self.pings.wrapping_add(1);
    }
  }

  /// Its last octet has gone. From here on the peer is asked, unless it has been heard meanwhile:
  /// that is what this says.
  pub(super) fn ping_has_gone(&mut self, now: I) -> bool {
    let heard = matches!(self.asking, Asking::Going { heard: true });
    self.asking = if heard {
      Asking::No
    } else {
      Asking::Since(now)
    };
    heard
  }

  /// A `PONG` with these octets is read: whether it is the first one for a `PING` of this side that has
  /// begun by now.
  ///
  /// They come in the order of the `PING`s, and not always before the next one has gone: a way back
  /// may take longer than the silence that calls for a `PING`.
  pub(super) fn is_answer(&mut self, payload: [u8; Ping::LEN]) -> bool {
    let number = u64::from_le_bytes(payload);
    let is_answer = self.answered < number && number <= self.pings;
    if is_answer {
      self.answered = number;
    }
    is_answer
  }

  #[cfg(any(feature = "simulation", test))]
  pub(super) const fn is_asking(&self) -> bool {
    !matches!(self.asking, Asking::No)
  }

  #[cfg(any(feature = "simulation", test))]
  pub(super) fn digest(&self, digest: &mut super::simulation::Digest, start: I) {
    digest.moment(start, Some(self.heard));
    digest.moment(start, Some(self.said));
    let (asking, heard, since) = match self.asking {
      Asking::No => (0, false, None),
      Asking::Due { heard } => (1, heard, None),
      Asking::Going { heard } => (2, heard, None),
      Asking::Since(since) => (3, false, Some(since)),
    };
    digest.number(asking);
    digest.flag(heard);
    digest.moment(start, since);
    digest.number(self.pings);
    digest.number(self.answered);
    digest.moment(start, self.lying);
  }
}
