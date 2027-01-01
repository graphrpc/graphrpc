//! What a simulator asks of a connection.
//!
//! All of it stands behind the feature `simulation`, and may change in any version.

use core::fmt;

use crate::{Instant, Parts, Role, frame::Kind, record::Code};

use super::{Connection, Pipe, PipeKind, marks};

/// A rule of the connection's own that does not hold.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Broken(&'static str);

impl Broken {
  pub(crate) const fn new(rule: &'static str) -> Self {
    Self(rule)
  }

  /// The rule.
  pub const fn rule(&self) -> &'static str {
    self.0
  }
}

impl fmt::Display for Broken {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "this does not hold: {}", self.0)
  }
}

impl core::error::Error for Broken {}

/// What a simulator asks. It may change in any version.
#[cfg_attr(docsrs, doc(cfg(feature = "simulation")))]
impl<R: Role, P: Parts> Connection<R, Pipe, P> {
  /// What each bit of [`marks`](Self::marks) stands for, from the lowest on.
  pub const MARKS: &'static [&'static str] = marks::MARKS;

  /// Asks the state whether its own rules hold.
  ///
  /// # Errors
  ///
  /// The first rule that does not.
  pub fn check(&self) -> Result<(), Broken> {
    let asked = self
      .form
      .reader
      .asked()
      .saturating_add(self.form.writer.asked());
    // Whoever reads no more has no use for what is half read.
    if self.life.is_reading() {
      self.form.reader.check()?;
    }
    self.life.check(asked, self.form.writer.is_writing())
  }

  /// A number out of the whole state. Two runs that do the same have the same one behind each step,
  /// on every machine.
  pub fn digest(&self) -> u64 {
    let mut digest = Digest::new();
    digest.flag(self.form.kind == PipeKind::Messages);
    if self.life.is_reading() {
      digest.size(self.form.message);
      digest.size(self.form.seen);
      self.form.reader.digest(&mut digest);
    }
    self.form.writer.digest(&mut digest);
    self.life.digest(&mut digest);
    digest.0
  }

  /// Which rare ways the connection has taken so far: a bit for each of [`MARKS`](Self::MARKS).
  pub const fn marks(&self) -> u128 {
    self.life.marks.bits()
  }
}

/// FNV-1a over 64 bits.
pub(crate) struct Digest(u64);

impl Digest {
  const fn new() -> Self {
    Self(0xcbf2_9ce4_8422_2325)
  }

  /// Octets, behind their number.
  pub(crate) fn octets(&mut self, octets: &[u8]) {
    self.size(octets.len());
    self.raw(octets);
  }

  fn raw(&mut self, octets: &[u8]) {
    for octet in octets {
      self.0 = (self.0 ^ u64::from(*octet)).wrapping_mul(0x0000_0100_0000_01b3);
    }
  }

  pub(crate) fn number(&mut self, number: u64) {
    self.raw(&number.to_le_bytes());
  }

  pub(crate) fn size(&mut self, size: usize) {
    self.number(u64::try_from(size).unwrap_or(u64::MAX));
  }

  pub(crate) fn flag(&mut self, flag: bool) {
    self.raw(&[u8::from(flag)]);
  }

  pub(crate) fn kind(&mut self, kind: Kind) {
    self.raw(&[kind.to_raw()]);
  }

  pub(crate) fn code(&mut self, code: Option<Code>) {
    self.flag(code.is_some());
    self.number(code.map_or(0, |code| u64::from(code.raw())));
  }

  /// A moment, as the time since `began`.
  pub(crate) fn moment<I: Instant>(&mut self, began: I, moment: Option<I>) {
    let since = moment.and_then(|moment| moment.checked_duration_since(began));
    self.flag(since.is_some());
    if let Some(since) = since {
      self.number(since.as_secs());
      self.number(u64::from(since.subsec_nanos()));
    }
  }
}
