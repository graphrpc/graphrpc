//! Writes one frame behind the other into whatever place the carrier has.

use crate::{
  Out,
  frame::{Away, Header, Kind, PIPE_PREFACE, RawNumber},
  memory::Buffer,
};

use super::{few::Few, life::Next};

/// The longest body that a [`Frame`] has in place.
pub(super) const SMALL: usize = 32;

const _: () = assert!(Away::PREFIX_MAX_LEN <= SMALL);

/// The four octets, a head, and a small body.
const FRONT: usize = PIPE_PREFACE.len() + Header::MAX_LEN + SMALL;

/// A frame that could go next. Looking at it takes nothing.
pub(super) struct Frame {
  header: Header,
  small: Few<SMALL>,
}

impl Frame {
  /// A frame whose body is `small`, and behind it `long` octets out of a buffer or owned octets.
  ///
  /// `None` when a body may not be so long.
  pub(super) fn new(kind: Kind, small: Few<SMALL>, long: usize) -> Option<Self> {
    Self::numbered(kind, RawNumber::ZERO, small, long)
  }

  /// The same, for the call with this number.
  pub(super) fn numbered(
    kind: Kind,
    number: RawNumber,
    small: Few<SMALL>,
    long: usize,
  ) -> Option<Self> {
    let length = u32::try_from(small.len().checked_add(long)?).ok()?;
    let header = Header::pipe(kind, number, length).ok()?;
    Some(Self { header, small })
  }

  /// How many octets it has, with its head.
  const fn len(&self) -> usize {
    self
      .header
      .encoded_len()
      .saturating_add(self.header.length() as usize)
  }
}

/// The frame that is being written.
///
/// A frame of which one octet has gone goes to its end, whatever happens meanwhile. So all that is
/// left of it lies here (or, for an owned item slice, in `Life`'s writing handle).
pub(super) struct Writer {
  /// The four octets still have to go, in front of the first frame.
  preface: bool,
  begun: Option<Begun>,
}

struct Begun {
  next: Next,
  front: Few<FRONT>,
  front_gone: usize,
  long: Buffer,
  long_gone: usize,
  /// Length of the external owned-octets slice held by `Life` when `long` is empty.
  extra_len: usize,
}

impl Writer {
  pub(super) const fn new(preface: bool) -> Self {
    Self {
      preface,
      begun: None,
    }
  }

  pub(super) const fn is_writing(&self) -> bool {
    self.begun.is_some()
  }

  /// How many octets have to go for this frame, if it begins now.
  pub(super) const fn len(&self, frame: &Frame) -> usize {
    let preface = if self.preface { PIPE_PREFACE.len() } else { 0 };
    frame.len().saturating_add(preface)
  }

  /// How many octets of preface still precede the very first frame.
  pub(super) const fn preface_len(&self) -> usize {
    if self.preface { PIPE_PREFACE.len() } else { 0 }
  }

  /// Begins a frame. Either `long` or an external `extra_len`-octet slice stands behind `small`.
  /// The four octets in front of the first one are its own: it has begun with the first of them.
  pub(super) fn begin(&mut self, next: Next, frame: Frame, long: Buffer, extra_len: usize) {
    let mut front = Few::new();
    if core::mem::take(&mut self.preface) {
      front.push(&PIPE_PREFACE);
    }
    let mut head = [0; Header::MAX_LEN];
    let len = frame.header.write(&mut head);
    front.push(head.get(..len).unwrap_or_default());
    front.push(frame.small.as_slice());

    self.begun = Some(Begun {
      next,
      front,
      front_gone: 0,
      long,
      long_gone: 0,
      extra_len,
    });
  }

  /// Writes on. It gives back what it wrote when the last octet of that has gone, and `None` when
  /// `out` was full before.
  pub(super) fn write(&mut self, out: &mut Out<'_>, extra: &[u8]) -> Option<(Next, Buffer)> {
    let begun = self.begun.as_mut()?;
    let front = begun.front.as_slice().get(begun.front_gone..)?;
    begun.front_gone = begun.front_gone.saturating_add(out.put(front));
    let tail = if begun.extra_len > 0 {
      extra
    } else {
      begun.long.as_slice()
    };
    let rest = tail.get(begun.long_gone..)?;
    begun.long_gone = begun.long_gone.saturating_add(out.put(rest));

    if begun.front_gone < begun.front.len() || begun.long_gone < tail.len() {
      return None;
    }
    self.begun.take().map(|begun| (begun.next, begun.long))
  }

  /// Nothing is written any more, and what has not gone of a frame is dropped. Says how many octets
  /// had been asked for it.
  pub(super) fn let_go(&mut self) -> usize {
    self.begun.take().map_or(0, |begun| begun.long.asked())
  }

  #[cfg(any(feature = "simulation", test))]
  pub(super) fn digest(&self, digest: &mut super::simulation::Digest) {
    digest.flag(self.preface);
    digest.flag(self.begun.is_some());
    if let Some(begun) = &self.begun {
      digest.octets(begun.front.as_slice());
      digest.size(begun.front_gone);
      digest.octets(begun.long.as_slice());
      digest.size(begun.long_gone);
      digest.size(begun.extra_len);
    }
  }

  #[cfg(any(feature = "simulation", test))]
  pub(super) fn asked(&self) -> usize {
    self.begun.as_ref().map_or(0, |begun| begun.long.asked())
  }
}
