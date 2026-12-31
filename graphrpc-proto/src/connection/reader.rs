//! Cuts what comes into frames, wherever the carrier has cut it.

use crate::{
  NoMemory, Parts,
  frame::{Away, Form, FrameError, Header, PIPE_PREFACE, TopicBody},
  memory::{Buffer, Own},
};

use super::{
  few::Few,
  marks::{Mark, Marks},
};

/// A body of at most so many octets that comes in pieces is put together in place. So is the front
/// of a longer one for which there is no memory: the two numbers of an `AWAY` are in it.
const FRONT: usize = 32;

// The longest body of plain numbers needs no memory, and neither do the two of an `AWAY`.
const _: () = assert!(TopicBody::MAX_LEN <= FRONT && Away::PREFIX_MAX_LEN <= FRONT);

/// How much of the frame that is coming is there.
pub(super) struct Reader {
  at: At,
  /// The octets of an unfinished head, or of a small body.
  few: Few<FRONT>,
  /// Those of a longer body.
  long: Buffer,
}

#[derive(Clone, Copy)]
enum At {
  /// So many of the four octets in front of the first frame are there.
  Preface(usize),
  /// Between two frames, or inside a head.
  Head,
  /// Behind a head whose frame may not begin yet.
  Held(Header),
  /// Inside a body of which `left` octets are missing.
  Body {
    header: Header,
    keep: Keep,
    left: usize,
  },
}

/// What is kept of a body until all of it has come.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Keep {
  All,
  /// The first [`FRONT`] octets.
  Front,
  Nothing,
}

/// What there is of a body when all of it has come.
pub(super) enum Body<'a> {
  /// All of it, where the carrier has it.
  Whole(&'a [u8]),
  /// All of it, put together in place.
  Few(Few<FRONT>),
  /// All of it, put together in a buffer.
  Gathered(Buffer),
  /// Its front alone.
  Front(Few<FRONT>),
  /// Nothing.
  Gone,
}

impl Body<'_> {
  pub(super) fn as_slice(&self) -> &[u8] {
    match self {
      Self::Whole(octets) => octets,
      Self::Few(few) | Self::Front(few) => few.as_slice(),
      Self::Gathered(buffer) => buffer.as_slice(),
      Self::Gone => &[],
    }
  }

  /// Moves it into a buffer that stays.
  pub(super) fn keep<P: Parts>(self, own: &mut Own<P>) -> Result<Buffer, NoMemory> {
    match self {
      Self::Gathered(buffer) => Ok(buffer),
      body => own.copy(body.as_slice()),
    }
  }

  /// Gives back the memory that it lies in.
  pub(super) fn release<P: Parts>(self, own: &mut Own<P>) {
    if let Self::Gathered(buffer) = self {
      own.release(buffer);
    }
  }
}

impl Reader {
  /// A reader in front of the first octet. `preface`: four octets stand before the first frame.
  pub(super) const fn new(preface: bool) -> Self {
    Self {
      at: if preface { At::Preface(0) } else { At::Head },
      few: Few::new(),
      long: Buffer::new(),
    }
  }

  /// A frame has begun, and is not whole.
  pub(super) const fn is_inside(&self) -> bool {
    !matches!(self.at, At::Head) || !self.few.is_empty()
  }

  /// The head of the frame that is next, or `None` when its last octet has not come or a body is
  /// still coming. It takes the octets of the head from `rest`.
  ///
  /// A head that was held is given again.
  pub(super) fn head(
    &mut self,
    rest: &mut &[u8],
    marks: &mut Marks,
  ) -> Result<Option<Header>, FrameError> {
    if let At::Preface(seen) = &mut self.at {
      while let Some(octet) = PIPE_PREFACE.get(*seen) {
        match rest.split_off_first() {
          Some(came) if came == octet => *seen = seen.saturating_add(1),
          Some(_) => return Err(FrameError::InvalidPreface),
          None => return Ok(None),
        }
      }
      self.at = At::Head;
    }

    match self.at {
      At::Held(header) => return Ok(Some(header)),
      At::Preface(_) | At::Body { .. } => return Ok(None),
      At::Head => {}
    }

    // Most heads lie whole in what is offered.
    if self.few.is_empty()
      && let Some((header, len)) = Header::read(rest, Form::Pipe)?
    {
      let _ = rest.split_off(..len);
      return Ok(Some(header));
    }

    // No head is longer than `MAX_LEN`: with so many octets this reads one, or fails.
    let had = self.few.len();
    let room = Header::MAX_LEN.saturating_sub(had);
    let more = rest.get(..room).unwrap_or(rest);
    let all = more.len();
    self.few.push(more);
    match Header::read(self.few.as_slice(), Form::Pipe)? {
      Some((header, len)) => {
        let _ = rest.split_off(..len.saturating_sub(had));
        self.few.clear();
        marks.set(Mark::HeadCut);
        Ok(Some(header))
      }
      None => {
        let _ = rest.split_off(..all);
        Ok(None)
      }
    }
  }

  /// The frame of this head may not begin yet.
  pub(super) const fn hold(&mut self, header: Header) {
    self.at = At::Held(header);
  }

  /// The frame of this head begins.
  pub(super) const fn begin(&mut self, header: Header, keep: Keep) {
    self.at = At::Body {
      header,
      keep,
      left: header.length() as usize,
    };
  }

  /// The body of the frame that has begun, or `None` when its last octet has not come. It takes the
  /// octets of the body from `rest`.
  ///
  /// # Errors
  ///
  /// The head, when the body has to be gathered and memory for it is refused. No octet of the body
  /// has been taken then, and [`Reader::begin`] says anew what is kept of it.
  pub(super) fn body<'a, P: Parts>(
    &mut self,
    rest: &mut &'a [u8],
    own: &mut Own<P>,
    marks: &mut Marks,
  ) -> Result<Option<(Header, Body<'a>)>, Header> {
    let At::Body { header, keep, left } = &mut self.at else {
      return Ok(None);
    };
    let header = *header;
    let length = header.length() as usize;
    let is_long = *keep == Keep::All && length > FRONT;

    if *left == length {
      if *keep == Keep::All
        && let Some(body) = rest.split_off(..length)
      {
        self.at = At::Head;
        return Ok(Some((header, Body::Whole(body))));
      }

      if rest.is_empty() && length > 0 {
        return Ok(None);
      }

      if is_long {
        self.long = own.buffer(length).map_err(|NoMemory| header)?;
        marks.set(Mark::BodyGathered);
      } else if *keep == Keep::All {
        marks.set(Mark::BodyCut);
      }
    }

    let more = rest.split_off(..rest.len().min(*left)).unwrap_or_default();
    match keep {
      Keep::All if is_long => self.long.push(more),
      Keep::All | Keep::Front => self.few.push(more),
      Keep::Nothing => {}
    }
    *left = left.saturating_sub(more.len());
    if *left > 0 {
      return Ok(None);
    }

    let few = core::mem::replace(&mut self.few, Few::new());
    let body = match keep {
      Keep::All if is_long => Body::Gathered(core::mem::take(&mut self.long)),
      Keep::All => Body::Few(few),
      Keep::Front => Body::Front(few),
      Keep::Nothing => Body::Gone,
    };
    self.at = At::Head;
    Ok(Some((header, body)))
  }

  #[cfg(any(feature = "simulation", test))]
  pub(super) const fn asked(&self) -> usize {
    self.long.asked()
  }

  #[cfg(any(feature = "simulation", test))]
  pub(super) fn check(&self) -> Result<(), super::Broken> {
    let has = self.few.len().saturating_add(self.long.len());
    let holds = match self.at {
      At::Preface(seen) => seen < PIPE_PREFACE.len() && has == 0,
      At::Head => self.few.len() < Header::MAX_LEN && self.long.len() == 0,
      At::Held(_) => has == 0,
      At::Body { header, keep, left } => {
        let come = (header.length() as usize).saturating_sub(left);
        let kept = match keep {
          Keep::All => come,
          Keep::Front => come.min(FRONT),
          Keep::Nothing => 0,
        };
        left > 0 && has == kept
      }
    };
    if holds {
      Ok(())
    } else {
      Err(super::Broken::new(
        "what is kept of a frame is what has come of it",
      ))
    }
  }

  #[cfg(any(feature = "simulation", test))]
  pub(super) fn digest(&self, digest: &mut super::simulation::Digest) {
    let (at, header, keep, left) = match self.at {
      At::Preface(seen) => (0, None, Keep::Nothing, seen),
      At::Head => (1, None, Keep::Nothing, 0),
      At::Held(header) => (2, Some(header), Keep::Nothing, 0),
      At::Body { header, keep, left } => (3, Some(header), keep, left),
    };
    digest.number(at);
    digest.size(left);
    digest.number(match keep {
      Keep::All => 0,
      Keep::Front => 1,
      Keep::Nothing => 2,
    });
    if let Some(header) = header {
      digest.kind(header.kind());
      digest.number(header.number().map_or(0, |number| number.get()));
      digest.number(u64::from(header.length()));
    }
    digest.octets(self.few.as_slice());
    digest.octets(self.long.as_slice());
  }
}
