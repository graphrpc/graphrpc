#![allow(clippy::unwrap_used)]

use super::*;

const SIZE: u32 = 65_536;
const HALF: u32 = SIZE / 2;

#[test]
fn a_frame_costs_its_body_and_32_octets() {
  let mut window = Window::new(SIZE);
  assert_eq!(window.spend(0), Ok(32));
  assert_eq!(window.spend(1_000), Ok(1_032));
  assert_eq!(window.open(), SIZE - 1_064);
}

#[test]
fn a_frame_without_room_breaks_a_rule() {
  let mut window = Window::new(SIZE);
  assert_eq!(window.spend(SIZE - 31), Err(Code::PROTOCOL));
  assert_eq!(window.spend(u32::MAX), Err(Code::PROTOCOL));
  assert_eq!(window.spend(SIZE - 32), Ok(SIZE));
  assert_eq!(window.spend(0), Err(Code::PROTOCOL));
}

#[test]
fn room_goes_in_steps_of_half_the_size() {
  let mut window = Window::new(SIZE);
  assert_eq!(window.spend(32_735), Ok(32_767));
  assert!(!window.back(32_767));
  assert!(!window.is_due());
  assert!(window.adds_up(0));

  assert_eq!(window.spend(0), Ok(32));
  assert!(window.back(32));
  assert_eq!((window.granted(), window.open()), (32_799, SIZE));
  assert!(window.adds_up(0));
}

#[test]
fn what_is_granted_while_one_waits_is_added_to_it_and_behind_its_first_octet_to_the_next() {
  let mut window = Window::new(SIZE);
  let cost = window.spend(HALF - 32).unwrap();
  assert!(window.back(cost));
  let cost = window.spend(HALF - 32).unwrap();
  assert!(!window.back(cost), "it is due already");
  assert_eq!(window.granted(), SIZE);

  window.room_begins();
  assert!(!window.is_due());
  let cost = window.spend(50_000).unwrap();
  assert!(window.back(cost));
  assert_eq!(window.granted(), 50_032);
}

#[test]
fn what_is_granted_is_no_room_before_it_begins_to_go() {
  let mut window = Window::new(SIZE);
  let cost = window.spend(40_000).unwrap();
  assert!(window.back(cost));
  let left = SIZE - 40_032;
  assert_eq!(window.spend(left - 31), Err(Code::PROTOCOL));
  assert_eq!(window.spend(left - 32), Ok(left));
  assert_eq!(window.spend(0), Err(Code::PROTOCOL));
  assert!(window.adds_up(left));

  window.room_begins();
  assert_eq!(window.spend(40_001), Err(Code::PROTOCOL));
  assert_eq!(window.spend(40_000), Ok(40_032));
  assert_eq!(window.spend(0), Err(Code::PROTOCOL));
}

#[test]
fn nothing_comes_back_to_a_direction_that_has_ended() {
  let mut window = Window::new(SIZE);
  let cost = window.spend(40_000).unwrap();
  assert!(window.back(cost));
  window.close();
  assert!(!window.is_due() && !window.back(SIZE));
  assert!(!window.is_due() && window.adds_up(0));
}

#[test]
fn the_largest_size_adds_up() {
  let mut window = Window::new(u32::MAX);
  let cost = window.spend(u32::MAX - 32).unwrap();
  assert_eq!((cost, window.open()), (u32::MAX, 0));
  assert!(window.adds_up(u32::MAX));
  assert!(window.back(cost));
  assert!(window.adds_up(0));
}

#[test]
fn room_goes_at_a_sixteenth_once_less_than_a_least_frame_is_open() {
  use crate::queue::NEED_OF_ANY;

  let sixteenth = SIZE / 16;
  assert_eq!(sixteenth, 4_096);

  // With at least `NEED_OF_ANY` still open, a sixteenth is not enough for a `ROOM`.
  let mut window = Window::new(SIZE);
  let spent = window.spend(SIZE - NEED_OF_ANY - 32).unwrap();
  assert_eq!(window.open(), NEED_OF_ANY);
  assert!(!window.back(sixteenth));
  assert!(!window.is_due());
  assert!(window.adds_up(spent - sixteenth));

  // Once less than `NEED_OF_ANY` is open, a `ROOM` goes as soon as a sixteenth is owed.
  let mut window = Window::new(SIZE);
  let spent = window.spend(SIZE - (NEED_OF_ANY - 1) - 32).unwrap();
  assert_eq!(window.open(), NEED_OF_ANY - 1);
  assert!(!window.back(sixteenth - 1));
  assert!(!window.is_due());
  assert!(window.adds_up(spent - (sixteenth - 1)));

  assert!(window.back(1));
  assert_eq!(
    (window.granted(), window.open()),
    (sixteenth, NEED_OF_ANY - 1 + sixteenth)
  );
  assert!(window.adds_up(spent - sixteenth));

  // Once room is open again, the step is back to half a window.
  window.room_begins();
  assert!(!window.back(sixteenth));
  assert!(!window.is_due());
  assert!(window.adds_up(spent - 2 * sixteenth));
}
