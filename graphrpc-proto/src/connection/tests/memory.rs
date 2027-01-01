//! What a connection asks for, and what it gives back.

use core::time::Duration;

use crate::{
  Budget, Call, Fair, Memory, NoMemory, Plain, Sender, Turns,
  frame::Number,
  memory::{Own, Table},
};

fn own(budget: &Budget) -> Own<Plain> {
  Own::new(Plain::<Duration>::new(budget.clone()))
}

#[test]
fn a_budget_is_one_sum() {
  let mut one = Budget::new(10);
  let mut other = one.clone();
  assert_eq!(one.take(6), Ok(()));
  assert_eq!(other.take(5), Err(NoMemory));
  assert_eq!(other.take(4), Ok(()));
  assert_eq!(one.take(1), Err(NoMemory));
  other.back(4);
  assert_eq!(one.take(4), Ok(()));
  assert_eq!(one.take(usize::MAX), Err(NoMemory));
  assert_eq!(one.taken(), 10);
}

#[test]
fn budget_growing_inline_owner_and_tight() {
  let mut budget = Budget::new(100);
  assert!(!budget.is_tight(0));

  // Inline item (<= 30 octets on 64-bit): count returns immediately on `whole`.
  let mut g = budget.begin(10, 50).unwrap();
  assert_eq!(budget.taken(), 10);
  budget.add(&mut g, b"0123456789").unwrap();
  assert_eq!(budget.taken(), 10);
  let small = budget.whole(g).unwrap();
  assert_eq!(small.as_ref(), b"0123456789");
  assert_eq!(budget.taken(), 0);

  // Larger item (> 30 octets): stays counted with its block until the last clone drops.
  let mut g = budget.begin(20, 80).unwrap();
  assert_eq!(budget.taken(), 20);
  budget.add(&mut g, &[b'a'; 20]).unwrap();
  assert_eq!(budget.taken(), 20);
  // Doubles from 20 -> 40, capped at most (80).
  budget.add(&mut g, &[b'b'; 20]).unwrap();
  assert_eq!(budget.taken(), 40);
  let block = 7 * size_of::<usize>();
  let large = budget.whole(g).unwrap();
  assert_eq!(budget.taken(), 40 + block);
  let clone = large.clone();
  drop(large);
  assert_eq!(budget.taken(), 40 + block);
  drop(clone);
  assert_eq!(budget.taken(), 0);

  // Without memory for the block there is no item, and nothing stays counted.
  let mut g = budget.begin(50, 50).unwrap();
  budget.add(&mut g, &[b'c'; 50]).unwrap();
  budget.take(1).unwrap();
  assert_eq!(budget.whole(g).unwrap_err(), NoMemory);
  assert_eq!(budget.taken(), 1);
  budget.back(1);

  // Dropping a Growing before `whole` returns its count.
  let mut g = budget.begin(25, 60).unwrap();
  budget.add(&mut g, &[b'x'; 25]).unwrap();
  assert_eq!(budget.taken(), 25);
  drop(g);
  assert_eq!(budget.taken(), 0);

  // Tight at nine tenths (90 / 100), not at 89 / 100.
  budget.take(89).unwrap();
  assert!(!budget.is_tight(0));
  budget.take(1).unwrap();
  assert!(budget.is_tight(0));

  // With tables of 50 octets there are 50 others, of which 45 are nine tenths.
  assert!(!budget.is_tight(50));
  budget.take(4).unwrap();
  assert!(!budget.is_tight(50));
  budget.take(1).unwrap();
  assert!(budget.is_tight(50));

  budget.back(95);
  assert!(!budget.is_tight(0));
}

#[test]
fn fair_turns_round_robin_and_returns_memory() {
  let budget = Budget::new(usize::MAX);
  let mut fair = Fair::new(budget.clone());
  let c1 = Sender::Call(Call::new(Number::new(2).unwrap(), 0));
  let c2 = Sender::Call(Call::new(Number::new(4).unwrap(), 1));
  let c3 = Sender::Call(Call::new(Number::new(6).unwrap(), 2));
  fair.enter(c1).unwrap();
  fair.enter(c2).unwrap();
  fair.enter(c3).unwrap();
  // Duplicate enter is idempotent.
  fair.enter(c2).unwrap();
  assert!(budget.taken() > 0);

  assert_eq!(fair.next(&mut |_| true), Some(c1));
  assert_eq!(fair.next(&mut |_| true), Some(c2));
  // Skip blocked sender c3 and pick c1.
  assert_eq!(fair.next(&mut |s| s != c3), Some(c1));
  assert_eq!(fair.next(&mut |_| true), Some(c3));
  fair.leave(c2);
  assert_eq!(fair.next(&mut |_| true), Some(c1));
  assert_eq!(fair.next(&mut |_| true), Some(c3));
  drop(fair);
  assert_eq!(budget.taken(), 0);
}

#[test]
fn what_the_allocator_refuses_goes_back() {
  let budget = Budget::new(usize::MAX);
  let mut own = own(&budget);
  assert!(matches!(own.buffer(usize::MAX), Err(NoMemory)));
  assert_eq!((own.octets(), budget.taken()), (0, 0));
}

#[test]
fn a_buffer_never_grows() {
  let budget = Budget::new(100);
  let mut own = own(&budget);
  assert!(matches!(own.buffer(101), Err(NoMemory)));

  let mut buffer = own.buffer(4).unwrap();
  buffer.push(b"abc");
  buffer.push(b"def");
  assert_eq!(buffer.as_slice(), b"abcd");
  assert_eq!((buffer.asked(), own.octets(), budget.taken()), (4, 4, 4));

  // Its place is written anew, and never beyond its end.
  let written = buffer.fill(9, |place| {
    place.fill(b'x');
    Ok::<_, NoMemory>(place.len() - 1)
  });
  assert_eq!(written, Ok(()));
  assert_eq!(buffer.as_slice(), b"xxx");
  own.release(buffer);
  assert_eq!((own.octets(), budget.taken()), (0, 0));

  // What is not given back goes back with the connection.
  let _buffer = own.copy(b"abc").unwrap();
  drop(own);
  assert_eq!(budget.taken(), 0);
}

#[test]
fn a_table_doubles_up_to_its_most() {
  let budget = Budget::new(usize::MAX);
  let mut own = own(&budget);
  let mut table = Table::new();
  let mut rooms = std::vec![];
  for row in 0..20u64 {
    own.grow(&mut table, 20).unwrap();
    rooms.push(table.room());
    table.push(row);
  }
  rooms.dedup();
  assert_eq!(rooms, [8, 16, 20]);
  assert_eq!((table.asked(), budget.taken()), (160, 160));

  // Rows go in the order in which they came, and leave their places to later ones.
  for row in 0..100 {
    assert_eq!(table.first(), Some(&row));
    assert_eq!(table.take_first(), Some(row));
    own.grow(&mut table, 20).unwrap();
    table.push(row + 20);
  }
  assert_eq!((table.len(), table.room(), own.octets()), (20, 20, 160));
}

#[test]
fn an_item_in_many_frames_counts_what_it_holds() {
  let block = 7 * size_of::<usize>();
  let mut budget = Budget::new(200_000);
  let mut item = budget.begin(16_384, 1 << 20).unwrap();
  budget.add(&mut item, &[b'a'; 16_384]).unwrap();
  budget.reserve(&mut item, 1).unwrap();
  budget.add(&mut item, b"b").unwrap();
  assert_eq!(budget.taken(), 32_768);
  let whole = budget.whole(item).unwrap();
  assert_eq!(budget.taken(), 16_385 + block);
  assert_eq!(whole.as_ref().len(), 16_385);
  assert_eq!(whole.as_ref().last(), Some(&b'b'));
  drop(whole);

  // Without memory for the move it is whole all the same, and counts what it has.
  let mut item = budget.begin(16_384, 1 << 20).unwrap();
  budget.add(&mut item, &[b'a'; 16_385]).unwrap();
  budget.take(200_000 - 32_768 - 16_384).unwrap();
  let whole = budget.whole(item).unwrap();
  assert_eq!(budget.taken(), 200_000 - 16_384 + block);
  assert_eq!(whole.as_ref().len(), 16_385);
}
