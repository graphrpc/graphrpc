//! What a connection asks for, and what it gives back.

use core::time::Duration;

use crate::{
  Budget, Memory, NoMemory, Plain,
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
