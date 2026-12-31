//! Shared domain message and deterministic handler used across B0, B1, B2, and B3.

use serde::{Deserialize, Serialize};

/// Number of [`User`] records returned by the list call.
pub const USER_LIST_LEN: usize = 1_000;

/// Export size in octets for contention tests (1 GiB).
pub const EXPORT_TOTAL_BYTES: u64 = 1024 * 1024 * 1024;

/// Piece size in octets for export contention tests (16 KiB).
pub const EXPORT_CHUNK_BYTES: usize = 16 * 1024;

/// Number of 16 KiB pieces in one 1 GiB export (`65_536`).
pub const EXPORT_CHUNK_COUNT: u64 = EXPORT_TOTAL_BYTES / (EXPORT_CHUNK_BYTES as u64);

/// Number of small `user(id)` calls issued alongside a 1 GiB export.
pub const EXPORT_CONTENTION_CALLS: usize = 1_000;

/// User message returned by `user(id)` across all four baselines.
///
/// Field sizes: `id: u64`, `name: 12 octets`, `price: 8-octet decimal text`, `tags: 3 short strings`.
#[derive(Clone, PartialEq, Serialize, Deserialize, prost::Message)]
pub struct User {
  #[prost(uint64, tag = "1")]
  pub id: u64,
  #[prost(string, tag = "2")]
  pub name: String,
  #[prost(string, tag = "3")]
  pub price: String,
  #[prost(string, repeated, tag = "4")]
  pub tags: Vec<String>,
}

/// Request for a single user by identifier.
#[derive(Clone, PartialEq, Serialize, Deserialize, prost::Message)]
pub struct UserRequest {
  #[prost(uint64, tag = "1")]
  pub id: u64,
}

/// Request for a list of users starting at `base_id`.
#[derive(Clone, PartialEq, Serialize, Deserialize, prost::Message)]
pub struct ListUsersRequest {
  #[prost(uint64, tag = "1")]
  pub base_id: u64,
  #[prost(uint32, tag = "2")]
  pub count: u32,
}

/// Response holding a list of [`User`] records.
#[derive(Clone, PartialEq, Serialize, Deserialize, prost::Message)]
pub struct UserList {
  #[prost(message, repeated, tag = "1")]
  pub users: Vec<User>,
}

/// Request starting a 1 GiB export streamed in 16 KiB pieces.
#[derive(Clone, PartialEq, prost::Message)]
pub struct ExportRequest {
  #[prost(uint64, tag = "1")]
  pub chunks: u64,
}

/// One 16 KiB piece of an export stream.
#[derive(Clone, PartialEq, prost::Message)]
pub struct ExportChunk {
  #[prost(bytes = "bytes", tag = "1")]
  pub data: bytes::Bytes,
}

/// Builds one deterministic [`User`] matching the benchmark shape (`name` = 12 octets,
/// `price` = 8 octets, `tags` = 3 short strings).
pub fn make_user(id: u64) -> User {
  let suffix = id % 10_000_000;
  let name = format!("user-{suffix:07}");
  debug_assert_eq!(name.len(), 12);
  let price = String::from("12345.67");
  debug_assert_eq!(price.len(), 8);
  let tags = vec![
    String::from("alpha"),
    String::from("beta"),
    String::from("gamma"),
  ];
  User {
    id,
    name,
    price,
    tags,
  }
}

/// Builds a list of `count` deterministic [`User`] records starting at `base_id`.
pub fn make_user_list(base_id: u64, count: usize) -> UserList {
  let mut users = Vec::with_capacity(count);
  for i in 0..count {
    users.push(make_user(base_id.wrapping_add(i as u64)));
  }
  UserList { users }
}

/// Hand-encodes one [`User`] into `out`.
pub fn encode_user_manual(user: &User, out: &mut Vec<u8>) {
  out.extend_from_slice(&user.id.to_le_bytes());
  encode_str_manual(&user.name, out);
  encode_str_manual(&user.price, out);
  out.extend_from_slice(&(user.tags.len() as u32).to_le_bytes());
  for tag in &user.tags {
    encode_str_manual(tag, out);
  }
}

/// Hand-decodes one [`User`] from `input`, advancing the slice past the decoded value.
pub fn decode_user_manual(input: &mut &[u8]) -> Result<User, &'static str> {
  let id = read_u64_le(input)?;
  let name = decode_str_manual(input)?;
  let price = decode_str_manual(input)?;
  let tag_count = read_u32_le(input)? as usize;
  let mut tags = Vec::with_capacity(tag_count);
  for _ in 0..tag_count {
    tags.push(decode_str_manual(input)?);
  }
  Ok(User {
    id,
    name,
    price,
    tags,
  })
}

/// Hand-encodes a [`UserList`] into `out`.
pub fn encode_user_list_manual(list: &UserList, out: &mut Vec<u8>) {
  out.extend_from_slice(&(list.users.len() as u32).to_le_bytes());
  for user in &list.users {
    encode_user_manual(user, out);
  }
}

/// Hand-decodes a [`UserList`] from `input`.
pub fn decode_user_list_manual(input: &mut &[u8]) -> Result<UserList, &'static str> {
  let count = read_u32_le(input)? as usize;
  let mut users = Vec::with_capacity(count);
  for _ in 0..count {
    users.push(decode_user_manual(input)?);
  }
  Ok(UserList { users })
}

fn encode_str_manual(s: &str, out: &mut Vec<u8>) {
  out.extend_from_slice(&(s.len() as u32).to_le_bytes());
  out.extend_from_slice(s.as_bytes());
}

fn decode_str_manual(input: &mut &[u8]) -> Result<String, &'static str> {
  let len = read_u32_le(input)? as usize;
  if input.len() < len {
    return Err("truncated string");
  }
  let (head, rest) = input.split_at(len);
  *input = rest;
  let s = core::str::from_utf8(head).map_err(|_| "invalid utf8")?;
  Ok(String::from(s))
}

fn read_u32_le(input: &mut &[u8]) -> Result<u32, &'static str> {
  if input.len() < 4 {
    return Err("truncated u32");
  }
  let (head, rest) = input.split_at(4);
  *input = rest;
  Ok(u32::from_le_bytes([head[0], head[1], head[2], head[3]]))
}

fn read_u64_le(input: &mut &[u8]) -> Result<u64, &'static str> {
  if input.len() < 8 {
    return Err("truncated u64");
  }
  let (head, rest) = input.split_at(8);
  *input = rest;
  Ok(u64::from_le_bytes([
    head[0], head[1], head[2], head[3], head[4], head[5], head[6], head[7],
  ]))
}
