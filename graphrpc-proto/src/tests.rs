#[test]
fn crate_metadata_matches_manifest() {
  assert_eq!(env!("CARGO_PKG_NAME"), "graphrpc-proto");
}

#[cfg(any(feature = "std", feature = "alloc"))]
#[test]
fn heap_tier_is_available() {
  let buf = std::vec::Vec::<u8>::new();
  assert!(buf.is_empty());
}

#[cfg(feature = "std")]
#[test]
fn std_tier_is_available() {
  assert!(!std::env::consts::OS.is_empty());
}
