# graphrpc

GraphRPC is a schema-driven RPC protocol over GraphQL and GraphQLx schemas.

> **Status:** early development. What stands on the wire can still change, so use one version at both ends.

## Crates

- `graphrpc-proto`: sans-I/O protocol state machine and wire framing (`no_std`, `#![forbid(unsafe_code)]`).

## Features (`graphrpc-proto`)

- `std` (default): enables standard library support.
- `alloc`: enables heap-allocated types without the standard library.
- `simulation`: lets a simulator look into a connection. What stands behind it may change in any
  version.

The `std` and `alloc` features are independent: neither implies the other, and all four feature
combinations build cleanly. With neither enabled, the crate is `no_std` without allocation.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.
