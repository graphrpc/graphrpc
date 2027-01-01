<div align="center">

<img alt="graphrpc" src="https://raw.githubusercontent.com/graphrpc/graphrpc/main/art/logo.webp" height="140">

<h1>graphrpc</h1>

[![GitHub][github-badge]][github-url]
[![Crates.io][crates-badge]][crates-url]
[![Docs.rs][docs-badge]][docs-url]
[![CI][ci-badge]][ci-url]
[![Coverage][codecov-badge]][codecov-url]
[![License][license-badge]](#license)

**A schema-driven RPC protocol over GraphQL and GraphQLx schemas for Rust.**

`no_std`-capable, `#![forbid(unsafe_code)]` sans-I/O protocol state machine and wire framing.

</div>

---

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

## MSRV

MSRV: **1.100** (Edition 2024).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.

[github-badge]: https://img.shields.io/badge/github-graphrpc%2Fgraphrpc-6E5A78?style=flat-square&logo=github&logoColor=F4B8C8&labelColor=2B222C
[crates-badge]: https://img.shields.io/crates/v/graphrpc?style=flat-square&logo=rust&logoColor=F4B8C8&label=crates.io&labelColor=2B222C&color=C88AA4
[docs-badge]: https://img.shields.io/docsrs/graphrpc?style=flat-square&logo=docsdotrs&logoColor=F4B8C8&label=docs.rs&labelColor=2B222C&color=869BB8
[ci-badge]: https://img.shields.io/github/actions/workflow/status/graphrpc/graphrpc/ci.yml?branch=main&style=flat-square&logo=githubactions&logoColor=F4B8C8&label=ci&labelColor=2B222C
[codecov-badge]: https://img.shields.io/codecov/c/github/graphrpc/graphrpc?style=flat-square&logo=codecov&logoColor=A8D8C6&label=coverage&labelColor=2B222C
[license-badge]: https://img.shields.io/badge/license-MIT%20%2F%20Apache--2.0-5A4B61?style=flat-square&labelColor=2B222C

[github-url]: https://github.com/graphrpc/graphrpc
[crates-url]: https://crates.io/crates/graphrpc
[docs-url]: https://docs.rs/graphrpc
[ci-url]: https://github.com/graphrpc/graphrpc/actions/workflows/ci.yml
[codecov-url]: https://app.codecov.io/gh/graphrpc/graphrpc
