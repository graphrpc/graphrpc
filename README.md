<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/graphrpc/graphrpc/main/art/logo-dark.webp">
  <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/graphrpc/graphrpc/main/art/logo.webp">
  <img alt="graphrpc" src="https://raw.githubusercontent.com/graphrpc/graphrpc/main/art/logo.webp" height="140">
</picture>

<h1>graphrpc</h1>

<p>
  <a href="https://github.com/graphrpc/graphrpc"><img alt="GitHub" src="https://img.shields.io/badge/github-graphrpc%2Fgraphrpc-8E7B96?style=flat&logo=github&logoColor=FADBE4&labelColor=665768" height="24"></a>
  <a href="https://crates.io/crates/graphrpc"><img alt="Crates.io" src="https://img.shields.io/crates/v/graphrpc?style=flat&logo=rust&logoColor=FADBE4&label=crates.io&labelColor=665768&color=D198AE" height="24"></a>
  <a href="https://docs.rs/graphrpc"><img alt="Docs.rs" src="https://img.shields.io/docsrs/graphrpc?style=flat&logo=docsdotrs&logoColor=FADBE4&label=docs.rs&labelColor=665768&color=8FA6C2" height="24"></a>
  <a href="https://github.com/graphrpc/graphrpc/actions/workflows/ci.yml"><img alt="CI" src="https://img.shields.io/github/actions/workflow/status/graphrpc/graphrpc/ci.yml?branch=main&style=flat&logo=githubactions&logoColor=FADBE4&label=ci&labelColor=665768" height="24"></a>
  <a href="https://app.codecov.io/gh/graphrpc/graphrpc"><img alt="Coverage" src="https://img.shields.io/codecov/c/github/graphrpc/graphrpc?style=flat&logo=codecov&logoColor=CBEAD9&label=coverage&labelColor=665768" height="24"></a>
  <a href="#license"><img alt="License" src="https://img.shields.io/badge/license-MIT%20%2F%20Apache--2.0-9E8D99?style=flat&labelColor=665768" height="24"></a>
</p>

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
