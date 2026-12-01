# Trie Trunk

Trie Trunk is a Rust database for typed events and revisioned objects. Time and state tries narrow reads before the engine opens the matching records. A sparse Beds replica can run queries locally. Object collections support current-state search and revision history by UUID.

## Build

Use Rust with the `wasm32-unknown-unknown` target, Node.js, Make, and a C toolchain. Clone the public Pill Packer codec next to Trie Trunk.

```sh
git clone https://github.com/authenticity-labs/pill-packer.git
git clone https://github.com/authenticity-labs/trie-trunk.git
cd trie-trunk
rustup target add wasm32-unknown-unknown
make build
```

The build produces the native `trunk` executable and its WebAssembly counterpart. The codec revision verified for this initial release is `9c9a2735e08d427fb636dd415fc17af9cdd5cc46`.

### Native tools

The [Native builds workflow](https://github.com/authenticity-labs/trie-trunk/actions/workflows/native.yml) produces one archive per operating system and CPU, with a SHA-256 checksum alongside it. Each archive contains `trunk`, the `rx` codec CLI, and the `doc` Definition editor. On Windows the executables have the `.exe` extension.

| Platform | x86-64 | ARM64 |
| --- | --- | --- |
| Linux (glibc) | `x86_64-unknown-linux-gnu` | `aarch64-unknown-linux-gnu` |
| macOS | `x86_64-apple-darwin` | `aarch64-apple-darwin` |
| Windows (MSVC) | `x86_64-pc-windows-msvc` | `aarch64-pc-windows-msvc` |

To build just the native tools from the sibling checkouts above, run these commands from the Trie Trunk directory with the native Rust toolchain and C compiler installed. On Windows use Visual Studio C++ Build Tools for your target architecture.

```sh
cargo build --locked --release --manifest-path rust/node/Cargo.toml --bin trunk
cargo build --locked --release --manifest-path ../pill-packer/rust/Cargo.toml --features doc --bin rx --bin doc
```

## Run

```sh
./trunk install /tmp/example-trunk Example
./trunk serve --dir /tmp/example-trunk --control-socket /tmp/example-trunk/node.sock
```

Use `trunk ports sample` to model a Definition from every supplied record. Use `trunk ports import` to run the same modeling workflow and publish the data. Run `trunk beds query --help` for local and replica queries, or `trunk serve --help` for the PostgreSQL, HTTP, and Roots listeners.

## Test

Run `make test` for the Rust, codec, and WebAssembly suites. Install PostgreSQL 16 or later and put `psql` on your path to include the SQL wire integration tests.

## License

Trie Trunk is licensed under the [GNU Affero General Public License, version 3 only](LICENSE). The separate [Pill Packer codec](https://github.com/authenticity-labs/pill-packer) carries its own Apache 2.0 license.
