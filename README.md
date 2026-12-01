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
