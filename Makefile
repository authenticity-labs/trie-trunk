.PHONY: build rust test test-sql-ide test-revisions test-object-index schema wasm

CARGO_TARGET_DIR ?= $(CURDIR)/rust/target
export CARGO_TARGET_DIR

build: rust wasm
	mkdir -p build
	cp "$(CARGO_TARGET_DIR)/release/trunk" trunk.new && mv -f trunk.new trunk
	ln -sf ../trunk build/trunk

rust:
	cargo build --release --locked --manifest-path rust/node/Cargo.toml --bin trunk

test: rust wasm schema
	cargo test --locked --all-features --manifest-path ../pill-packer/rust/Cargo.toml
	cargo test --locked --manifest-path rust/Cargo.toml
	cargo test --locked --manifest-path rust/seeds/Cargo.toml --features query-language
	cargo test --locked --manifest-path rust/trunk/Cargo.toml --all-features
	cargo test --locked --manifest-path rust/node/Cargo.toml
	cargo test --locked --manifest-path rust/uuid-index/Cargo.toml
	node --test rust/seeds/js/design.test.mjs rust/seeds/js/ports.test.mjs rust/seeds/js/record-pointers.test.mjs rust/seeds/js/runtime.test.mjs
	@if psql --version 2>/dev/null | awk 'NR == 1 { major = int($$3) } END { exit !(major >= 16) }'; then \
		$(MAKE) test-sql-ide; \
	else echo "SQL IDE integration tests skipped (psql 16 or newer required)"; fi

test-sql-ide:
	cargo test --locked --manifest-path rust/node/Cargo.toml --lib cli_and_pgwire -- --ignored --test-threads=1

.PHONY: test-revisions
test-revisions: rust
	cargo test --locked --manifest-path ../pill-packer/rust/Cargo.toml --test record_binding
	cargo test --locked --manifest-path rust/uuid-index/Cargo.toml --lib collection::
	cargo test --locked --manifest-path rust/node/Cargo.toml --test object_revisions

test-object-index: rust
	cargo test --locked --manifest-path rust/uuid-index/Cargo.toml

schema:
	cargo test --locked --manifest-path rust/seeds/Cargo.toml --features query-language --lib --test http_definition --test metadata --test log_providers
	cargo test --locked --manifest-path rust/seeds/Cargo.toml --features query-language --test registration shipped_event_lineages_bind_to_their_registered_branches

	cargo run --locked --manifest-path rust/seeds/Cargo.toml --example log_setters -- --check

wasm:
	node rust/seeds/js/build.mjs
