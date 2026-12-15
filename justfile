build:
    cargo build --release

check:
    cargo fmt --all --check
    cargo check --all-targets
    cargo clippy --all-targets -- -D warnings

test:
    cargo test

package: build
    python3 scripts/package.py

ci: check test package

clean:
    cargo clean
