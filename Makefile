DATABASE_URL ?= postgres://trader:trader_secret@localhost:5432/trading_platform

build:
cargo build --workspace

check:
cargo check --workspace --all-targets

test:
cargo test --workspace

lint:
cargo clippy --workspace --all-targets --all-features -- -D warnings

fmt:
cargo fmt --all

fmt-check:
cargo fmt --all -- --check

compose-up:
docker compose up -d

compose-down:
docker compose down

migrate:
sqlx migrate run

sqlx-prepare:
	CARGO_INCREMENTAL=0 SQLX_OFFLINE=false cargo sqlx prepare --workspace -- --all-targets

sqlx-check:
	CARGO_INCREMENTAL=0 SQLX_OFFLINE=false cargo sqlx prepare --check --workspace -- --all-targets

dev: compose-up check
