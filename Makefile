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

dev: compose-up check