SHELL := /usr/bin/env bash
.SHELLFLAGS := -euo pipefail -c
.DEFAULT_GOAL := build

PROGRAM_SO := ../target/deploy/private_channel_escrow_program.so
PROGRAM_KEYPAIR := ../target/deploy/private_channel_escrow_program-keypair.json
PROGRAM_ENV_KEY := ESCROW_PROGRAM_ID
# Solana loaders refuse new deploys and upgrades of SBPF v0 to v2 programs (SIMD-0500),
# so every build targets v3. Override only for local experiments.
SBF_ARCH ?= v3

.PHONY: install build build-test build-no-clients build-hook-fixture build-fuzz fmt generate-idl generate-clients
.PHONY: unit-test integration-test integration-test-no-build all-test fuzz
.PHONY: unit-coverage coverage-html all-coverage
.PHONY: build-localnet build-devnet deploy-devnet

# Install dependencies
install:
	pnpm install

# Build the program
# cargo-build-sbf must run from program/ so it sees only the on-chain package.
# From escrow-program root it also pulls the client crate (with host-only deps
# like tokio/mio/socket2) and fails under solana CLI 3.1.13's stricter sbf target.
build:
	$(MAKE) generate-clients
	cd program && cargo-build-sbf --arch $(SBF_ARCH)
	$(MAKE) build-hook-fixture

# Build the program with test-tree feature for integration tests
build-test:
	cd program && cargo-build-sbf --arch $(SBF_ARCH) --features test-tree
	$(MAKE) build-hook-fixture

# Transfer-hook program used only by the tests. LiteSVM and the integration
# validator load it so hook-bearing Token-2022 mints run a real hook. The .so
# lands in target/deploy/ next to the escrow program's.
build-hook-fixture:
	cd tests/transfer-hook-fixture && cargo-build-sbf --arch $(SBF_ARCH)
	cd tests/cpi-forwarder-fixture && cargo-build-sbf --arch $(SBF_ARCH)

# Build the prod program WITHOUT regenerating IDL / clients. Use after
# `make build` (or after restoring a CI artifact that already contains
# `clients/` and `idl/`) when you only need to rebuild the BPF binary —
# e.g. mid-test-suite when toggling between test-tree and prod features.
# Avoids the pnpm dependency that `generate-clients` requires.
build-no-clients:
	cd program && cargo-build-sbf --arch $(SBF_ARCH)

# Trident's embedded runtime (agave 2.3) only knows a draft of SBPF v3, so fuzzing runs
# a v0 build of the same source in target/fuzz. Switch back once Trident supports agave 4.
build-fuzz:
	cd program && cargo-build-sbf --arch v0 --sbf-out-dir ../../target/fuzz

# Format / lint code
fmt:
	cargo fmt --all
	@cd program && cargo clippy --all-targets -- -D warnings
	@cd tests/integration-tests && cargo clippy --all-targets -- -D warnings
	pnpm format

# Generate IDL from Codama annotations
generate-idl:
	@echo "Generating IDL..."
	pnpm run generate-idl

# Generate clients from IDL using Codama
generate-clients: generate-idl
	@echo "Generating clients..."
	pnpm run generate-clients

### Tests ###

# Run unit tests in program/
# install + generate-clients first so the TS suites can import the gitignored src/generated.
unit-test: install generate-clients
	@echo "Running unit tests for escrow program..."
	pnpm test:unit
	@cd program && cargo test

# Run integration tests without build (for CI composition)
integration-test-no-build:
	@echo "Running integration tests for escrow program..."
	@cd tests/integration-tests && cargo test -- --nocapture

# Run integration tests (includes build)
integration-test: build integration-test-no-build

all-test: unit-test integration-test

# Run the Trident fuzz harnesses. Separate cargo workspace, so it builds on its
# own; needs ../target/deploy/*.so and clients/rust from a prior build.
# Each run picks a random master seed and prints it, so a failure replays with
# TRIDENT_FUZZ_DEBUG=<seed>.
# TRIDENT_WITH_EXIT_CODE is required: Trident catches failed asserts, prints them
# and exits 0 otherwise, so the harnesses can never fail CI without it.
fuzz:
	@echo "Running fuzz harnesses for escrow program..."
	@cd tests/trident-tests && TRIDENT_WITH_EXIT_CODE=1 cargo run --locked --bin fuzz_escrow
	@cd tests/trident-tests && TRIDENT_WITH_EXIT_CODE=1 cargo run --locked --bin fuzz_rotate_bitmap
	@cd tests/trident-tests && TRIDENT_WITH_EXIT_CODE=1 cargo run --locked --bin fuzz_confidential

# Run unit tests with coverage
unit-coverage:
	@echo "Running unit tests with coverage..."
	@mkdir -p ../coverage
	@cd program && cargo llvm-cov --lib --tests --lcov --output-path ../../coverage/coverage-escrow-unit.lcov

# Generate HTML coverage report
coverage-html:
	@echo "Generating HTML coverage report..."
	@mkdir -p ../coverage
	@cd program && cargo llvm-cov --html --output-dir ../../coverage/coverage-escrow-html

# Run all coverage tasks
all-coverage: unit-coverage coverage-html

#############
# Localnet
#############
build-localnet:
	$(MAKE) generate-clients
	cd program && cargo-build-sbf --arch $(SBF_ARCH)
	@# Do NOT patch ESCROW_PROGRAM_ID from $(PROGRAM_KEYPAIR): the program ID is fixed by
	@# the program's declare_id! and matched by the indexer's hardcoded constant, so
	@# .env.local carries the canonical ID statically. The build keypair differs from
	@# declare_id, and deploying at it makes indexer-solana watch the wrong address.

#############
# Devnet
#############

# Build the program with devnet feature
build-devnet:
	$(MAKE) generate-clients
	cd program && cargo-build-sbf --arch $(SBF_ARCH)

# Deploy to devnet
deploy-devnet: build-devnet
	@echo "Deploying to devnet..."
	@if [ -z "$(DEPLOYER_KEY)" ]; then \
		echo "Error: DEPLOYER_KEY parameter is required. Usage: make deploy-devnet DEPLOYER_KEY=/path/to/deployer-keypair.json"; \
		exit 1; \
	fi
	solana program deploy $(PROGRAM_SO) \
		--program-id $(PROGRAM_KEYPAIR) \
		--keypair $(DEPLOYER_KEY) \
		--url devnet
