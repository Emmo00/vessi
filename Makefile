CARGO ?= cargo
CARGO_TARGET_DIR ?= target

.PHONY: check build test fmt clippy e2e clean

check: fmt clippy test

fmt:
	$(CARGO) fmt --all -- --check

clippy:
	CARGO_TARGET_DIR=$(CARGO_TARGET_DIR) $(CARGO) clippy --workspace --all-targets -- -D warnings

test:
	CARGO_TARGET_DIR=$(CARGO_TARGET_DIR) $(CARGO) test --workspace

build:
	CARGO_TARGET_DIR=$(CARGO_TARGET_DIR) $(CARGO) build --workspace

e2e:
	@echo "E2E suite is implemented in Phase 2/3 under tests/e2e (requires real virtax + stock kubelet v1.38.0)."
	@exit 1

clean:
	CARGO_TARGET_DIR=$(CARGO_TARGET_DIR) $(CARGO) clean
