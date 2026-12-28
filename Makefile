CARGO ?= cargo
CARGO_TARGET_DIR ?= target
VESSI_SOCKET ?= /run/vessi/vessid.sock

.PHONY: check build test fmt clippy e2e bench critest clean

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
	bash tests/e2e/run_e2e.sh

bench:
	python3 tests/e2e/bench_r16.py

critest:
	@mkdir -p docs/evidence
	critest --runtime-endpoint unix://$(VESSI_SOCKET) | tee docs/evidence/critest.log

clean:
	CARGO_TARGET_DIR=$(CARGO_TARGET_DIR) $(CARGO) clean
