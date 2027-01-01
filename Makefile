.PHONY: fmt clippy test doc vcr deny package check init serve inspect docker-build docker-up release-preflight

fmt:
	cargo fmt --all -- --check

clippy:
	cargo clippy --workspace --all-targets -- -D warnings

test:
	cargo test --workspace

doc:
	RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps

vcr:
	cargo run --bin sqlhoused -- vcr-replay --fixtures tests/fixtures/live --strict-diff

deny:
	cargo deny check

package:
	cargo package --workspace --allow-dirty --no-verify

check: fmt clippy test doc vcr

init:
	cargo run --bin sqlhoused -- init --data-dir .sqlhouse-data

serve:
	cargo run --bin sqlhoused -- serve --bind 127.0.0.1:8086 --data-dir .sqlhouse-data

inspect:
	cargo run --bin sqlhoused -- inspect --data-dir .sqlhouse-data

docker-build:
	docker build -t sqlhoused:local .

docker-up:
	docker compose up --build

release-preflight: fmt clippy test doc vcr deny package
	actionlint .github/workflows/*.yml
	bash -n examples/curl_quickstart.sh
	python3 -m py_compile examples/python_sdk_quickstart.py
	@echo "All release preflight checks passed."
