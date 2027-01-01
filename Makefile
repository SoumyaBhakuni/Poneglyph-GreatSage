MODULES := packages/shared-contracts apps/great-sage apps/poneglyph-api
GO124_IMAGE := golang:1.24

.PHONY: verify verify-go124 smoke check-go124

verify:
	@for mod in $(MODULES); do \
		echo "=== $$mod ==="; \
		(cd "$$mod" && gofmt -l . && go vet ./... && go test -count=1 ./... && go test -race -count=1 ./... && go build ./...); \
	done

verify-go124:
	@docker run --rm -v "$(PWD):/src" -w /src $(GO124_IMAGE) sh -c '\
		set -eu; \
		export PATH="/usr/local/go/bin:$$PATH"; \
		for mod in $(MODULES); do \
			echo "=== $$mod (go1.24) ==="; \
			(cd "$$mod" && gofmt -l . && go vet ./... && go test -count=1 ./... && go test -race -count=1 ./... && go build -buildvcs=false ./...); \
		done'

smoke:
	./apps/poneglyph-api/scripts/smoke_great_sage.sh

check-go124:
	@echo "--- go.mod versions ---"
	@grep -rn "^go \|^toolchain " packages/shared-contracts/go.mod apps/great-sage/go.mod apps/poneglyph-api/go.mod
	@echo "--- CI / Dockerfiles ---"
	@grep -rnE "go-version|golang:|FROM .*go" .github/ Dockerfile* apps/ packages/ 2>/dev/null || echo "No in-repo CI/Dockerfile Go pins found."
