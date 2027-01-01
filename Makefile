MODULES := packages/shared-contracts apps/great-sage apps/poneglyph-api
GO_IMAGE := golang:1.27

.PHONY: verify verify-go127 smoke check-go127

verify:
	@for mod in $(MODULES); do \
		echo "=== $$mod ==="; \
		(cd "$$mod" && gofmt -l . && go vet ./... && go test -count=1 ./... && go test -race -count=1 ./... && go build -buildvcs=false -o /dev/null ./...); \
	done

verify-go127:
	@docker run --rm -v "$(PWD):/src" -w /src $(GO_IMAGE) sh -c '\
		set -eu; \
		export PATH="/usr/local/go/bin:$$PATH"; \
		for mod in $(MODULES); do \
			echo "=== $$mod (go1.27) ==="; \
			(cd "$$mod" && gofmt -l . && go vet ./... && go test -count=1 ./... && go test -race -count=1 ./... && go build -buildvcs=false -o /dev/null ./...); \
		done'

smoke:
	./apps/poneglyph-api/scripts/smoke_great_sage.sh

check-go127:
	@echo "--- go.mod versions ---"
	@grep -rn "^go \|^toolchain " packages/shared-contracts/go.mod apps/great-sage/go.mod apps/poneglyph-api/go.mod
	@echo "--- CI / Dockerfiles ---"
	@grep -rnE "go-version|golang:|FROM .*go" .github/ Dockerfile* apps/ packages/ 2>/dev/null || echo "No in-repo CI/Dockerfile Go pins found."
