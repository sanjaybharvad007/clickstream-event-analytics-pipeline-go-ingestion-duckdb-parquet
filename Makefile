.PHONY: build test demo experiments report clean

build:
	go build -o bin/ingestd ./cmd/ingestd
	go build -o bin/loadgen ./cmd/loadgen

test:
	go vet ./...
	go test ./...
	python -m pytest -q

demo: build        ## collector + simulated load + batch pipeline + check against the truth
	bash scripts/demo.sh

experiments:
	python experiments/run_all.py

report:
	python scripts/report.py

clean:
	rm -rf bin data warehouse .pytest_cache
