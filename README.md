# mapreduce

[![CI](https://github.com/LucasNobrega/mapreduce/actions/workflows/ci.yml/badge.svg)](https://github.com/LucasNobrega/mapreduce/actions/workflows/ci.yml)

Map Reduce

Based on the paper [MapReduce: Simplified Data Processing on Large Clusters](https://research.google/pubs/mapreduce-simplified-data-processing-on-large-clusters/) (Dean & Ghemawat, OSDI 2004).

## Development

```sh
make test    # unit tests with the race detector
make check   # everything CI runs: gofmt, go vet, golangci-lint, tests
```

CI runs the same checks, one `make` target per step, on every push (`.github/workflows/ci.yml`).
