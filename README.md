# crdtsim

CRDTs in Go, a simulator that compares how they sync, and a small web app for shared lists.

The data types are a counter, a PN-counter, a register, a set, a map, a sequence and a list document. Each one can sync in three ways: send the whole state, send only the changes (deltas), or send the operations. The simulator runs them on a simulated network and measures traffic, metadata size and whether all replicas end up equal. The web app uses the same code in the browser (as WebAssembly) and works offline.

## Get the code

```sh
git clone https://github.com/StanislavSizhuk/crdtsim_go.git
cd crdtsim_go
```

## What you need

Docker with Compose, `make` and `git`. Go is not needed: everything is built and run inside containers. It was tested on Linux and on Windows with WSL2.

## First run

```sh
cp .env.example .env
make image
make test
```

`.env` holds the tool versions and your user and group id (`UID`, `GID`). Put the output of `id -u` and `id -g` there, so the files that containers write to `results/` belong to you.

`make image` builds the images, `make test` runs the tests, and `make check` runs `gofmt`, `go vet` and `staticcheck`.

## Run the simulator

```sh
make smoke
```

This runs one small experiment and writes CSV files and a chart to `results/smoke`. An experiment is a YAML file in `experiments/`. The same file and seed always give the same output.

More commands:

- `make verify`: checks that every data type ends up with equal replicas in every sync mode, for 200 random seeds
- `make exp E=e1`: runs one full experiment, `e1` to `e8`, and writes it to `results/e1`
- `make report`: builds `results/report.html` and the charts from the saved results in `results/final`
- `make view`: shows `results/` at http://127.0.0.1:8080, open `report.html` there

`make help` lists everything else.

## Run the web app

The app needs PostgreSQL and HTTPS, so it runs with Docker Compose on a host that has a domain. The steps are in [deploy/README.md](deploy/README.md).

`make deploy-smoke` starts a throwaway copy of the stack and runs end-to-end tests against it. It is a check, not a way to open the app in a browser. It needs the `.env` from above.

## Folders

- `crdt/`, `repl/`: the data types and the sync code
- `sim/`, `workload/`, `metrics/`, `baseline/`: the simulator, workloads, measurements and the baseline
- `experiments/`, `experiment/`, `report/`: experiment configs, the runner and the report
- `server/`, `web/`, `cmd/`: the shared lists app and the command line tools
- `deploy/`: Docker Compose files for the server

## License

MIT
