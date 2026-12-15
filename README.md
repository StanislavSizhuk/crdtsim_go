# crdtsim

CRDTs in Go, a simulator that compares how they sync, and a small web app for shared lists.

- `crdt/`, `repl/`: the data types and the sync code
- `sim/`, `experiments/`, `report/`: the simulator and its experiments
- `server/`, `web/`, `deploy/`: the shared lists app

## Run

You need Docker and make.

```sh
make test
make smoke
```

`make help` shows the other commands.

## License

MIT
