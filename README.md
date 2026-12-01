# Resource Pool Control Plane

This local release candidate demonstrates how a node reserves capacity for a lease and drains for maintenance. The fixture models one fictional node with 16 CPU threads, 64 GiB of RAM, and two fictional GPUs. The original admission policy reserves host headroom before accepting work.

## Replay the seeded lease

From this directory, use CPython 3.12.7 on Linux x86-64. Put the virtual environment in a temporary directory. The dependency file pins the wheels and their SHA-256 hashes.

```sh
replay_environment=$(mktemp -d)
python3.12 -m venv "$replay_environment/venv"
"$replay_environment/venv/bin/python" -m pip install \
  --only-binary=:all: --require-hashes -r requirements-replay.txt
"$replay_environment/venv/bin/python" -I -B replay.py
```

For offline setup, add `--no-index --find-links /path/to/verified/wheels` to the install command. The replay itself uses temporary SQLite and in-process HTTP requests. It prints the observations and exits successfully when they match the [expected results](fixtures/lease-drain.expected.json).

## Expected behavior

| Phase | `/healthz` | `/readyz` | Ready-for-new-work metric |
| --- | ---: | ---: | ---: |
| First lease accepted | 200 | 200 | 1 |
| Maintenance drain | 200 | 503 | 0 |
| Resumed | 200 | 200 | 1 |

The first lease holds 4 CPU threads, 8 GiB of RAM, and one fictional GPU throughout the drain. Repeating the first command returns the same lease. A second lease is rejected with `node_draining` and leaves no record. The same second command is accepted after resume.

The [methods](METHODS.md) describe the fixture, source selection, and checks.

## License

The original code, documentation, and fictional fixtures in this edition are available under the [Apache License, Version 2.0](LICENSE). See [NOTICE](NOTICE) for attribution and dependency scope.
