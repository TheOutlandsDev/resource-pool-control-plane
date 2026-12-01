# Seeded lease and drain methods

The input in [lease-drain.json](fixtures/lease-drain.json) fixes the inventory, clock, node identity, two lease commands, and maintenance reason. The [expected result](fixtures/lease-drain.expected.json) is a separate hand-authored fixture. The replay compares the entire result to that expectation.

The replay instantiates the original `NodeAgent` and `NodeRepository` with the static inventory probe and a disposable SQLite file. It publishes a simulated connected runtime report with each observed node snapshot. An in-process ASGI client calls the original FastAPI status application and parses the readiness gauge from the Prometheus endpoint. A second repository object reads the first lease back from SQLite during the drain.

The replay command blocks Python-level host inventory reads, network address lookups, socket connections and subprocesses. This also blocks the Prometheus dependency’s default process collector from reading the system boot time during import. The status endpoint renders its own registry populated with the fictional snapshot.

The admission, persistence, contract, and status modules are carried over verbatim. The inventory module retains the original policy, static probe, and health calculation. The runtime module retains the connection state enum and status report model. The candidate exercises local admission and status behavior with a fictional controller signal. All observed hardware, identifiers, and times come from the fixture.
