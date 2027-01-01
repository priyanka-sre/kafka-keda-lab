# kafka-keda-lab

A Kafka reliability lab on a local [kind](https://kind.sigs.k8s.io/) cluster. [Strimzi](https://strimzi.io/) runs a three-broker Kafka, [KEDA](https://keda.sh/) scales the consumers on lag, and three experiments check what happens under a burst and under failure. It is a learning project, not a production setup.

```mermaid
flowchart LR
  P[producer job] --> O[(orders<br/>6 partitions, 3 copies)]
  O --> C[consumers, 0 to 6]
  C --> R[(orders-processed)]
  K[KEDA] -- reads lag --> O
  K -- scales --> C
  V[verify job] -- compares message numbers --> O
  V --> R
```

## Experiments

Each run sends 6000 numbered messages. `verify` then reads both topics and looks for every number, so a repeat cannot hide a loss the way it could in a simple total.

Results from two GitHub Actions runs:

| Experiment | What happens | Lost | Processed more than once |
|---|---|---|---|
| `scaling` | a burst arrives while no consumer runs | 0 and 0 | 0 and 0 |
| `consumer` | all 6 consumers are killed with SIGKILL while working | 0 and 0 | 55 and 19 |
| `broker` | the node under one broker is killed while messages are being sent, and stays down | 0 and 0 | 119 and 0 |

Timings from the same two runs:

- **Scaling:** first consumer after 6 to 7s, all 6 after 31 to 32s, backlog of 6000 cleared after about 90s, then back to 0.
- **Broker:** the producer got every write confirmed, but the slowest took 9 to 11s. After the node came back, all replicas were in sync within 16 to 32s.

The number of repeats depends on where each consumer was when the failure hit. Later runs are under the Actions tab.

## What this shows

- **No loss with one broker down**, because each message has three copies and a write is confirmed only when at least two have it (`min.insync.replicas: 2` with `acks=all`).
- **Failures cause repeats.** Consumers commit their position after the work, so a crash repeats the last batch. This is at-least-once delivery. A real consumer must make repeats harmless, for example by storing the order number with a unique key.
- **Six consumers is the ceiling**, because the topic has six partitions. More would sit idle.

## Run it

You need Docker, kind, kubectl and Python 3. It starts five kind nodes, so give Docker plenty of memory. It has been tested only on GitHub's Linux runners.

```bash
./setup.sh                       # takes several minutes
python3 experiments.py scaling   # or consumer, or broker
kind delete cluster --name lab
```

Unit tests: `pip install -r app/requirements.txt pytest && python -m pytest -q`

## Design choices

- **One broker per node**, so killing a node takes down exactly one broker. The operators and clients run on a separate node.
- **Kill the node, not the pod.** Kubernetes would replace a deleted pod within seconds; a dead node keeps the broker down.
- **Lag, not CPU, drives scaling.** A consumer waiting on slow work uses little CPU while its backlog grows.

## Limits

- Not tested: two brokers down, a full disk, a network split, or a producer that crashes.
- There is no TLS or authentication between clients and Kafka.
- Work is simulated with a 50 ms sleep for each message.

## Next steps

1. Stop two brokers and confirm that writes are refused instead of lost.
2. Add an idempotent consumer and show that repeats have no effect.
3. Alert on consumer lag and under-replicated partitions.
