# Notes

Team: Dastan Barys and Nikolay Rossoshanskiy

## How to run our image

From a fresh checkout of the fork's main branch, after the publish job succeeds:

```sh
export IMAGE="ghcr.io/fluffyxclouds/cdc-lab2:$(git rev-parse HEAD)"
docker pull "$IMAGE"
docker compose up -d
curl http://127.0.0.1:8001/health
docker compose down
```

## One design decision

We gave each peer a separate FIFO queue. If A cannot reach C, its worker retries
the same packet while the A-to-B worker continues. A local write can return
immediately. A sequence number on each link prevents a lost acknowledgement
from turning a retry into a second event. The same ordering keeps snapshot
markers behind earlier transfers.

## One bug and its fix

With the A–C link down, the causal-order test showed only `answer` in C's
log. B had seen A's question, but C had not. FIFO orders packets on one link
and cannot order two different links. We [fixed the delivery rule](https://github.com/Fluffyxclouds/cdc-lab2/commit/5fd60769acebdaac05c0c2e3137fe0fd5c5799ac)
by attaching the sender's pre-send message counts. C waits for the missing
question before advancing its clocks and displaying the reply.

We also ran the chaos test with seeds 1, 18, 42, 123, 2026 and 2406 on three
local HTTP servers with simulated timeouts. All six runs retained every cart
item and delivered each message once in causal order.
To repeat the seed 18 case with Docker, run `SEED=18 ./test.sh -k part5`.
