# hookrelay — Node.js implementation

[![CI](https://github.com/dtsar8/hookrelay-node/actions/workflows/ci.yml/badge.svg)](https://github.com/dtsar8/hookrelay-node/actions/workflows/ci.yml)


Self-hosted webhook delivery service: Node.js + Postgres. Retries with
exponential backoff, DLQ with replay, HMAC-SHA256 signatures, SSE status
stream, Prometheus metrics. Same contract and schema as the
[Rust reference implementation](https://github.com/dtsar8/hookrelay-rust); see
[`../README.md`](https://github.com/dtsar8/hookrelay) for the multilingual overview and the
theoretical comparison of implementations.

Async/await throughout: `node:http` server, `fetch` for deliveries
(manual redirect policy), `pg` pool for Postgres. Worker loops are
stoppable (`startWorkers(...).stop()`), which the integration test uses.

## Run

```bash
npm install
docker compose up --build          # app on :8083, Postgres on 127.0.0.1:5437
# or locally (Node >= 20):
DATABASE_URL=postgres://rusthook:rusthook@localhost:5437/rusthook npm start
```

> **Docker quirks:**
> - Listen port is set via **`BIND_ADDR=0.0.0.0:<port>`**, not `PORT=<port>`.
> - SSRF bypass: `ALLOW_PRIVATE_ENDPOINTS=1`.
> - To reach a receiver on the host from a container add `--add-host=host.docker.internal:host-gateway`
>   and register the endpoint as `http://host.docker.internal:<port>`.
> - Idempotency key is read from the **`Idempotency-Key` header**.
> - See [impl-quirks.md](https://github.com/dtsar8/hookrelay/blob/main/docs/impl-quirks.md) for the full cross-impl reference.

## Test

```bash
npm test                                                         # unit (node --test)
DATABASE_URL=postgres://rusthook:rusthook@127.0.0.1:5437/hookrelay_node_test \
  npm test                                                       # + integration (real Postgres)
```


## Known limitations

- Docker image built and smoke-tested via `docker compose up --build` (delivery verified). See the [hub README](https://github.com/dtsar8/hookrelay).
- Rate limiter and metrics counters are in-memory (exactly one process per database).
- Endpoint secrets are stored in plaintext (required for signing); protect the database accordingly.
- SSRF checks have a residual DNS-rebinding TOCTOU risk; without `API_KEY` the API is open.
- Multi-tenancy and gRPC are planned v2.
- Integration test is skipped when `DATABASE_URL` is unset; create the test database first (e.g. run Postgres via the Rust repo's `scripts/test.sh` pattern or `createdb` against a local Postgres on 5437).

## Layout (SDLC stages = git history)

| File | Stage | Role |
|---|---|---|
| `src/domain.js` | Design | state machine, retry policy, HMAC, SSRF (pure, unit-tested) |
| `src/store.js` | Implementation | all SQL (pg): fan-out TX, claim, attempt journal, DLQ TX |
| `src/app.js` | Implementation | routing/handlers, auth, SSE polling stream |
| `src/worker.js` | Implementation | async delivery loops, redirect guard, rate limiter |
| `src/metrics.js` | Implementation | hand-rolled Prometheus exposition |
| `src/main.js` | Wiring | config, migrations, HTTP server + workers |
| `test/` | Verification | unit + end-to-end (signature, idempotency, DLQ cycle) |
