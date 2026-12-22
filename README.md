# outlabs-taskq

[Auth docs](https://auth.outlabs.io/) · [Auth UI guide](https://auth.outlabs.io/integrations/outlabsauth-ui/) · [TaskQ docs](https://taskq.outlabs.io/) · [Use them together](https://auth.outlabs.io/integrations/taskq/)

Postgres-native durable task queue for Python services.

**Status:** alpha — latest published package **`0.1.0a44`** uses SQL contract **`0.6.12`** and Protocol revision **`1.0.18`**. The a44 change is package-only and on the API side: the HTTP facade stops claiming jobs for a client that has disconnected, so a stopped worker is no longer leased later jobs. a43 made a fatal settle report stop the worker service and released claims that land after admission closed. There is no database step; API and workers can upgrade independently. See the [a44 release notes](docs/RELEASE-0.1.0a44.md).

The a40 runtime introduced additive SQL
contracts 0.6.9–0.6.12 and migrations 0045–0048 add an installation-bound
terminal host-effect row lock and database-role queue admission owner. The
0.6.12 correction closes replay and standalone-scheduler admission paths, stores
role identity by OID, removes owner checks from the queue-row lock path, and adds
audited adoption and rotation for paused, quiesced queues.
See [ADR-038](docs/adr/ADR-038-terminal-host-effect-fence.md) and
[ADR-039](docs/adr/ADR-039-queue-admission-owner.md). The resource-oriented,
non-interactive CLI is a complete operator and coding-agent surface over direct
PostgreSQL and HTTP.

SQL functions in schema `taskq` are the contract. The Python package provides the installer, typed client, worker runtime, and an optional FastAPI facade. `outlabs-auth` is an optional adapter, not a hard dependency. Queue storage may be co-resident with the host database or dedicated; the HTTP facade may use OutLabsAuth, a host-supplied/remote authorizer, or simple packaged credentials, while trusted direct-SQL deployments use PostgreSQL capability roles.

## Docs

Start with the **[live TaskQ documentation](https://taskq.outlabs.io/)**:

1. [Install the package](https://taskq.outlabs.io/getting-started/install/) with Python 3.12+ and PostgreSQL 16+.
2. [Run the complete quickstart](https://taskq.outlabs.io/getting-started/quickstart/):
   migrate and bind a development database, create a queue, enqueue a task,
   start a worker and inspect the result.
3. [Add Auth and Auth UI](https://taskq.outlabs.io/getting-started/auth-and-admin-ui/)
   when your HTTP workers should use Auth identities and permissions.

Use the [CLI guide](https://taskq.outlabs.io/getting-started/cli/) for operations,
[standalone scheduler](https://taskq.outlabs.io/operations/standalone-scheduler/)
for recurring jobs, and [runtime-first upgrades](https://taskq.outlabs.io/operations/runtime-first-upgrades/)
before changing an existing installation. Auth is optional; Auth UI administers
identity while the TaskQ CLI operates queues and jobs.

Repository references for maintainers and deeper contracts:

| Doc | What it is |
|---|---|
| [`docs/CLI.md`](docs/CLI.md) | Operator/agent CLI contract, contexts, output, safety, and command catalog |
| [`docs/Consumer Rollout Safety.md`](docs/Consumer%20Rollout%20Safety.md) | **Mandatory consumer gate** — package, DB contract, authorization, immutable artifact, queue ownership, admission, and restart safety |
| [`docs/Queue Boundary Design.md`](docs/Queue%20Boundary%20Design.md) | **Queue ownership rule** — when workloads may share a queue, when they require separate operational bulkheads, and the tests that prove isolation |
| [`docs/CLI-MIGRATION.md`](docs/CLI-MIGRATION.md) | Intentional alpha grammar migration; there are no compatibility aliases |
| [`docs/adr/`](docs/adr/README.md) | Accepted reusable architecture decisions |
| [`docs/Task Queue 0.1 Function Manifest.md`](docs/Task%20Queue%200.1%20Function%20Manifest.md) | **Canonical 0.1 SQL surface** — migration 0001 derives from this |
| [`docs/Task Queue Stage 2A Typed Enqueue Specification.md`](docs/Task%20Queue%20Stage%202A%20Typed%20Enqueue%20Specification.md) | Typed enqueue contract |
| [`docs/Task Queue Stage 2B Worker Runtime Specification.md`](docs/Task%20Queue%20Stage%202B%20Worker%20Runtime%20Specification.md) | Worker runtime behavior |
| [`docs/Task Queue Stage 3 FastAPI and Authorization Specification.md`](docs/Task%20Queue%20Stage%203%20FastAPI%20and%20Authorization%20Specification.md) | Optional HTTP and authorization integration |
| [`docs/RELEASE-0.1.0a44.md`](docs/RELEASE-0.1.0a44.md) | The HTTP facade stops claiming for a disconnected client (contract 0.6.12 unchanged) |
| [`docs/RELEASE-0.1.0a43.md`](docs/RELEASE-0.1.0a43.md) | Fatal settle reports stop the worker service; late claims after admission closed are released (contract 0.6.12 unchanged) |
| [`docs/RELEASE-0.1.0a42.md`](docs/RELEASE-0.1.0a42.md) | Worker lease-time heartbeat ownership and facade release of undeliverable claims (contract 0.6.12 unchanged) |
| [`docs/RELEASE-0.1.0a41.md`](docs/RELEASE-0.1.0a41.md) | Bounded PostgreSQL 18 restore-verifier compatibility fix (contract 0.6.12 unchanged) |
| [`docs/RELEASE-0.1.0a40.md`](docs/RELEASE-0.1.0a40.md) | Queue-admission ownership correction, recovery, and staged rollout (contract 0.6.12) |
| [`docs/evidence/diverse-data-a40-pre-rollout-2026-09-18.md`](docs/evidence/diverse-data-a40-pre-rollout-2026-09-18.md) | First-consumer topology, local compatibility evidence, and production closing gates for Diverse Data |
| [`docs/RELEASE-0.1.0a38.md`](docs/RELEASE-0.1.0a38.md) | 0.1.0a38 workflow-continuation flow inheritance (contract 0.6.8) |
| [`docs/RELEASE-0.1.0a37.md`](docs/RELEASE-0.1.0a37.md) | 0.1.0a37 workflow-safe bulk admission and O(1) admission depth checks (contract 0.6.7) |
| [`docs/RELEASE-0.1.0a36.md`](docs/RELEASE-0.1.0a36.md) | 0.1.0a36 worker degraded-recovery and listener-error log visibility — package-only (contract 0.6.6) |
| [`docs/RELEASE-0.1.0a35.md`](docs/RELEASE-0.1.0a35.md) | 0.1.0a35 deploy-safe availability posture — outages keep workers alive-unready, bare 5xx classified unavailable; package-only (contract 0.6.6) |
| [`docs/RELEASE-0.1.0a34.md`](docs/RELEASE-0.1.0a34.md) | 0.1.0a34 consumer-safety fixes — redrive retry-budget helper, oversized workflow-params normalization; package-only (contract 0.6.6) |
| [`docs/RELEASE-0.1.0a33.md`](docs/RELEASE-0.1.0a33.md) | 0.1.0a33 installed-harness provenance fallback — package-only, no schema change (contract 0.6.6) |
| [`docs/RELEASE-0.1.0a32.md`](docs/RELEASE-0.1.0a32.md) | 0.1.0a32 lease-aware settlement backpressure recovery — package-only, no schema change (contract 0.6.6) |
| [`docs/RELEASE-0.1.0a31.md`](docs/RELEASE-0.1.0a31.md) | 0.1.0a31 safe fatal-settlement diagnostics — package-only, no schema change (contract 0.6.6) |
| [`docs/RELEASE-0.1.0a30.md`](docs/RELEASE-0.1.0a30.md) | 0.1.0a30 paused-queue worker backoff — package-only, no schema change (contract 0.6.6) |
| [`docs/RELEASE-0.1.0a29.md`](docs/RELEASE-0.1.0a29.md) | 0.1.0a29 worker-presence runtime compatibility fix — package-only, no schema change (contract 0.6.6) |
| [`docs/RELEASE-0.1.0a28.md`](docs/RELEASE-0.1.0a28.md) | 0.1.0a28 `taskq auth` CLI serialization fix — package-only, no schema change (contract 0.6.6) |
| [`docs/RELEASE-0.1.0a27.md`](docs/RELEASE-0.1.0a27.md) | 0.1.0a27 flow-control plane (contract 0.6.6) release notes and rollout |
| [`docs/RELEASE-0.1.0a26.md`](docs/RELEASE-0.1.0a26.md) | 0.1.0a26 production-integration closeout and rollout checklist |
| [`docs/RELEASE-0.1.0a25.md`](docs/RELEASE-0.1.0a25.md) | 0.1.0a25 complete operator read model and CLI foundation |
| [`docs/RELEASE-0.1.0a24.md`](docs/RELEASE-0.1.0a24.md) | Historical unreleased a24 candidate record |
| [`docs/RELEASE-0.1.0a22.md`](docs/RELEASE-0.1.0a22.md) | 0.1.0a22 standalone scheduler release notes and rollout checklist |
| [`docs/TaskQ Standalone Scheduler Specification.md`](docs/TaskQ%20Standalone%20Scheduler%20Specification.md) | Owner-approved standalone scheduler, target-attestation, manifest, and evidence contract |
| [`docs/RELEASE-0.1.0a21.md`](docs/RELEASE-0.1.0a21.md) | 0.1.0a21 compatible OutLabs Auth prerelease range and checklist |
| [`docs/RELEASE-0.1.0a20.md`](docs/RELEASE-0.1.0a20.md) | 0.1.0a20 OutLabs Auth a27 compatibility release and checklist |
| [`docs/RELEASE-0.1.0a19.md`](docs/RELEASE-0.1.0a19.md) | 0.1.0a19 compatibility fix, hardening changes, and release checklist |

## Install

Install the exact published prerelease selected by the consumer lockfile:

```bash
pip install outlabs-taskq==0.1.0a44
```

## Credential handling

Keep DSNs and HTTP credentials out of shell history and process arguments. Supply them through the
process environment using a secret manager, container secret, or service supervisor, then omit the
DSN from commands. A context stores only the environment-variable name:

```bash
# TASKQ_STAGING_DSN is the short-lived owner/migration DSN supplied by the deployment environment.
taskq --context staging db plan -o json
taskq --context staging db verify

# A context file is optional when the caller supplies target identity explicitly.
taskq --dsn-env TASKQ_STAGING_DSN \
  --expected-environment staging --actor operator:release-agent \
  db verify -o json
```

`taskq db plan`, `taskq db migrate`, and `taskq db verify` require a superuser or a managed
database-owner role with access to the private migration ledger and exact catalog. Migration also
requires
`CREATEROLE`. On PostgreSQL 16/18, the installer bootstraps `taskq_owner` and
retains owner membership on that migration role so later owner-only binding
and upgrades work. This must be a dedicated owner/migration credential: never
give it to an API, worker, or scheduler. Runtime logins receive only the
required TaskQ capability roles.

Migration `0019` deliberately stops at an unbound target before scheduler
activation. The fresh-database stop reports `TQ422` / `target_unbound` (exit 1).
Read the safe fingerprint from a new `db plan`, bind it, then review a fresh
plan before resuming migration. In published a42, `target show` refuses an
unbound target when the context already declares its future environment:

```bash
PLAN=$(taskq --context staging db plan -o json)
# Review PLAN and extract data.plan_digest.
taskq --context staging --yes db migrate --plan-digest "$PLAN_DIGEST"
taskq --context staging db plan -o json
# Read TASKQ_INSTALLATION_ID from data.target.installation_id in this plan.
taskq --context staging --yes target bind staging \
  --expected-installation-id "$TASKQ_INSTALLATION_ID" \
  --expected-binding-version 0
taskq --context staging db plan -o json
taskq --context staging --yes db migrate --plan-digest "$PLAN_DIGEST"
taskq --context staging db verify
```

Run the framework-neutral scheduler with static target expectations. The
bounded mode is first-class for platform timers and scale-to-zero databases:

```bash
taskq --context staging scheduler run
taskq --context staging scheduler once -o json
taskq --context staging scheduler doctor -o json

taskq --context staging schedule manifest plan examples/schedules.minimal.yaml -o json
taskq --context staging schedule manifest apply examples/schedules.minimal.yaml \
  --plan-digest "$PLAN_DIGEST"
```

Activating or resuming an interval schedule is `from now`: the first scheduler
pass initializes its recurrence and the first job becomes due after one full
interval. Activation does not enqueue an immediate job. Size attended pilot
windows accordingly, or use an explicit one-shot job when an immediate canary
is required.

The scheduler is a clock, not a task executor. Run one supervised scheduler per
database/environment, but place workers according to the application's existing
operating model. A single host-native worker can use a combined registry and
subscribe to multiple queues; TaskQ does not require one container per worker,
queue, task, or schedule. Prefer existing local worker hosts unless a particular
task has a documented cloud availability, latency, or network requirement.

### Concurrency model

TaskQ does not serialize independent jobs. A job without a `concurrency_key` may
run alongside any other claim, up to the explicit `WorkerOptions.concurrency`
and any configured queue flow cap. Worker concurrency defaults to one as a safe
deployment setting; applications that have parallel-safe handlers must size it
deliberately.

Use a `concurrency_key` only to name a real shared resource such as a browser
session, licensed renderer, or rate-limited provider. Jobs with different keys
do not block each other. A named key with no registered limit is conservatively
capped at one; raise that cross-worker cap with `set_concurrency_limit` when the
resource safely supports more than one user. Do not stamp unrelated stages with
one host-wide key: process lanes and task-name claim filters provide isolation,
while resource keys provide cross-worker mutual exclusion.

Priority controls which eligible job is claimed first; it does not create
parallel capacity and cannot bypass worker, queue, flow-key, or concurrency-key
limits. Keep ordering policy and resource capacity as separate decisions.

Every recurring source manifest must set `catchup: fire_once` or
`catchup: fire_all` explicitly. Do not rely on the current `skip` default: the
released SQL contract intentionally accepts only zero occurrences for that
policy, so continuous polling advances without enqueueing. A corrected
`skip_missed` semantic requires a new SQL migration and compatibility audit; it
is not being patched only in Python.

Worker services may still use their runtime settings. Operator CLI commands require an explicit
context or complete connection flags; they never infer a current context or endpoint. HTTP contexts
store a bearer-token environment-variable name, never a literal token or arbitrary header value.
OutLabs IAM provisioning reads `TASKQ_AUTH_DSN`.

Use `https://` for traffic that leaves a protected private network. The mounted facade intentionally
publishes its public wire contract at `/taskq/openapi.json`; deployments that do not want that route
reachable should gate it at the host application or reverse proxy.

## Package layout

```
src/taskq/
  sql/           # migrations 0001-0048, runner/verifier, manifest, SQL transport
  scheduler.py   # standalone runtime, bounded mode, doctor, YAML plan/apply
  protocol.py    # closed command/outcome/error single-source (Tier-0 parity-tested)
  continuations.py # pure policy compiler, negotiation, and derived identities
  registry.py    # typed Task[In, Out] registry
  client.py      # TaskQ facade: transactional typed enqueue
  transport.py   # TaskqTransport protocol
  worker.py      # supervisor + fair poll/presence/shutdown service
  settings.py    # secret-safe worker environment/CLI configuration
  testing.py     # fake client, enqueue assertions, direct work, inline and drain helpers
  cli/            # Click registry, contexts, transports, safety, output, errors
  http/          # optional clients, mounted facade, composable runtime/lifespan
```

## Consumer testing

Fast unit tests can replace one facade without starting a worker or database:

```python
from taskq.testing import FakeTaskQClient

with tq.replace_client(FakeTaskQClient()) as fake:
    await application_call()
    fake.assert_enqueued("mail.send", where={"payload.recipient": "me@example.test"})
```

Inline mode executes registered handlers immediately; bounded drain tests queued behavior without sleeps:

```python
from taskq.testing import drain, inline_mode

async with inline_mode(tq) as recorder:
    await application_call()
    assert recorder.settled("mail.send")[0].is_complete

report = await drain(tq, queue="mail", max_jobs=100)
assert report.completed == 1
```

These are consumer-test conveniences, not production modes. The fake intentionally does not model PostgreSQL fencing, privileges, budgets, or transaction isolation. Use a scratch PostgreSQL transaction with `work`, `require_enqueued`, or `drain(..., connection=connection)` when those contracts matter; every helper preserves caller transaction ownership and makes runaway caps fail loudly.

## Atomic native follow-ups

A handler declares its finite child graph in the registry and returns typed children with its
successful result. The parent settlement and every child insert commit together; the worker never
receives a generic producer client.

```python
from taskq import Complete, Followup, FollowupTarget, Task, TaskRegistry

child = Task(
    name="listing.enrich",
    queue="enrichment",
    input_model=EnrichInput,
    output_model=EnrichOutput,
    handler=enrich,
)

async def discover(payload: DiscoverInput) -> Complete:
    return Complete(
        result={"accepted": True},
        followups=(
            Followup(
                step="enrich",
                job_type=child.name,
                queue=child.queue,
                payload={"listing_id": payload.listing_id},
            ),
        ),
    )

parent = Task(
    name="listing.discover",
    queue="discovery",
    input_model=DiscoverInput,
    output_model=DiscoverOutput,
    followup_targets=(FollowupTarget(queue=child.queue, job_type=child.name),),
    handler=discover,
)

registry = TaskRegistry((parent, child))
```

Worker construction rejects missing or queue-mismatched target declarations. HTTP completion
authorizes the parent queue before decoding the body, then authorizes every distinct child queue
before SQL; direct SQL retains the trusted runner-role boundary.

## Future work

### Research Python 3.15 and Pydantic 2.14 adoption

**Status**: Research phase, not started.

- **Python 3.15.0** (released 2026-10-09). Evaluate: PEP 810 lazy imports (startup and import cost), PEP 686 UTF-8 default I/O, JIT improvements, the free-threaded build and abi3t stable ABI, the PEP 799 sampling profiler (`profiling.sampling`) for diagnosing runtime behavior, typing additions (PEP 728 TypedDict `closed`/`extra_items`, PEP 747 `TypeForm`), and the `frozendict` and `sentinel` builtins.
- **Pydantic 2.14** (released 2026-10-08, adds Python 3.15 support, drops 3.9). Evaluate: the stable `MISSING` sentinel, lazy-import support for cross-module models, `TypeForm` on `TypeAdapter`, native `frozendict`, native core schemas for `Fraction`/`deque`/`OrderedDict`/`Counter`/named tuples, and schema-build performance gains. Note behavior changes: the Decimal JSON Schema `pattern` is off by default, and `create_model` `__validators__` is heading toward deprecation in v3.
- **Research goals**: identify where these can improve this library (performance, typing, API ergonomics) and assess compatibility risk for downstream applications before committing to any change. Decide whether to raise minimum versions, add 3.15 to the supported/test matrix, or support both old and new.
- **Exit criteria**: written findings with a compatibility matrix, a list of candidate changes ranked by benefit and risk, and a decision on version support, before any implementation starts.
- **Testing**: per project policy, run the full test suite locally against Python 3.15 and Pydantic 2.14; no GitHub Actions CI.

## Development gates

GitHub Actions and other hosted CI are not a test or release gate for this repository. Before merging to `main` or tagging a release, run the full test suite and the same checks locally: `lint`, `dependency-audit`, both `import-isolation` and `unit` Python lanes, `built-artifacts`, both PostgreSQL `sql-contract` lanes, both `fresh-cluster-security` lanes, `races`, `stage3-audit`, `migrations`, `bench-smoke`, and both PostgreSQL `load-smoke` lanes. Run the `million-row-plans` check periodically and before releases to keep structural plans honest. Do not merge or tag with a failing check except through the repository's explicit break-glass process.

Before promoting a release, maintainers re-run the same checks in their own pre-release environment. The one exception to the no-hosted-CI rule is the tag-triggered PyPI publish workflow, which only publishes artifacts and requires manual approval.

## License

MIT — see [LICENSE](LICENSE).
