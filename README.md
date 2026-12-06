<p align="center">
  <h1 align="center">bellows</h1>
</p>

<p align="center">
  <a href="https://crates.io/crates/bellows"><img alt="crates-badge" src="https://img.shields.io/crates/v/bellows.svg"></a>
  <a href="https://www.npmjs.com/package/@xjonathanlei/bellows"><img alt="crates-badge" src="https://img.shields.io/npm/v/@xjonathanlei/bellows"></a>
</p>

<p align="center">
  <strong>Durable task processing framework in Rust and TypeScript for applications of all sizes</strong>
</p>

## Introduction

`bellows` is a durable task processing framework with fully compatible implementations in Rust and TypeScript for building heterogeneous systems.

## Usage

```rust
// Define the task

struct SendWelcomeEmailTask;

#[derive(Debug, Serialize, Deserialize)]
struct SendWelcomeEmailPayload {
    email: String,
}

impl TaskDefinition for SendWelcomeEmailTask {
    const NAME: &str = "send_welcome_email";

    type Callback = String;
    type Trigger = PublishTrigger<SendWelcomeEmailPayload>;
}

// Define the processing logic

struct SendWelcomeEmailWorker;

impl Worker for SendWelcomeEmailWorker {
    type Task = SendWelcomeEmailTask;

    async fn process(
        self,
        _task_id: u64,
        task_payload: SendWelcomeEmailPayload,
    ) -> TaskResult<String> {
        // ...
    }
}

// Invoke the task from anywhere and optionally wait for the result

let backend = PostgresBackend::connect(DATABASE_URL).await?;
let awaitable = backend
    .publish_awaitable::<SendWelcomeEmailTask>(SendWelcomeEmailPayload {
        email: "alice@example.com".to_owned(),
    })
    .await?;
let result = awaitable.wait().await?;
println!("{result}");
```

## Request-driven execution

When an external host already knows which task to attempt, use `run_task_once` without launching a `WorkerDispatcher`. It accepts any `TaskExecutionBackend`, including all existing full backends:

```rust
use bellows::{
    PublishDispatchToken, PublishTrigger, TaskDefinition, TaskPublishingBackend, TaskResult, TaskSuccess,
    Worker, WorkerFactory, backends::in_memory::InMemoryBackend, run_task_once,
};

struct EchoTask;

impl TaskDefinition for EchoTask {
    const NAME: &str = "echo";
    type Callback = ();
    type Trigger = PublishTrigger<String>;
}

struct EchoWorker;

impl Worker for EchoWorker {
    type Task = EchoTask;

    async fn process(self, task_id: u64, payload: String) -> TaskResult<()> {
        println!("{task_id}: {payload}");
        Ok(TaskSuccess::done(()))
    }
}

struct EchoFactory;

impl WorkerFactory for EchoFactory {
    type Worker = EchoWorker;

    fn build(&self, _worker_id: u64) -> EchoWorker {
        EchoWorker
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let backend = InMemoryBackend::new();
    let task = backend.publish::<EchoTask>("Alice".to_owned()).await?;
    run_task_once(
        backend,
        EchoFactory,
        17,
        PublishDispatchToken::Task(task.task_id),
    )
    .await;
    Ok(())
}
```

## Built-in backends

Backend capabilities are separate in both languages:

| Capability              | API                                                             |
| ----------------------- | --------------------------------------------------------------- |
| `TaskPublishingBackend` | Immediate and future publication, returning a task receipt.     |
| `TaskExecutionBackend`  | Claim, renew, fail, and finish tasks.                           |
| `Backend`               | Both capabilities, plus subscription and awaitable publication. |

Plain publication supports callback-bearing definitions without registering a callback; singleton definitions are not publishable. Awaitable publication remains on the full backend because callback delivery needs its signal channel (a PostgreSQL listener). In Rust, import `TaskPublishingBackend` for concrete `publish` / `publish_future` calls, even on a full backend.

`bellows` currently ships with:

- an in-memory backend for lightweight testing;
- a SQLite backend for durable local development and single-process deployment scenarios; and
- a Postgres backend for durable multi-process and distributed deployment scenarios.

### SQLite signaling model

> [!IMPORTANT]
>
> The SQLite backend **ONLY** supports single-process deployment.

The SQLite backend persists tasks durably, but SQLite does not provide a native notification mechanism that can wake dispatchers in other processes.

Because of that, the built-in SQLite backend uses an in-process signal channel. Clones of the same `SqliteBackend` instance receive new-task notifications immediately, but separate processes sharing the same database file do not.

That means the SQLite backend is appropriate for local development, tests, and same-process worker setups, but it should not be treated as a distributed production backend.

A planned future extension will allow the in-memory signaling to be swapped out to something like Redis to support the multi-process deployment model.

### Postgres signaling model

The Postgres backend uses native `LISTEN`/`NOTIFY` signaling. Task inserts trigger `pg_notify`, and dispatchers subscribe through a dedicated listener connection.

Because the signaling is provided by Postgres itself, this backend works naturally across multiple worker processes and across multiple machines, as long as they can all reach the same Postgres database.

This makes the Postgres backend the built-in option intended for durable distributed deployments, while SQLite remains the lightweight single-process durable option.

#### Atomic task completion

PostgreSQL `finish` uses one parameterized statement to delete or reschedule the owned task and conditionally notify its registered callback, in both Rust drivers (native SQLx and Workers `tokio-postgres`) and TypeScript. The statement's implicit transaction commits the mutation and notification together; a notification error rolls back the mutation. Published rescheduling and singleton completion clear the old callback registration, so later completions do not replay it. Callback encoding happens before SQL, even without a registered callback; an encoding failure executes no SQL.

Completion now issues **one SQL execution instead of three** (`BEGIN`, mutation, `COMMIT`) without a callback, or **one instead of four** with a callback (previously a separate notification statement). These counts cover completion only, excluding connection setup, cold statement preparation, claims, renewals, and task side effects; they are not whole-task roundtrip or throughput claims.

A successful return confirms statement completion and implicit commit. Cancellation or connection loss after SQL is sent does **not** establish rollback: the outcome may be unknown, but mutation and notification remain atomic. Dropping a Workers completion future does not cancel already-sent SQL. Await backend `close()` to drain owned driver activity, including work whose consumer was cancelled; abrupt process or request termination cannot guarantee cleanup. Do not automatically retry an uncertain completion.

### Publishing without a listener

Use `PostgresPublishingBackend` when your producer only needs typed publication. It exposes no initialization, execution, subscription, or awaitable API. Create the schema and initialize tables separately with [`initialize_postgres_schema`](./bellows/src/backends/postgres.rs) through an administrative connection. This example assumes the existing `bellows` schema is initialized:

```rust
use bellows::{
    PublishTrigger, TaskDefinition, TaskPublishingBackend,
    backends::{
        PublishTaskError,
        postgres_publishing::{PostgresBackendOptions, PostgresPublishingBackend},
    },
    time::Instant,
};
use std::time::Duration;

struct Welcome;
impl TaskDefinition for Welcome {
    const NAME: &str = "send_welcome_email";
    type Callback = String;
    type Trigger = PublishTrigger<String>;
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let backend = PostgresPublishingBackend::connect_with_options(
        &std::env::var("DATABASE_URL")?,
        PostgresBackendOptions {
            schema: Some("bellows".into()),
        },
    )
    .await?;
    let publication = async {
        let now = backend.publish::<Welcome>("alice@example.com".into()).await?;
        let later = backend
            .publish_future::<Welcome>(
                "bob@example.com".into(),
                Instant::now() + Duration::from_secs(60),
            )
            .await?;
        Ok::<_, PublishTaskError>((now, later))
    }
    .await;
    // Await shutdown even when publication failed.
    backend.close().await?;
    let (now, later) = publication?;
    println!("Published {} and {}", now.task_id, later.task_id);
    Ok(())
}
```

#### Connection ownership

| Publication path                                                      | Resource ownership                                                                                                                                                            |
| --------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `connect` / `connect_with_options`, then `publish` / `publish_future` | Bellows owns a native SQLx pool or a Workers connection and driver. Await `close()`; closing any clone closes the shared resources.                                           |
| `publish_with_executor` / `publish_future_with_executor`              | Each associated function borrows a caller executor for one operation, without constructing a backend. The caller alone manages its transaction, connection, pool, and driver. |

On Workers, enable only `cloudflare` and use request-scoped Hyperdrive connections. Await owned backend shutdown on success and error paths before responding; dropping clones does not close the driver. Caller-owned `tokio_postgres::Client` and `tokio_postgres::Transaction` adapters leave driver cleanup to the caller. Never retain connections across requests. See the [TypeScript equivalent](./bellows-ts/README.md#postgrespublishingbackend) for `fromExecutor()` and its no-op external `close()`.

#### Caller-managed transactions

To make business mutations and task inserts atomic, execute both through the **same transaction**. Native executors support SQLx `PgPool`, `&PgPool`, `PgConnection`, and `Transaction<'_, Postgres>`. Using `Welcome` from above and an existing application table `accounts(email TEXT NOT NULL)`:

```rust
async fn create_account(
    pool: &sqlx::PgPool,
    email: &str,
) -> Result<bellows::backends::PublishedTask, bellows::backends::BoxBackendError> {
    let mut transaction = pool.begin().await?;
    sqlx::query("INSERT INTO accounts (email) VALUES ($1)")
        .bind(email)
        .execute(&mut *transaction)
        .await?;

    let receipt = PostgresPublishingBackend::publish_with_executor::<Welcome>(
        &mut transaction,
        email.to_owned(),
        PostgresBackendOptions {
            schema: Some("bellows".into()),
        },
    )
    .await?;
    // The borrow has ended; the caller can query, commit, or roll back the transaction.
    transaction.commit().await?;

    // Return the receipt for optional caller dispatch only after commit succeeds.
    Ok(receipt)
}
```

On an early return, dropping the transaction asks SQLx to roll it back; use `transaction.rollback().await` when you need to await rollback explicitly.

With the `cloudflare` feature enabled, optional explicit dispatch belongs at the call site after `create_account` resolves, using your caller-owned `pool` and dispatcher `namespace`:

```rust
use bellows::cloudflare::dispatch_task;

let receipt = create_account(pool, "alice@example.com").await?;
dispatch_task(namespace, Welcome::NAME, &receipt.task_id.to_string()).await?;
```

Retain `receipt` if dispatch fails; the transaction has already committed. On Workers, use the same commit boundary with a `tokio_postgres` transaction and your `worker::ObjectNamespace`. Do not dispatch while publication is still transaction-local.

A shared external pool is useful for connection reuse but does **not** join business mutations into one transaction. For example, with `pool: &sqlx::PgPool`, future publication borrows a shared handle without closing the pool:

```rust
let mut executor = pool;
let receipt = PostgresPublishingBackend::publish_future_with_executor::<Welcome>(
    &mut executor,
    "bob@example.com".into(),
    Instant::now() + Duration::from_secs(60),
    PostgresBackendOptions {
        schema: Some("bellows".into()),
    },
)
.await?;
```

For an ORM, implement `PostgresPublishingExecutor::query_task_id` by forwarding the supplied `PostgresPublishQuery.sql` once to the borrowed transaction. Bind `$1` to `task_name`, `$2` to the already-encoded `payload_json` text, `$3` to `callback_id`, and `$4` to `available_from_unix_ms`; normalize the returned `task_id` to the exact signed `i64` without a floating-point conversion. Return the original driver error as `BoxBackendError`. Do not reconstruct the insert, interpolate values, or fall back to the ORM's root client/pool. The [TypeScript adapter example](./bellows-ts/README.md#orm-adapters) illustrates the same query-only contract without an ORM dependency. If the ORM owns a transaction callback, await the **outer transaction operation**, including commit, before dispatching.

All paths validate explicit schema names and qualify the task table; with no schema option, they use the executor's existing search path. External publication does not initialize schemas/tables, issue `SET search_path`, or fall back to `public`.

#### Composing publication with SQL-produced rows

`backends::postgres_publishing::prepare_postgres_publication_from_encoded_rows::<T>` is a pure composition API, available with native `postgres` or wasm `cloudflare`. It returns an owned fragment with `sql()`, `parameters()`, and `read_receipts()`, without requiring an executor trait. The fragment is a single `INSERT ... SELECT ... RETURNING` body; Bellows owns its task columns and defaults. This example inserts posts and publishes one immediate task per inserted post in **one SQL execution**:

```rust
use bellows::{PublishTrigger, TaskDefinition, backends::PublishedTask};
use bellows::backends::postgres_publishing::{
    PostgresBackendOptions, PostgresEncodedRowsPublicationOptions,
    PostgresEncodedRowsSource, prepare_postgres_publication_from_encoded_rows,
};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct PostPayload { name: String }
struct PostCreated;
impl TaskDefinition for PostCreated {
    const NAME: &str = "post_created";
    type Trigger = PublishTrigger<PostPayload>;
    type Callback = ();
}

// Assumes posts(name text) and the Bellows schema were initialized administratively.
async fn create_posts(
    pool: &sqlx::PgPool,
    names: &[String],
) -> Result<Vec<PublishedTask>, Box<dyn std::error::Error>> {
    let fragment = prepare_postgres_publication_from_encoded_rows::<PostCreated>(
        PostgresEncodedRowsPublicationOptions {
            backend: PostgresBackendOptions { schema: Some("bellows".into()) },
            source: PostgresEncodedRowsSource {
                relation: "delivery_inputs".into(),
                payload_column: "encoded_payload".into(),
            },
            parameter_offset: 1,
        },
    )?;
    let sql = format!(
        "WITH inserted_posts AS (
            INSERT INTO posts (name) SELECT unnest($1::text[]) RETURNING name
         ), delivery_inputs AS (
            SELECT json_build_object('name', name)::text AS encoded_payload
            FROM inserted_posts
         ), published AS ({}) SELECT task_id FROM published",
        fragment.sql(),
    );
    let mut tx = pool.begin().await?;
    let ids: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(names)
        .bind(&fragment.parameters()[0])
        .fetch_all(&mut *tx).await?;
    let receipts = fragment.read_receipts(&ids)?;
    tx.commit().await?;
    Ok(receipts) // Explicit dispatch, if needed, belongs after this confirmed commit.
}
```

For `tokio_postgres`, compose the same SQL and bind `&[&names, &fragment.parameters()[0]]` to `transaction.query(...)`. Extract each `task_id` with `row.try_get::<_, &str>("task_id")`, collect driver errors before decoding, and pass the exact strings to `read_receipts`. The public function's API docs include compiled SQLx and `tokio_postgres` binding examples. Connection drivers and transaction finalization remain caller-owned, including on Workers.

**Encoded rows are a trusted boundary.** Each source row must contain a non-null PostgreSQL `text` value already compatible with the task's payload deserializer. The builder cannot serialize values that exist only in SQL. Rust's ordinary payload format is JSON; TypeScript accepts whatever its task codec consumes, including non-JSON text. Cross-language tasks must agree on their encoded payload contract.

Source relation/column names are individual, double-quoted identifiers matching `[a-z_][a-z0-9_]*`, at most 63 ASCII bytes; arbitrary SQL and qualified paths are rejected. The embedded backend options retain existing schema validation and search-path behavior. The only bind is the task name, never interpolated, at position `parameter_offset + 1` (offset `0..=65534`, checked against addition overflow and PostgreSQL's parameter limit).

The [TypeScript counterpart](./bellows-ts/README.md#compose-publication-from-encoded-sql-rows) has the same immediate-only, one-task-per-source-row contract. Empty sources return no tasks and empty receipts. Neither API promises row order or output-to-task positional correspondence. Callback-bearing definitions register no callback; singletons, scheduling, and awaitable publication are outside this primitive.

Both decoders require canonical positive decimal `task_id` **text** and validate all IDs before returning any receipts. Rust preserves exact positive IDs through `i64::MAX`; TypeScript rejects IDs beyond `Number.MAX_SAFE_INTEGER`. Rust's `PostgresPublicationReceiptError.task_id` and TypeScript's unsafe-ID error retain exact input text. This stricter positive-ID rule does not change legacy publication's acceptance rules.

Preparation and decoding do not perform I/O, initialize tables, change `search_path`, retry, dispatch, or finalize transactions. Decode inside the transaction and let failure abort it; receipts are provisional until caller commit. Do not automatically retry uncertain statement or commit outcomes. No migrations or changes to task execution are required.

#### Receipts, notifications, and dispatch

A receipt returned inside a transaction is **provisional**: the caller can roll back, and a later commit can fail. Receipt-validation errors can likewise refer to a row still pending in that transaction; they do not roll it back. Lower-level Rust receipts convert PostgreSQL's nonnegative signed `i64` IDs to exact `u64` values without a JavaScript safe-integer ceiling. TypeScript returns numeric receipts only for exact safe integers; otherwise `PostgresPublishedTaskIdError.taskId` retains the exact string ID, whether the insert committed in standalone publication or is still transaction-local. Retain exact IDs for recovery rather than blindly republishing; a database/transport exception after sending SQL is not proof of rollback.

PostgreSQL delivers the existing trigger notifications only after commit, and not after rollback; listener-free is not notification-free. Explicit Durable Object dispatch remains a separate caller action after successful commit. A post-commit dispatch failure does not undo publication: retain the receipt and recover dispatch using the original task name and ID instead of republishing. The Cloudflare processor accepts only canonical positive IDs up to `9007199254740991`; an exact ID outside that range requires a different recovery path.

This lower-level publishing backend provides no automatic retry, savepoint, transaction finalization, outbox, or durable dispatch guarantee. Future publication records availability only; an execution host must arrange invocation. Plain publication supports callback-bearing definitions without registering callbacks; singleton publication remains unavailable, and awaitable publication still requires the full backend. The high-level Cloudflare publisher below retains its owned publish/close/dispatch lifecycle and does not accept application transactions.

## Cloudflare Workers (Rust and TypeScript)

Both languages implement the **producer Worker -> one `global` Durable Object dispatcher -> service-bound processor Worker** topology. PostgreSQL stores payloads and controls execution eligibility; the SQLite-backed Durable Object accepts external dispatches in memory and persists processor scheduling hints. One processor routes published and singleton definitions by exact name and kind, claims before building a worker, renews ownership during processing, and awaits failure/completion recording.

Three complementary paths arrange invocation: prompt publisher dispatch, DO alarms for known schedules, and once-per-minute generic PostgreSQL rediscovery for missed invocations. Sweeping runs in a scheduled Worker, not inside the DO, and uses the same `global` dispatcher and processor.

### Producer

Use `createPostgresPublisher` from `@xjonathanlei/bellows/cloudflare/postgres` in TypeScript or `bellows::cloudflare::sdk::PostgresPublisher` in Rust. Bind one published task and its dispatcher; your application owns authentication, routing, business validation, and HTTP responses. The delegate is a typed operation, not an HTTP endpoint.

For Rust, target `wasm32-unknown-unknown` with `default-features = false, features = ["cloudflare"]`. This helper accepts input already validated by your application handler, as in the [compiled producer](./bellows/tests/integration/cloudflare/producer/lib.rs):

```rust
use bellows::{
    PublishTrigger, TaskDefinition,
    backends::postgres_publishing::PostgresBackendOptions,
    cloudflare::sdk::{
        PostgresPublisher, PostgresPublisherConfig, PostgresPublisherError,
        PostgresPublisherReceipt,
    },
};
use serde::{Deserialize, Serialize};
use worker::Env;

pub struct GreetingTask;

#[derive(Serialize, Deserialize)]
pub struct GreetingPayload {
    pub name: String,
}

impl TaskDefinition for GreetingTask {
    const NAME: &str = "cloudflare_greeting";
    type Callback = ();
    type Trigger = PublishTrigger<GreetingPayload>;
}

pub async fn queue_greeting(
    env: &Env,
    payload: GreetingPayload,
) -> Result<PostgresPublisherReceipt, PostgresPublisherError> {
    let publisher = PostgresPublisher::<GreetingTask, _>::new(|env: &Env| {
        Ok(PostgresPublisherConfig::new(
            env.hyperdrive("HYPERDRIVE")?.connection_string(),
            PostgresBackendOptions {
                schema: Some(env.var("BELLOWS_SCHEMA")?.to_string()),
            },
            env.durable_object("DISPATCHER")?,
        ))
    });
    publisher.publish(env, payload).await
}
```

See the [typed TypeScript handler](./bellows-ts/README.md#publisher). Construction performs no I/O. Synchronous configuration runs once per publication, so a delegate can be reused without retaining connections. Each call acquires a fresh listener-free publishing backend, publishes once, retains the ID, validates it, awaits backend shutdown, then awaits the complete `dispatchTask` / `dispatch_task` response from object `global`, supplying the published definition's exact name. Callers must await the operation within the request; it does not extend request lifetime.

For future work, await `publisher.publish_future(env, payload, available_from)` in Rust, where `available_from` is a `bellows::time::Instant`, or `publisher.publishFuture(env, payload, availableFromMs)` in TypeScript, using absolute Unix milliseconds. For example, use `Instant::now() + Duration::from_secs(60)` or `Date.now() + 60_000`. Both methods publish once and **dispatch immediately**, even for future availability. The initial processor invocation asks PostgreSQL for its availability hint; the dispatcher then arranges the later invocation. Neither dispatch hop carries payloads or scheduling metadata.

Success returns `PostgresPublisherReceipt` (`taskId: string` / `task_id: String`) and confirms **in-memory dispatch acceptance, not durable tracking, task completion, or business success**. Receipts remain ID-only. IDs must be canonical positive decimal strings no greater than `9007199254740991`. Callback-bearing definitions support plain publication only, without callback registration; singleton tasks are rejected.

`PostgresPublisherError` retains the first stage and cause, an optional exact receipt, and a separate later backend-close failure. Stages are `configuration`, `acquisition`, `publication`, `task-id`, `backend-close`, and `dispatch`. Top-level messages contain only the stage; underlying causes are available for deliberate inspection, not safe public responses or automatic logging.

- A close or dispatch failure with a receipt means the task was published but acceptance is unconfirmed, not necessarily rejected. Receipts remain ID-only: recover through a trusted path using `dispatch_task(namespace, Task::NAME, &receipt.task_id)` or `dispatchTask(namespace, task.name, receipt.taskId)` with the original definition, rather than publishing again.
- A `task-id` error also retains the exact committed ID, including TypeScript's otherwise unsafe PostgreSQL IDs. That ID is **unsupported by this processor** and needs a different recovery action, not blind redispatch.
- No receipt on a publication error is an unknown outcome, not proof of rollback. Never automatically republish.

Shutdown is awaited on ordinary error paths after acquisition; dropping/cancelling a Rust future, abrupt Worker termination, or a wasm trap has no async-finally guarantee.

### Processor and deployment

Use `createPostgresProcessor` from the same TypeScript subpath or `bellows::cloudflare::sdk::PostgresProcessor` in Rust. Supply a synchronous environment-to-config callback with the Hyperdrive connection string, optional schema, and typed task registrations. See the [Rust processor](./bellows/tests/integration/cloudflare/processor/lib.rs) for factory definitions and request-local cleanup:

```rust
use bellows::cloudflare::sdk::{PostgresProcessorConfig, PostgresProcessorTask};

let config = PostgresProcessorConfig::new(
    connection_string,
    options,
    vec![
        PostgresProcessorTask::new(greeting_factory),
        PostgresProcessorTask::new(full_name_factory),
        PostgresProcessorTask::singleton(singleton_factory),
    ],
).with_cleanup(cleanup);
```

See the [TypeScript registration example](./bellows-ts/README.md#processor).

Registrations must be non-empty with unique, non-empty definition names, matched by name and kind. Published claims check ID and persisted name; singleton claims create or reuse a row by name. Singleton workers receive `()` / `undefined` payloads and the claimed row ID.

The delegate owns worker IDs and a fresh listener-free execution backend for each selected attempt. It awaits the runtime, registered application cleanup, and Bellows backend shutdown before responding. Cleanup runs once whenever configuration returned, including invalid registries and unknown names; acquired backends always close afterwards, even if cleanup fails. Applications still own their side-effect resources; use separate business connections and register cleanup for work that can outlive the runtime. TypeScript cleanup must drain outstanding business promises after lease loss; Rust cleanup must retain resource ownership outside the aborted worker.

HTTP **200** reports `{ task, nextAction: { type: "done" } }` for an absent matching published task or committed terminal completion, or `{ task, nextAction: { type: "retryAt", atMs } }` for observed availability/leases and committed retries or self-rescheduling. `task` is the complete logical identity below. `atMs` is an absolute Unix millisecond timestamp: a finite, non-negative integer within JavaScript's safe-integer and Date ranges. Past timestamps request a prompt asynchronous recheck. Rust conservatively rounds hints upward to millisecond precision without adding query or cleanup latency. HTTP 200 describes a known next action, not business success. Runtime uncertainty and acquisition, cleanup, or backend-close failures return sanitized **500** responses; automatic diagnostics identify kind and lifecycle stage, not task names or driver errors. The processor runs once per request; the Durable Object schedules subsequent requests.

Keep the processor private, initialize schemas separately through an administrative connection, and use Hyperdrive with query caching disabled and verified origin TLS. TypeScript requires `nodejs_compat` for `pg`; Rust must omit it. Generic TypeScript root/Cloudflare imports do not load PostgreSQL or Node modules; the PostgreSQL subpath still requires `pg` compatibility.

For caller-managed integrations, direct `PostgresPublishingBackend` plus `dispatchTask` / `dispatch_task`, or `PostgresExecutionBackend` plus `runTaskOnce` / `run_task_once`, remain available. Await your own backend shutdown; do not construct the listening `PostgresBackend` in a Worker.

### Logical identity and bulk protocol

| Boundary                  | Envelope                                                              |
| ------------------------- | --------------------------------------------------------------------- |
| DO `POST /dispatch`       | `{ tasks: [{ task: TaskIdentity, intent: "run" \| "ensure" }, ...] }` |
| Processor `POST /process` | `{ task: TaskIdentity }`                                              |
| Bulk acceptance           | `{ ok: true }`                                                        |

A published identity is `{ kind: "published", taskId: "123", taskName: "name" }`; a singleton identity is `{ kind: "singleton", taskName: "name" }`. `run` requests an attempt; `ensure` is only for singleton bootstrap. Processor responses echo the full identity.

Use `dispatchTasks` / `dispatch_tasks` for batches; `dispatchTask` / `dispatch_task` wraps one published `run` entry. The entire batch is validated before launch; empty batches do nothing.

Names are exact, without trimming or normalization. Published dispatch IDs allow 1–200 UTF-16 code units; PostgreSQL processors require canonical positive decimal IDs up to `9007199254740991`. Singleton names must fit the 2,048-byte UTF-8 storage-key limit including `task:singleton:`. TypeScript rejects unsafe claimed singleton row IDs rather than rounding them.

### Minute-Cron PostgreSQL recovery

Use `createPostgresSweeper(configure)` in TypeScript or `bellows::cloudflare::sdk::PostgresSweeper::new(configure)` in Rust to recover missed dispatches and lost scheduling hints. Supply Hyperdrive, existing schema options, and the dispatcher namespace. Generic discovery needs no registry; optional singleton definitions configure bootstrap, not a discovery filter. **The entire selected schema must belong to that processor's workload.** Initialize it separately and disable Hyperdrive query caching.

Share the singleton definition with its processor factory:

```rust
use bellows::{SingletonTrigger, TaskDefinition};
use bellows::cloudflare::sdk::{PostgresSweeperConfig, PostgresSweeperSingleton};

pub struct SingletonTask;
impl TaskDefinition for SingletonTask {
    const NAME: &str = "cloudflare_singleton";
    type Callback = ();
    type Trigger = SingletonTrigger;
}

let config = PostgresSweeperConfig::new(connection_string, options, dispatcher)
    .with_singletons([PostgresSweeperSingleton::new::<SingletonTask>()]);
```

Host the scheduled handler in your producer or a dedicated Worker, and register `triggers.crons: ["* * * * *"]` in Wrangler. Exporting a handler alone does not register the trigger. See the [TypeScript setup](./bellows-ts/README.md#sweeper) and [Rust scheduled wrapper](./bellows/tests/integration/cloudflare/README.md#scheduled-sweeper).

Each read-only sweep redispatches due published and singleton tasks, including expired leases. PostgreSQL still decides whether they can execute. A fixed database-time cutoff and maximum ID bound the pass; pages advance past the last seen ID rather than using offsets. Concurrent changes behind the cursor wait for the next sweep.

Each page sends a bulk `run` request. After discovery succeeds, a bulk `ensure` request bootstraps configured singletons not submitted during discovery. Batches do not wait for earlier acknowledgements or limit processor concurrency.

The helper awaits launched dispatches and backend shutdown, including on errors. Reports count tasks: `discovered + bootstrapCandidates = accepted + failed` (`bootstrap_candidates` in Rust). **Accepted includes no-ops, not completion or durable tracking.** An uncertain batch counts all its entries as failed; candidate and batch failures do not stop later dispatches.

Errors retain partial counts, the first cause, bounded candidate context, and any later close error. Scheduled failures expose sanitized diagnostics; imperative error details may contain sensitive information.

Cron supplements immediate dispatch and DO alarms; it does not replace them. Overlapping sweeps are safe, but attempts remain at-least-once: use idempotent side effects. Recovery depends on successful sweeps and platform limits, not a strict 60-second guarantee.

### Durable scheduling and limits

External dispatch validates the batch, then launches distinct identities in memory before checking the warming alarm once per nonempty request. It performs no task writes, schedule scans, or durable attempt allocation. It sets the alarm only when absent or later than `now + 30 seconds`; an earlier or overdue alarm is left unchanged. This conditional write retains Cloudflare's normal output gating, and unrelated writes on the global object can also gate outgoing traffic. Active attempts deduplicate by published ID or singleton name through complete response consumption and result persistence. An active published duplicate cannot change routing; explicit redispatch of a merely pending ID can recheck immediately with a corrected name.

An **in-memory singleton set** suppresses repeated `ensure` requests, never recovery `run` requests or alarms. Reconstruction clears it; PostgreSQL makes rechecking safe. This reduces requests without blocking recovery.

One alarm selects `min(nextHeartbeatAtMs, earliest task deadline)`, where a running attempt contributes its watchdog deadline. The independent 30-second heartbeat continues while idle; an earlier task alarm does not postpone it. Alarms inspect persisted state, prepare all due attempts durably, then launch **every due distinct identity** without a Bellows concurrency cap, batching delay, or serialized processor queue, subject to Cloudflare/platform limits.

Only a fully consumed, successful, matching-identity `done` response deletes tracking; unsaved completion performs no writes. Any valid `retryAt`, including a past deadline, persists the schedule and resets infrastructure backoff. Transport/body errors, non-success responses, and invalid envelopes retry with deterministic exponential backoff from one second to thirty seconds: in memory for unsaved tasks, durably for already-persisted tasks. A valid business retry, including immediate failure, bypasses this backoff. Scheduled tasks remain persisted while running. Their 60-second watchdog supersedes interrupted or hung attempts, schedules infrastructure retry, and ignores stale results; best-effort transport cancellation does not prove that business work stopped. Unsaved external attempts have no durable watchdog.

PostgreSQL remains authoritative. A lease expiration is only a hint: another invocation may observe renewal and report a later deadline without building a worker. Successful self-rescheduling and scheduled failures retain the same task ID after database finalization. **Singleton success without a deadline immediately repeats**; use `TaskSuccess::schedule_next_run` / `TaskSuccess.scheduleNextRun` to space runs. Alarms and attempts are at-least-once; side effects and completion are separate operations, **not exactly-once**. Make side effects idempotent.

Dispatcher durability starts when a processor's valid `retryAt` hint is persisted, not at dispatch acceptance or PostgreSQL publication. Minute-Cron discovery adds recovery for lost initial dispatches, due abandoned leases, and committed retry/self-reschedule hints that never reached the DO. It does not strengthen in-memory acceptance into a durable acknowledgement or replace prompt dispatch and known-schedule alarms. There is no atomic publication-to-dispatch transaction, outbox, automatic republishing, or added callback delivery.

- [Rust example and harness](./bellows/tests/integration/cloudflare/README.md)
- [TypeScript example and harness](./bellows-ts/test/integration/cloudflare/README.md)
- [Mixed-language harness and shared fixtures](./interop-tests/cloudflare/README.md)

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](./LICENSE-APACHE) or <http://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](./LICENSE-MIT) or <http://opensource.org/licenses/MIT>)

at your option.
