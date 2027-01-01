# Open Wearables

Open Wearables is a health/wearable data aggregation platform with a Python/FastAPI backend and a SvelteKit developer portal.

## Documentation Structure

- **This file** - Project overview, development workflow, general guidelines
- **[backend/AGENTS.md](backend/AGENTS.md)** - Backend-specific patterns and code examples
- **[frontend/AGENTS.md](frontend/AGENTS.md)** - Frontend architecture, testing, and review rules
- **[mcp/README.md](mcp/README.md)** - MCP server setup and available tools
- **[docs/dev-guides/how-to-add-new-provider.mdx](docs/dev-guides/how-to-add-new-provider.mdx)** - Adding wearable providers

## Project Structure

```
open-wearables/
├── backend/           # Python/FastAPI backend
├── frontend/          # SvelteKit developer portal
├── mcp/               # MCP server for AI assistants
└── docs/              # Documentation (Mintlify)
```

## Tech Stack

| Backend | Frontend | MCP |
|---------|----------|-----|
| Python 3.14+ | SvelteKit 3 + Svelte 5 + TypeScript | Python 3.13+ |
| FastAPI | Bun | FastMCP |
| SQLAlchemy 2.0 | Tailwind CSS v4 | httpx |
| PostgreSQL | | |
| Celery + Redis | Vitest + Playwright | |
| Ruff + ty | ESLint + Prettier | Ruff + ty |

## Development Workflow

### Docker (Recommended)

```bash
# Create the .env files and generate SECRET_KEY (safe to repeat)
make init

# Start all services
docker compose up -d

# Admin account and series type definitions are auto-created on startup (admin@admin.com / your-secure-password)
# Seed sample test data (optional)
make seed

# View logs
docker compose logs -f app

# Stop
make stop
```

### Access Points
- Frontend: http://localhost:3000
- API: http://localhost:8000
- API Docs: http://localhost:8000/docs
- Celery Flower: http://localhost:5555

### Makefile Commands

| Command | Description |
|---------|-------------|
| `make init` | Create the `.env` files and generate `SECRET_KEY` |
| `make build` | Build Docker images |
| `make run` | Start in detached mode |
| `make up` | Start in foreground |
| `make stop` | Stop containers |
| `make down` | Remove containers |
| `make test` | Run backend tests |
| `make migrate` | Apply database migrations |
| `make create_migration m="..."` | Create new migration |
| `make seed` | Seed sample data |
| `make frontend_verify` | Run every frontend check CI runs |

### Code Quality

**Backend:**
```bash
cd backend && uv run pre-commit run --all-files
```

**Frontend:**
```bash
cd frontend && bun run format && bun run lint && bun run check
```

### Database Migrations

When you rebase and `main` gained a migration in the meantime, `alembic heads` shows two heads. Resolve it by moving **your** migration to the end of the chain. Never touch a migration that is already on `main`: databases that applied it treat everything inserted before it as already done and skip it silently.

1. Set `down_revision` of your migration to the head from `main`.
2. Rename your file so its date is later than the last migration on `main`. Keep the `rev` id. If your dev database already ran this migration, run `make downgrade` before re-pointing and `make migrate` after; otherwise the database keeps your revision as current and never applies the migration from `main`.
3. CI checks the chain and fails on a second head, on a changed `down_revision` in a migration already on `main`, and on a deleted or renamed migration.

## Guidelines for AI Agents

1. **Read specialized docs** - See `backend/AGENTS.md` and `frontend/AGENTS.md` for patterns
2. **Never commit secrets** - Check for .env files, API keys, credentials
3. **Follow existing patterns** - Match the code style of surrounding files
4. **Run quality checks** - Always run lint/format after changes
5. **Use type hints** - All Python functions must have type annotations
6. **Test your changes** - Run relevant tests before considering work complete
7. **Update documentation** - When adding or changing endpoints, providers, API contracts, or features that integrators or operators can see or have to configure, update the relevant pages in `docs/`. Internal mechanisms (token handling, background tasks, tables that don't change the API) don't need docs
8. **Update API Reference navigation** - When adding, removing, or renaming **external** API endpoints (tagged `External: *`), update the `API Reference` tab in `docs/docs.json` to keep the endpoint list in sync
9. **Think beyond the current feature** - Before adding provider-specific or otherwise narrow logic, ask whether the same behavior will be needed elsewhere (other providers, entities). If likely, propose a shared abstraction upfront instead of a one-off implementation.

## Documentation Standards (docs/)

When working on documentation in the `docs/` directory:

### Code Examples
- Include complete, runnable examples users can copy and execute
- Show proper error handling and edge case management
- Use realistic data instead of placeholder values
- Include expected outputs for verification
- Specify language and include filename when relevant
- Never include real API keys or secrets

### API Documentation
- Document all parameters including optional ones with clear descriptions
- Show both success and error response examples with realistic data
- Include rate limiting information with specific limits
- Provide authentication examples showing proper format
- Explain all HTTP status codes and error handling

### Accessibility
- Include descriptive alt text for all images and diagrams
- Use specific, actionable link text instead of "click here"
- Ensure proper heading hierarchy starting with H2
- Structure content for easy scanning with headers and lists

### Mintlify Component Selection
- **Steps** - For procedures and sequential instructions
- **Tabs** - For platform-specific content or alternative approaches
- **CodeGroup** - For showing same concept in multiple programming languages
- **Accordions** - For progressive disclosure of information
- **RequestExample/ResponseExample** - For API endpoint documentation
- **ParamField** - For API parameters, **ResponseField** - For API responses
- **Expandable** - For nested object properties or hierarchical information

## Fork agent skills

Fork-specific playbooks live in `.agents/skills/`. Before starting work, check
there for a skill that matches the request, and follow its `SKILL.md`.

- **Supporting a new provider.** Read and follow
  `.agents/skills/support-new-provider/SKILL.md` before any request to support,
  add, integrate or review a wearable or health-data provider that upstream does
  not ship (e.g. "support COROS in our open wearables fork"), and during every
  upstream sync (rule 9 below).

## Fork-wins rules (upstream sync guardrails)

This repo is the `frontbacklabs/open-wearables` fork of `the-momentum/open-wearables`,
merged from upstream periodically. The rules below record deliberate fork divergences.
**On every upstream merge and every review or edit touching these areas, preserve them —
do not silently adopt upstream's version.** When upstream lands a feature that conflicts
with a fork rule, gate or adapt the feature rather than dropping the rule.

**Maintaining the rules:** whenever a change diverges the fork from upstream — a fork-only
fix, a deliberately different implementation, or behavior upstream lacks — add or update a
rule here in the same change. Name the symbols and files, state *why* the divergence exists
and what silently taking upstream's version would break, and mark upstreamable divergences
as candidates for upstreaming.

Treat these entries as interim overrides, not permanent forks: keep the fork behavior only
while upstream lacks an equivalent implementation. When upstream ships its own implementation
for the same issue, take upstream's version and delete the rule instead of carrying a parallel
fork divergence.

1. **String user IDs.** `User.id` and `FKUser` stay `Mapped[str]`/`String(255)` — the
   canonical ID is a raw Firebase UID, never a `UUID`. New upstream code that arrives
   with `user_id: UUID` annotations or `UUID(user_id)` conversions must be str-ified in
   app code and tests (`str(uuid4())` / `fake_firebase_uid()`). The same applies inside
   raw SQL: `data_type_coverage_repository` binds user ids as `text[]` and types its
   key aliases `str`, where upstream's `uuid[]` casts assume UUID-typed ids and break
   on Firebase UIDs. Several upstream tests assume UUID ids; align them to the fork
   contract (`str(uuid4())` / `fake_firebase_uid()`) rather than widening the model —
   #44 rewrote the polar/strava/import/multipart/user cases this way. Tests that
   cannot be aligned stay expected-fail. Keep the migration-scoped
   `_firebase_legal_acceptance` listener in `backend/migrations/env.py`.
   Upstream 3c9e8b1f4d27 creates a UUID foreign key to the fork's varchar
   user ID inline. Without the listener PostgreSQL rejects the CREATE before
   any later revision can run.
2. **ECR base images.** `backend/Dockerfile` (and worker/beat) use
   `public.ecr.aws/docker/library/python`, not upstream's Docker Hub base.
   `frontend/Dockerfile` uses ECR `node:22-alpine` + `npm i -g bun@1.4`. Take upstream's
   version bumps (e.g. Python 3.14) but keep the ECR bases.
3. **Google Health scopes stay trimmed.** `google_default_scope` in `backend/app/config.py`
   requests only `openid email`, `activity_and_fitness.readonly`,
   `health_metrics_and_measurements.readonly`, and `sleep.readonly`.
   `nutrition.readonly` and `settings.readonly` are deliberately absent — they were
   removed to keep Google OAuth verification surface minimal. Upstream features that
   call endpoints under a scope we do not grant (e.g. nutrition-log, hydration-log)
   must be gated on the connection's granted scope and skipped when ungranted — see
   `scope_granted()` in `google_health/helpers.py`. Re-adding a scope is a product
   decision, not a merge accident.
4. **API-key auth and Svix.** `api_key_service.py` stays synchronous `def`
   (`_authenticate`, `_require_api_key`, `_require_api_key_detached`) — no `await`
   call sites. Outgoing webhooks stay disabled by default; the self-hosted Svix
   server wiring and the `ENV: test` CI block stay intact. Upstream tests `await`
   these helpers; drop the `await` in tests rather than making the helpers async
   (#44).
5. **Ren branding.** Ren logotype (`frontend/src/lib/assets/logotype.svg` driving
   `Wordmark.svelte`), nav **Overview** (not Dashboard), titles `Ren — Open Wearables
   Platform` / `· Ren`, fork login copy, and fork favicons win over upstream branding.
   `sort_order` stays on summaries and their service layer.
6. **No fork migration is ever deleted**, and never edit a migration already on `main`.
   Two alembic heads after a sync are resolved with a new merge revision at the end
   of the chain (see `81ea20b3c94c`), not by repointing an existing revision.
7. **`app.sh` startup.** No `alembic upgrade head` at container start; keep the
   `$PORT` fallback. Upstream additions (extension install, data-migration scripts,
   `exec`) are fine to adopt alongside. Migrations run in the deploy pipeline
   instead: `buildspec.yml`'s post_build runs `alembic upgrade head` on the
   build host (VPC-attached, RDS IAM token as `ow_migration`) after the image
   pushes and before any `deploy_service` call, so a failed migration aborts
   the deploy — a merged-but-unapplied migration otherwise rolls the release
   back when new tasks crash on missing columns (2026-11-16, builds 44/45).
   `buildspec.migrate.yml` stays the manual path and the only path for
   downgrades. Keep the `pg_database` check in `backend/scripts/init/create_svix_db.py`
   (`create_svix_db`). Unconditional creation warns on every start because
   `ow_app` lacks CREATEDB even when Svix is provisioned. Candidate for upstreaming.
8. **Sleep latency.** `sleep_latency_seconds` is a fork-only field: the
   `sleep_details` column and its migration, `SleepSummary.sleep_latency_seconds`,
   the summaries-service population from the longest main-sleep session, the Oura
   ingest that fills it (`providers/oura/data_247.py`, `coverage.py`), and the
   event-record merge logic that preserves it. Upstream has no equivalent field —
   keep it through merges rather than resolving conflicts toward upstream's shape.
9. **Fork-only providers.** Providers listed in
   `.agents/skills/support-new-provider/fork-providers.json` exist only in the fork.
   An upstream sync must not overwrite, drop or break anything they need: their
   owned files, every shared-file line marked `fork-provider: <slug>`, and their
   `buildspec.yml` wiring. Keep our lines in conflicts (never take a shared file
   wholesale with `--theirs`), and adapt the provider to upstream API changes
   instead of dropping it. **The one exception:** once the upstream ref being
   merged natively supports the provider (a `ProviderName` member plus a
   strategy or factory case), upstream's implementation replaces ours. Run
   `python3 .agents/skills/support-new-provider/scripts/fork_providers.py verify`
   before and after every upstream merge. The preserve and adoption procedures are
   in `.agents/skills/support-new-provider/references/upstream-sync.md`.
10. **Event-record revision refresh.** `EventRecordRepository._refresh_by_external_id`,
    the detail `upsert`'s inserted flag and in-place field refresh, emit-on-insert in
    `create_detail`, `AggregateRepository.upsert`'s `accumulate_extremes` flag (the
    workout-stat mirror passes `False`), and the coverage `refresh_events` call on
    window changes exist so re-fetched records — the `PULL_SYNC_LOOKBACK` trailing
    window and overlapping webhook intervals — revise stored rows instead of
    duplicating them or pinning stale coverage bounds and aggregate extremes.
    Upstream's create paths don't refresh in place; taking upstream's versions
    reintroduces duplicates, stale values, and stale aggregates. Candidate for
    upstreaming; until then keep it through merges. The provider-setup doc note
    naming this deployment's `PULL_SYNC_LOOKBACK=2d` is fork-side too.
11. **Google Health webhook sync status.** Upstream #2081 handles per-item
    attribution and dispatch. Keep the coalesced-item skip in
    `webhook_push_task.py` so only the fetch emits a run. In
    `google_health/webhook_handler.py`, keep the per-notification commit,
    unconditional rollback before resolving failure context (an aborted
    transaction can still report is_active), user-attributed fetch failures
    and stable "Google webhook notification failed" log message. Keep
    `advance_last_synced_at` bound to fetch start via GREATEST or a pull
    can skip data that landed during the fetch. Candidate for upstreaming.

12. **Sleep summary resting heart rate.** `SleepSummary.resting_heart_rate_bpm`,
    the `resting_hr` entry in `_SLEEP_PHYSIOLOGY`, and the summaries-service
    rounding are the per-night RHR contract Ren's wearable ingest reads as a
    fallback. Upstream has no sleep-summary field for it today; keep it through
    merges and upstream the shape rather than dropping it in a sync.
35. **Sleep summary breathing disturbances.** (Backend Engineer, FRO-7491; spec Ontology Designer P21)
    On sync, keep the fork-only `SleepSummary.avg_breathing_disturbances`, its
    `_SLEEP_PHYSIOLOGY` entry in `event_record_repository.py`, and Orion's
    per-session rate in `orion_sleep/mapping.py` and `mcp_common/sleep.py` over
    upstream. Ren needs events per asleep hour on the wake day, weighted by main
    sleep length excluding naps. Epoch flags split nights across dates and mix
    counts with Apple rates. Apple's per-night sample placement is unverified and
    if its `startDate` precedes the OW sleep start, matching for this series must
    move to midpoint/overlap. Candidate for upstreaming.
13. **Google Health webhook degenerate intervals.** `GoogleWebhookHandler._window`
    widens any window under one second (`end < start + 1s`) to ±1 min around the
    instant, and `physical_interval` in `google_health/helpers.py` lifts the
    emitted `endTime` a second past `startTime` when the formatted bounds would
    not order: Google sends `startTime == endTime` and sub-second spans for
    instant records (blood-glucose, weight), and `to_rfc3339` truncates to whole
    seconds — a sub-second window passes `end <= start` yet collapses to equal
    bounds in the filter, so the Health API still 400s (`INVALID_TIME_RANGE`),
    which made every such webhook run FAILED. Upstream returns
    `min(starts), max(ends)` bare and formats the interval unchecked; taking its
    versions reintroduces guaranteed-400 syncs. Candidate for upstreaming; until
    then keep both guards through merges.
14. **Statement timeout and cancelled-statement recovery.** `db_statement_timeout_ms`
    (15 s) in `config.py` and the `connect_args` `-c statement_timeout` in
    `database.py` are fork-only — upstream sets no global timeout. Three compensations
    hang off it: `_BULK_STATEMENT_TIMEOUT_MS` + `SET LOCAL` in
    `DataPointSeriesRepository._insert_data_points` (the pull-lookback merge
    rewrites tens of thousands of rows and needs minutes, not 15 s), and
    `Sync247Run._transaction_ctx_wedged`/`_reset_session` (a statement cancelled
    inside a savepoint's release leaves a transaction context registered over a
    closed transaction that neither `rollback()` nor `close()` clears — unwind it
    via `__exit__` or every later statement raises "closed transaction inside
    context manager"). A third, `waiting_for_syncs` in
    `data_source_repository.py`, lets a sync wait up to 5 minutes for another one of the same
    user: upstream's short id trigger (#2230) locks the user's row until commit, so a new source
    waits for another provider's sync while later batches of its own provider wait for its locks.
    At 15 s they were cancelled and their samples lost. Every writer that resolves a source or
    takes `lock_users` before saving needs it; the rollup doesn't, because it is retried, and a
    deletion has its own `lock_timeout`. A user update gives up after 5 s with a retryable 503
    (`request_lock_timeout`). A sync that runs in a request (`async=false`) keeps the 15 s:
    `_get_db_dependency` marks its session with `REQUEST_SESSION`, and `waiting_for_syncs` skips
    those. `_reset_session` also recovers savepoint steps whose
    handlers commit internally. Upstream's `step` only calls `rollback()`; taking
    it drops the recovery. Keep all four through merges; if the global timeout is
    ever dropped the three compensations go with it.
15. **Live-sync mode switcher stays hidden.** This deployment runs a hybrid
    upstream cannot express — `pull` mode plus manually registered provider
    subscriptions, i.e. webhook push freshness *and* pull reconciliation
    (runbook: `ren-bbb/areas/eng/wearable-sync-latency.md`). The fork UI
    therefore has no PULL/WEBHOOK control: `LiveSync.svelte`, the
    `?/liveSync` form action, `setLiveSyncMode`, and `liveSyncLabel` are
    gone, along with their e2e coverage. Do not restore them on upstream
    sync UNLESS upstream ships a native UI for that hybrid mode. The
    backend `live_sync_mode` API still works and must not be flipped:
    `reconcile_provider_webhooks` registers subscriptions on `webhook` and
    deletes them on `pull` — for `oura` that removes the subscriptions
    registered via `POST /api/v1/oura/webhooks/subscriptions`, and for
    `google_health` registration 500s without `GOOGLE_PROJECT_ID`.
16. **Prev-page order on `_page_days` summaries.** `_page_days` returns
    `direction == "prev"` pages nearest-first — the reverse of `sort_order` —
    so `results[:limit]` keeps the days closest to the cursor.
    `get_recovery_summaries` and `get_activity_summaries` must then decode the
    cursor direction, `reverse()` the sliced page for display, and emit
    cursors with prev-page semantics (`next_cursor` always, `previous_cursor`
    only when `has_more`) — the contract `get_sleep_summaries` already
    implements. Upstream's versions do none of this: every `previous_cursor`
    page renders in reverse order and boundary pages dead-end or emit an
    empty page. The bug is latent upstream (it exposes `sort_order` only on
    `/summaries/activity`, and its prev-page tests compare `sorted()` dates),
    while the fork exposes `sort_order` on recovery too and its exact-order
    test catches it. Candidate for upstreaming; until then keep the
    direction/reverse/cursor block through merges rather than resolving
    `summaries_service.py` toward upstream's shape.
17. **Provider priorities are API-key readable.** `GET /api/v1/priorities/providers`
    takes `ApiKeyDep` (developer JWT *or* org API key), not `DeveloperDep` — Ren's
    DAS measurement ingest reads the configured order with the org API key so its
    provider-precedence mirror follows dashboard edits instead of drifting on a
    hardcoded copy. Write routes (`PUT` single and bulk) stay `DeveloperDep`-only.
    Upstream still gates the GET on the developer JWT; taking its version silently
    breaks every Ren ingest refresh (401s on a route the dashboard still calls
    fine). Candidate for upstreaming; until then keep `ApiKeyDep` on the GET
    through merges.
18. **CI `gate` job and ungated PR trigger.** `.github/workflows/ci.yml` is the
    fork's own test-only workflow (upstream's ci.yml is deleted — see rule 20):
    `backend-test`, `mcp-test`, `frontend-test`, and a closing `gate` job that
    `needs` all three and fails unless each result is `success` or `skipped`;
    `gate` is a required status check on `main`. The `pull_request` trigger
    deliberately has **no** `paths` filter so `gate` reports on every PR —
    GitHub blocks merges on required checks that never run, which a
    path-filtered workflow produces for docs-only or workflow-only changes.
    Taking upstream's ci.yml wholesale drops both pieces; the required check
    then waits forever and no PR can merge. Candidate for upstreaming.
19. **No `pr-validation.yml` workflow.** `.github/workflows/pr-validation.yml`
    (semantic PR-title lint via `amannn/action-semantic-pull-request`) is
    deleted on the fork: Ren wants PR checks limited to Devin Review + CI
    tests, and a title lint is not a test. Upstream still ships the file, so an
    upstream sync can restore it — keep it deleted on merge rather than
    re-adopting the lint. CodeQL default setup is likewise disabled in repo
    settings (Settings → Code security) so it cannot add non-test checks.
20. **Upstream CI automation stays deleted.** `.github/workflows/publish-images.yml`
    (Docker Hub publishing aimed at upstream's org), `.github/dependabot.yml`,
    and `.github/actions/nightly-guard/` are deleted on the fork: Ren wants PR
    checks limited to Devin Review + CI tests, and none of these produce test
    signal — publish-images targeted upstream's Docker Hub org and its nightly
    cron never ran on the fork anyway. Upstream still ships all three, so an
    upstream sync can restore them — keep them deleted on merge rather than
    re-adopting them. The fork's only workflow is the test-only `ci.yml` (rule 18).
    Keep upstream #2202's `pr-guidelines.yml` absent too. Its linked-issue
    and template checks would add a non-test gate.
    Paperclip receives merge and PR readiness events from the organization
    webhook relay defined in `frontbacklabs/ren-infra` (`merge_hook_relay.tf`).
    Restoring the old workflow on `main` would disable the relay for this repo.
21. **`PersonalRecordResponse` has no `id`.** Upstream #1807 dropped the field
    when it rewrote the personal-record endpoints — `GET` returns an unsaved
    fallback record that has no id, so a required `id` 500s the no-record path.
    Our copy survived the 2026-11-01 sync only as a merge-resolution artifact,
    and #44 removed it; the response contract is upstream's shape. Do not
    re-add `id` (or a deprecated nullable copy) in a sync or review — if upstream
    reintroduces the field, take upstream's version and delete this rule.
22. **Oura `sleep_total_duration_minutes` prefers the provider total.** In
    `backend/app/services/providers/oura/data_247.py`, `save_sleep_data` stores
    Oura's own `total_sleep_duration` (normalized into the `total_sleep_duration`
    key) as `sleep_total_duration_minutes`, falling back to the deep+light+REM
    stage sum only when the provider omits it. Upstream derives the value purely
    from the stage sum; when Oura epochs are unclassified into a stage the sum
    under-reports real sleep (observed ~222 min short on one production night,
    frontbacklabs/ren-backend FRO-199). Nap inference consumes this field as
    net-asleep minutes, so the provider figure is authoritative.
    Candidate for upstreaming.
23. **Raw timeseries `total_count` is opt-in.** `include_total` on
    `TimeSeriesQueryParams` (`backend/app/schemas/model_crud/activities/data_point_series.py`),
    the same-named query param on `GET /api/v1/users/{id}/timeseries`
    (`backend/app/api/routes/v1/timeseries.py`), and the count guard in
    `DataPointSeriesRepository.get_samples` (`params.cursor is None and
    params.include_total`) exist because upstream's `get_samples` runs
    `query.count()` over the `SeriesSample`×`DataSource` join on **every**
    cursorless raw first page — a full aggregate over the largest table, paid
    per request. Under the Nov 17+ Aurora read amplification (SDK sync surge
    plus measurement-cacher hourly fan-out) that count was the largest
    per-request read cost on the API surface (FRO-245). Default-off is the
    point: an opt-out flag would keep the COUNT for every client that never
    changes. `pagination.total_count` stays `null` unless `include_total=true`
    — already the value for cursor pages and every non-raw resolution. Taking
    upstream's unconditional count silently restores the amplification, so
    keep the flag and guard through merges. Candidate for upstreaming; until
    upstream ships an equivalent opt-in, this rule stays.
24. **Body-summary latest lookup probes per source/type.**
    `DataPointSeriesRepository.get_ranked_latest_values` finds the newest reading
    before `before_date` with a lateral `ORDER BY recorded_at DESC LIMIT 1` for
    each user data source × requested series type before grouping to one newest
    timestamp per type, then reads each two-day window through a lateral probe
    with an `OFFSET 0` flattening barrier. Those probe shapes are what use
    `uq_series_sample_source_type_time (data_source_id, series_type_definition_id,
    recorded_at)`: the user-wide grouped `max(recorded_at)` cannot use the index's
    leading `data_source_id`, scans a heavy user's whole `series_sample` history,
    and is cancelled by the fork's 15 s statement timeout on `/summaries/body`.
    Keep the per-pair probes through merges; dropping them reintroduces the scan.
    Candidate for upstreaming.
25. **Raw timeseries `sort_order` uses composite sample cursors.** `sort_order` on
    `TimeSeriesQueryParams` and `GET /api/v1/users/{id}/timeseries` is fork-only
    (c8b5d3ab): upstream reads raw samples oldest-first only. After upstream #2155
    dropped `SeriesSample.id`, the keyset key is
    `(recorded_at, data_source_id, series_type_definition_id)` and cursors use
    `encode_sample_cursor`/`decode_sample_cursor`. In
    `DataPointSeriesRepository.get_samples` the tuple comparison and every `ORDER BY`
    column must follow the requested direction, and both reverse for a `prev` page;
    `TimeSeriesService.get_timeseries` must keep the fork's cursor contract
    (`next_cursor` always on a backward page, `previous_cursor` only when older rows
    remain). Taking upstream's ascending-only block silently reverses `desc` pages
    and taking its service cursor block dead-ends backward pagination at the first
    page. Raw cursors issued before the id-drop deploy are invalid and clients must
    restart from page 1. Candidate for upstreaming.
27. **Workout JSONB payload columns stay unindexed.** `WorkoutDetails` deliberately has no
    `ix_workout_details_segments_gin`, `ix_workout_details_hr_zones_gin`, or
    `ix_workout_details_power_zones_gin`: the fork reads `segments`, `hr_zones`, and
    `power_zones` only by `record_id` and writes them as payloads, while no application query
    uses a JSONB containment/path operator those `jsonb_path_ops` indexes serve. The indexes
    are pure write amplification on the hot workout insert/upsert path (FRO-3090), so taking
    upstream's model or re-adding the indexes in a sync silently slows every detailed workout
    write. Candidate for upstreaming; if upstream removes or replaces them with a used access
    pattern, take upstream's version and delete this rule.
28. **API-key connect and the Throne provider.** `POST /api/v1/users/{user_id}/connections/{provider}` in `backend/app/api/routes/v1/connections.py`, the `api_key_connect` capability, `ApiKeyConnectable` protocol, and `IncompleteSyncError` in `services/providers/base_strategy.py`, `ApiKeyConnectRequest` in `schemas/model_crud/user_management/user_connection.py`, and the sync-cursor handling in `integrations/celery/tasks/sync_vendor_data_task.py` (all marked `fork: api-key-connect (upstream #1780)`) let providers without OAuth connect with a user-pasted key. They are a port of the-momentum/open-wearables#1780's generic piece, with identical names. Upstream has no paste-a-key connect flow, and taking upstream's versions of those files would drop the route Ren's Throne connect calls (MAS `POST /integrations/throne/token` would 404, and every Throne user would be stuck unable to reconnect). Throne itself (`services/providers/throne/**`, fork series types 900–905, `throne_*` config, the `ren-throne-token-key` block in `buildspec.yml`) is a fork-only provider under rule 9 and `fork-providers.json`. The Throne token is stored in `user_connection.access_token` as Fernet ciphertext under `THRONE_TOKEN_ENCRYPTION_KEY`. Never store it in plaintext, log it, or return it in any response. **When upstream merges #1780 (or an equivalent API-key connect), take upstream's generic piece, re-point Throne at it, and delete the generic half of this rule; the Throne half stays until upstream supports Throne natively.** Additive only: no migrations, and no change to existing routes or providers. Experimental (Ryan, FRO-1486).
29. **Notify after background data changes.** Keep `emit_data_changed` in
    `backend/app/services/sync_status_service.py`, its coalesced post-commit calls in
    `ArchivalService.roll_up_queued_days` (including reconciliation), and the calls in
    `finalize_stale_sleep_task.py` and `save_sdk_sleep_task.py`.
    Keep change detection in `SeriesRollupRepository` and `SeriesReconcileRepository`:
    a recompute that leaves served values unchanged should not notify. An ingest completion
    can precede these writes, leaving Ren's webhook-triggered read stale without these
    follow-up events. Candidate for upstreaming.
30. **Linked profiles share one Withings grant.** `BaseOAuthTemplate.shares_grant_across_linked_connections`
    (on for `WithingsOAuth` only), `_share_grant_with_linked` (called from `_save_connection` and
    after every successful refresh), `_adopt_linked_grant` (a rejected refresh adopts a newer grant
    a linked active connection holds before revoking), and
    `UserConnectionRepository.share_tokens_with_linked` / `get_newest_linked_grant` exist because
    Withings keeps one live grant per (app, Withings account): authorizing or refreshing it from one
    profile voids every linked profile's tokens. `withings_token_error` treats envelope status 503
    ("Invalid params") on `refresh_access_token` as a spent grant. `_refresh_once_per_run` in
    `api_client.py`, with `failed_refreshes_var` scoped by `sync_run_context`, makes a sync run's
    later token requests re-raise its first refresh failure instead of calling the token endpoint
    again. Taking upstream's versions brings back the dead linked profile that fails every hourly
    pull and the per-run refresh storm that trips Withings' 601 rate limit (FRO-6458). Candidate for
    upstreaming.
31. **Google Health webhook coalescing.**
    - 2026-12-15 — Backend Engineer (FRO-6833). Preserve the cursor on clips in
      `webhook_handler.py` (`google_health_webhook_max_window_hours`, default 48),
      one lost-fetch recovery in `webhook_window.py`, chunk writes in `data_247.sync_data_type`
      and `helpers.extend_points` across Google handlers. Removing these bounds can
      replay an oversized backlog until each worker runs out of memory. Candidate for upstreaming.

    Keep `GoogleWebhookHandler._queue_window`
    and `GoogleWebhookWindowStore` in `backend/app/services/providers/google_health/`,
    and `process_google_coalesced_webhook` in `webhook_push_task.py`. They collapse
    bursts into one fetch and sync status per user and data type, and reschedule 429s
    using the `Retry-After` carried by `api_client`, without sleeping in the worker.
    A claim keeps its window as `inflight` until `finish`, and a window whose task was
    lost (dead worker, failed publish) goes stale after `_STALE_AFTER`, so the next
    notification adopts it; the cooldown key holds Google's `Retry-After` past the last retry.
    Upstream's per-notification fetch exhausts the quota for frequent data such as CGM
    readings. Candidate for upstreaming.
32. **Threads worker memory (FRO-6833).** Preserve the `worker_ready` connection in
    `backend/app/integrations/celery/core.py`, `memory_watchdog.py`, its `app/config.py`
    settings and worker-only limits in `buildspec.yml`. Losing the drain and hard exit
    leaves the shared threads process exposed to OOM kills because Celery's child
    recycling requires prefork. Candidate for upstreaming. Also keep the worker's
    `WORKER_STOP_TIMEOUT=120` in `buildspec.yml`: without it ECS kills the worker 30
    seconds after telling it to stop, and running tasks without `acks_late` are lost.
33. **Read-only MCP providers.** Preserve `orion_sleep`, `eight_sleep` and `coros` under
    rule 9, including `services/providers/mcp_common/`, the callback issuer check,
    `scripts/register_mcp_oauth_client.py` and optional buildspec secrets. COROS also
    needs its separate OAuth resource host and read guard because its scope grants
    writes. Keep COROS recording-device and single-bound-watch parsing in `coros/devices.py`,
    per-reading matching in `coros_sources.reconcile_samples` and event reassignment in
    `EventRecordRepository._refresh_from` to preserve model credit without duplicating totals.
    Group COROS sleep by wake date and intensity by minute across models so a watch
    change cannot hide naps or qualifying minutes in daily summaries.
    Keep frozen daily metrics out of replay upserts in `coros_sources.py`. Count
    each COROS instant once across the user's sources in `SeriesRollupRepository`
    and the sleep and workout fallbacks in `event_record_repository.py` and
    `event_record_service.py` so partial replays cannot shrink session averages.
    All three need
    resource-bound PKCE and the Streamable HTTP handshake. Preserve the read allowlists
    through adoption because Orion grants device control with sleep access. Dropping the
    shared code would break all three syncs. Candidate for upstreaming.
    Backend Engineer (FRO-9655) — Preserve COROS-only `PURGE_ON_REVOKE` in
    `user_connection_service.py`, hourly `sweep_revoked_task.py` and the
    `invalid_grant` check in `mcp_common/oauth.py`. Term 9.5 requires deletion
    within 24 hours. A client credential error must never trigger deletion.
    Backend Engineer (FRO-9655) — Keep the nullable `user_connection.oauth_client_id`
    migration and the locked check in `base_oauth.py`. A replacement registration
    can return `invalid_grant` for a still-authorized user's token.

34. **Provider priority reads.** Keep ProviderPriorityResponse able to return
    ranks above 100. Seeding appends new providers after the configured maximum,
    so applying the manual input cap on reads can break the priority list on
    upgrade. Candidate for upstreaming.
35. **SDK refresh response recovery.** (Backend Engineer, FRO-7503; decided by Ryan on FRO-7360/FRO-7503)
    Keep the optional `Idempotency-Key` on `POST /api/v1/token/refresh` in
    `token.py`. The SDK saves at least 128 random bits (22–128 characters matching
    `[A-Za-z0-9_-]`) in Keychain before sending, reuses the key only for that token
    and discards it after saving the new pair. In `refresh_token_service.py`, preserve
    the atomic `rotated_to_id` link and SHA-256 `rotation_key_hash` on the parent.
    Missing or malformed keys leave the hash null. Only a matching key can recover
    the same user's still-live direct SDK child and a fresh access token. Otherwise
    iOS suspension can strand a device after rotation, or a stolen spent token alone
    could recover a live one. Never log the key or hash. Set
    `SDK_REFRESH_TOKEN_REUSE_GRACE_SECONDS=0` to disable retries (default 21600 = 6 h).
    The window is 6 h because iOS retries after suspension on the next background
    wake or foreground launch (tens of minutes to hours), so do not shorten it
    below observed gaps or make it unbounded (an abandoned chain would stay
    redeemable forever). (Backend Engineer, FRO-7633; approved by Ryan on FRO-7633)
    Candidate for upstreaming.

36. **Refresh diagnostics.** Preserve `RefreshTokenService`'s `refresh_token_rejected`
    warnings and `sdk_token_minted` initial issuance logs in
    `backend/app/services/refresh_token_service.py`. Losing these events prevents
    on-call from distinguishing rejection reasons and correlating them with
    fresh SDK sign-ins. Successful retries emit neither event.
    Keep credentials out of both. Candidate for upstreaming.
37. **Sample-day reads (Backend Engineer, FRO-7657).** Keep `day_rows_or_samples` and `_SAMPLE_DAYS` in `backend/app/repositories/series_aggregate_repository.py` bounded to missing local-day runs per source and series. Rescanning rolled-up heart rate can exceed the 15 s statement timeout. Candidate for upstreaming.
38. **Failed pulls and Withings access (FRO-8056).** In `sync_vendor_data_task.py`,
    keep `sync_vendor_data`'s final-status check before advancing any live cursor,
    including linked profiles. Otherwise repeated failures age missing data out of
    the lookback. Preserve `WithingsAccessDeniedError` for 277 in Withings
    `handlers/rpc_client.py` and the run-scoped `denied_access_var` check in
    `data_247.py` so an app-wide denial fails remaining types without repeated
    calls or revoking valid grants. Candidate for upstreaming.
39. **Withings+ required (FRO-8236).** Preserve `UserConnection.sync_issue`,
    `UserConnectionRead`, and `UserConnectionRepository.set_sync_issue` across
    Withings pulls, webhook fetches and OAuth reconnects. Without these, status
    277 leaves an active connection with no durable explanation when live runs
    are ephemeral. Candidate for upstreaming.
40. Upstream anonymous telemetry is off in our deployment (TELEMETRY_ENABLED=false in buildspec SHARED_ENVIRONMENT): it sends usage data to openwearables.io and its exact series_sample count exceeds our statement_timeout (Backend Engineer, FRO-8646).
55. **An Oura night is stored whole (FRO-12124).** Oura can re-send a night under new ids or
    cut at other times, and a stored night holds several sessions, so no single session shows
    which stored time it replaces. Keep `sleep_nights.py` in the Oura provider, the two days
    on each side, the stored sleeps and `allow_partial=False` in Oura's `get_sleep_nights`, its
    call for `sleep` in the Oura webhook handler, and `replace_nights` in `event_record_service.py`:
    every save builds the night from all its sessions and replaces the stored rows it shares time
    or a session id with, and nights that share a stored row are saved in one transaction.
    Keep `sleep_lock` around the fetch and the save, in the webhook handler and in `_sync_sleep`:
    a list fetched earlier must not be stored over a later one. Both call what it yields right
    before the save, which fails if the fetch outlasted the lock. Its error is a `LockBusyError`,
    which the webhook task retries after the error's own delay, for longer than one holder can keep
    the lock. redis' `LockError` is a `ValueError`, which the task does not retry. Without
    this every sync appends the stages again. Only for a provider that is the one writer of its
    sleep. Candidate for upstreaming.
41. **Fork sample ownership (FRO-9130).** Keep `SampleOwner` in
    `backend/app/models/sample_owner.py`, its registration and migration
    `f09130aa1201`. Its composite FK follows sample rekeys and cascades all
    deletes. Even unlinked samples incur FK trigger work, so deleting a large
    source inside a request exceeds the 15 s statement timeout, rolls back and
    starts over on every retry (FRO-11006). A deletion therefore only detaches:
    `DataSourceRepository.detach_sources`, called by
    `delete_user_provider_data` and `UserService.delete`, sets
    `data_source.user_id` to NULL in one short transaction, bounded by
    `deletion_lock_timeout` (a retryable 503). NULL means "its owner asked for
    deletion, purge pending" and nothing else (migration `f11006aa1225`; its
    downgrade refuses while such rows exist). The Celery task
    `purge_detached_sources` (`repositories/detached_sources.py`,
    `services/detached_source_purge.py`) then erases the rows, one small
    committed batch per transaction; beat runs it every 10 minutes in case the
    enqueue was lost. Taking upstream's cascading `DELETE` in either path
    brings the timeout back, and its NOT NULL `user_id` breaks the detach.
    Code that loads a source by id or walks all sources must skip a NULL owner
    (`DataSourceRepository.attached_sources`): otherwise webhooks, coverage, scores or rollups run
    for no user, and the coverage backfill fails on its primary key. Never
    reattach a detached source: a reconnect starts a new one, which is what
    keeps its data out of the purge. Keep `TimeSeriesSampleCreate.owner_id` in
    `schemas/model_crud/activities/data_point_series.py`, the single and
    staged writes in `repositories/data_point_series_repository.py`
    (`create`, `try_commit`, `bulk_create`, `_StagingRow`, `_staging_rows`,
    `_insert_data_points`) and `write_staged_owners` in
    `repositories/sample_owners.py` in the sample transaction. Preserve
    `SleepData._save` in `services/providers/mcp_common/sleep.py` for
    eight_sleep, orion_sleep and coros (event record IDs), and `_sample`
    and `_delete_stale` in `services/providers/throne/data_247.py` (vendor IDs).
    Losing links leaves stale epochs, scores and rollups or deletes another
    session's data on overlap after upstream #2190.
    Lock sample and link in sample key order to recheck reassignment after
    a wait. Runtime code no longer reads or writes `series_sample.external_id`.
    Keep the frozen helper for fresh installs through `f09153aa1201`. Never
    rerun `copy_legacy_owners`. The upstream sync of #2190 (FRO-11911) drops
    the column (`67de921ac7cd`, merged by `f11911aa1228`), so the oldest
    version we can roll back to is #93 (`84dbe39`): older code still reads or
    writes `external_id` and fails without the column. Remove runtime links
    only when all four providers have equivalent upstream attribution or no
    longer need it.
    Keep `uq_data_source_user_short_id` a partial unique index (`WHERE user_id IS NOT NULL`)
    on every sync, in `models/data_source.py` and the database (`f11911bb1228`). Upstream's
    is a plain unique constraint (`0b1e044e76aa`). With any plain unique index on `user_id`,
    a detach waits for running sample inserts and ends in a 503. A later upstream migration
    that drops or changes this constraint by name fails on our index and needs adapting:
    restore the constraint first or drop the index instead, in a fork revision before it.
42. **Svix outage retries (Backend Engineer, FRO-9161).** Keep `send` in
    `backend/app/services/outgoing_webhooks/svix.py` propagating transport failures.
    Upstream drops events during Svix restarts. Preserve `emit_webhook_event` and
    `EMIT_RETRY_DELAYS_SECONDS` in `backend/app/integrations/celery/tasks/emit_webhook_event_task.py`
    so retries reuse the queued event ID across developers and mixed failures.
    Keep `_WEBHOOK_PAYLOAD_DELETION_COUNTDOWN_SECONDS` in `backend/app/services/outgoing_webhooks/events.py`
    longer than the retry window so late deliveries cannot repopulate purged health
    data during normal retries. Candidate for upstreaming.
    Keep `delete_user_message_payloads` on `_payload_deletion_client` (FRO-12108): 180 s per
    request and no SDK retries. Finding a user's messages can scan Svix's whole message
    table, so the SDK's 15 s default fails the purge, and its instant retries start more
    scans while the first still runs. The Celery task does the retrying.
50. **Overlapping sleep counts once (FRO-11978).** On upstream sync, keep both halves:
    - Writes: `EventRecordRepository.replace_overlapping_sleep`, called through
      `event_record_service` by Garmin's `process_items_batch` and `save_sleep_data` before
      they store, with `backend/app/utils/sleep_overlap.py`. Garmin's sleep `summaryId` holds
      the start time and the seconds asleep, so every revision of a night arrives under a new
      id and cannot be recognised by it. Without this each revision becomes another row.
      Sleeps of one user and provider overlapping by any amount are one sleep; touching ends
      are not an overlap, and naps are only compared with naps. `AUTO_TENTATIVE` ranks below
      any other `*_TENTATIVE`, which ranks below everything else, no state included. Keep the
      order: per-user advisory lock, read the stored copies of every delivery, drop the
      deliveries a stored sleep of higher rank blocks, and only then choose one winner per
      sleep. A winner replaces its copies even when shorter, in `_take_place`: id, window,
      state, extra copies and old scores change in one savepoint or not at all. A nap never
      removes a score. The delivery's own state is always stored, null included. Do not use
      this for other providers: several writers can share their source, so it could delete
      real data.
    - Reads: `_overlapping_sleep` and its callers `get_sleep_summaries` and
      `daily_sleep_totals`, and the overlap block in `_create_or_merge_sleep_inner`. Longest
      asleep first, each session counts for the part of its window not yet covered. This also
      reads duplicates stored earlier correctly. Groups without overlap keep the SQL sums.
      `_summary_group` keeps the COROS grouping out of the helper.
    Candidate for upstreaming, apart from the COROS lines.
43. **Intensity-minute reads (Backend Engineer, FRO-9520).** Keep `get_daily_intensity_minutes` in `backend/app/repositories/data_point_series_repository.py` running one statement per bounded slice of local days. One statement over a whole page of raw heart rate can exceed the 15 s statement timeout. Keep the partial covering index `ix_series_sample_heart_rate_covering` for index-only scans and the literal heart-rate type in `_intensity_minutes_slice` so generic plans can prove the index predicate. Candidate for upstreaming.
57. **Workout humidity scale (FRO-12452).** Keep `normalize_weather_humidity` in
    `backend/app/constants/series_types/sdk/workout_statistics.py` and its call in
    `_extract_metrics_from_workout_stats`. The iOS SDK sends workout humidity 100 times too
    high (66% as 6600), and upstream stores it as sent. Values from 0 to 100 are kept, so an
    SDK that sends the plain percentage needs no change here. Candidate for upstreaming.
44. **COROS summary isolation (Backend Engineer, FRO-9708).**
    <!-- fork-provider: coros -->
    Keep `UNSHARED_PROVIDERS` in `backend/app/repositories/unshared_sources.py`
    applied after ranking in `SummariesService._filter_by_priority`, in the other-device
    arm of `event_record_repository._NIGHT_FROM_SAMPLES`, and in active and intensity
    minute grouping and lookups even when device labels match. Ren attributes and
    erases values by the named provider. Sharing across the COROS boundary in either
    direction can retain disconnected data or erase another provider's readings.
    <!-- end fork-provider: coros -->
52. **Provider token encryption and rollback (FRO-11911).** Upstream #2062 encrypts
    `user_connection.access_token` and `refresh_token` and `provider_settings.webhook_secret`
    with a key derived from `SECRET_KEY`, starting 7 days after migration `7045b6620672` ran
    (`backend/app/utils/token_encryption.py`). From then on, a rollback to an image older than
    this sync must first run the migration downgrade with the same `SECRET_KEY`. Otherwise the
    older code sends ciphertext to the providers, they reject it and the connections are
    revoked. Use `buildspec.migrate.yml` with the target `bc7919069555@67de921ac7cd`:
    `f11911aa1228` leaves the tokens encrypted, and so does `-1`, which undoes only the newest
    migration or fails on a merge revision. The downgrade also drops `series_aggregate_repair`,
    the only copies that can undo the daily total repair (rule 51): to undo it, run its `--restore`
    before the containers stop. Stop every container before this downgrade, also in the first 7
    days: it drops the short id columns, which the code being rolled back still queries.
    Keep that job loading `SECRET_KEY`, or it cannot decrypt them. A changed `SECRET_KEY` needs
    `backend/scripts/change_secret_key.py`. Never compare these columns with a value in SQL or
    write them in raw SQL, because every write gives a different ciphertext: load them through
    the model and compare in Python, as rules 28, 30 and 33 do. `TokenDecryptionError` must
    never revoke a connection. Throne's own ciphertext (rule 28) is encrypted a second time.
    Its `decrypt_token` in `services/providers/throne/api_key.py` is not the function of the
    same name in `token_encryption.py`.
53. **Short id rewrite never waits for a sample (FRO-11911).** On every sync, keep
    `FOR UPDATE NOWAIT` in `_FILL` (`backend/app/repositories/series_short_id_repository.py`);
    upstream has `FOR UPDATE`. A sync can lock stored samples in several rounds before it
    commits, a later round with earlier keys: a Garmin push with several sample types, or an
    SDK batch with `replaceRanges`. A rewrite waiting for those samples deadlocks with it.
    PostgreSQL may then cancel the sync, whose samples are lost because neither is retried.
    With `NOWAIT` a busy batch fails at once and `rewrite_series_short_ids` tries it again,
    then parks the source and finishes it later. Upstream #2254, not merged yet, adds a
    statement of the same shape (`_FILL_EMPTY` in `series_short_key_repository.py`): give it
    `NOWAIT` too when taking it. A sample updated between the statement's
    snapshot and its lock is locked but not filled, so `fill_batch` compares both counts and
    runs the statement once more; keep that, or the sample stays without short ids for good.
    `tests/tasks/test_rewrite_short_ids_locks.py` covers this.
47. **Rollup retries (FRO-10920).** Keep failed rollup days held for a later run in
    `backend/app/integrations/rollup_queue.py` (`HELD_DAYS_KEY`, `FAILED_ATTEMPTS_KEY`,
    `RETRY_WAITS_SECONDS`, `hold_failed_days`, `queue_due_days` and the held-day handling in
    `_FINISH`, `_queue_members`, `mark_dirty_days` and `clear_dirty_days`) and in
    `ArchivalService._roll_up_batch`, with `_lost_connection`. Upstream drops the days of a
    source that fails beside a good one, so their day rows stay out of date until the next
    write, and requeues a batch where every source fails without a limit. Held days stay out
    of `has_dirty_days()`, or the task that restarts itself uses up every attempt at once.
    A day dropped after its last attempt stays in `SOURCE_DAYS_KEY`, so reads count it from
    its samples instead of trusting its old row. As such days can stay for good, keep
    `SeriesAggregateRepository.stale_edge_day` in `_period_timeseries`: a day that holds none
    of the requested series must not be a page edge, or paging stops at it with no cursor.
    Candidate for upstreaming.
54. **Webhook event types (FRO-12039).** Keep `OUTGOING_WEBHOOK_EVENT_TYPES` in
    `buildspec.yml`'s `SHARED_ENVIRONMENT`, and the `is_event_type_allowed` check in
    `_dispatch` (`backend/app/services/outgoing_webhooks/events.py`). Every core and
    extension event goes through `_dispatch`; a new emitter must too. Add a type to the
    list before a receiver needs it. The check is a candidate for upstreaming.
49. **Garmin export import route (FRO-11976).** Keep `POST /api/v1/providers/garmin/import`
    (`import_garmin_export` in `backend/app/api/routes/v1/garmin_import.py`, included in
    `v1/__init__.py`). It lets a server with an API key queue a user's own Garmin export
    through `GarminWebhookHandler.dispatch`, because the webhook needs a callback token that
    only Garmin should hold. Keep `EXPORT_IMPORT_TYPES` in `providers/garmin/webhook_handler.py`
    written out and closed to lifecycle events (`deregistrations`, `userPermissionsChange`) and
    `activityFiles`: otherwise an API key could revoke connections or make the worker download
    from a submitted URL. Keep `/webhooks` out of the path, as load balancers may publish those
    paths. Keep `IMPORT_MARKER_KEY`, set only by `dispatch(is_import=True)`, making
    `process_payload` skip backfill marking, chaining and `last_synced_at`: otherwise an old
    record hides data Garmin still has to send. Candidate for upstreaming.
56. **Garmin partial saves (FRO-12233).** Keep the commit per type and user in
    `process_wellness_items`, with its `SELECT 1` before the commit, and `_Unsaved` in
    `providers/garmin/webhook_handler.py`. Keep `UnsavedDeliveryError` in
    `backend/app/utils/exceptions.py` and its handling in `process_webhook_push`, which
    retries only the part of a delivery that was not stored. Keep `RETRY_PROFILES_KEY`,
    which limits that retry to the profiles that failed. An `activityFiles` entry waits only
    for the profiles whose workout has no details row yet and will be retried: the laps go on
    that row, and holding more loses laps when the retries run out.
    Upstream commits once at the end: one database error then rolls back the types saved
    before it, reports them as saved and marks them done in the backfill, and Garmin has no
    pull sync to fetch them again.
    PostgreSQL turns COMMIT on an aborted transaction into a rollback without an error, so
    the `SELECT 1` is what makes it fail. Queue what must wait for the commit with
    `run_after_commit` (`backend/app/utils/after_commit.py`), not a one-time `after_commit`
    listener: that one survives a rollback and announces rows that were never stored.
    Keep a stored epoch slot in Redis until it expires (`_merge_pushed_epochs` in
    `providers/garmin/data_247.py`), each epoch with the time it was received
    (`EPOCH_RECEIVED_AT`; a retry keeps its first one in `RETRY_RECEIVED_AT_KEY`). Upstream
    drops a full slot, so a retry or a part sent again would replace the full sum with its
    own part. Keep comparing the active times with `durationInSeconds`, not 900: a slot
    synced midway is shorter and still replaces the older one.
    Candidate for upstreaming.
45. **Log privacy (Ryan, FRO-29, 2026-12-23).** Keep health values, raw payloads and secrets out of logs; keep ids, counts, codes and our own error text.
    Design (Backend Engineer, FRO-10218). Preserve `hide_parameters=True` on both engines
    in `backend/app/database.py` and `backend/migrations/env.py`. Keep `describe_error`,
    `render_exception`, `safe_fields`, the warning hook and final scrubber in
    `backend/app/utils/logging_setup.py` across API, access, Celery, Sentry and OTel.
    Review upstream changes for rejected values in exceptions, validator messages,
    provider bodies, URLs, task arguments and results. Preserve the production guard
    against raw payload logging and `test_log_privacy.py`. Upstream defaults can
    print whole uploads and rejected database rows. Candidate for upstreaming.
46. **Moved sample days (Backend Engineer, FRO-10924).** A re-sent sample whose new
    `zone_offset` changes its local day must also refresh the day it left. In
    `backend/app/repositories/data_point_series_repository.py`, keep `_MOVING_SOURCES`,
    `_LOCK_MOVING_DAYS` and `_lock_moving_samples` between the COPY and the merge in
    `_insert_data_points`, and the queueing and `delete_emptied_day_aggregates` call in
    `bulk_create`. Upstream queues only the incoming day, so both days count the sample.
    Keep the writer lock before the merge: the rollup could otherwise write back a removed
    row. When a sample moves, lock every stored sample of the batch in the merge's key
    order, not only the moving ones: a partial lock deadlocks with an upload re-sending the
    same samples. `AS MATERIALIZED` keeps the filter on moves out of that locking read.
    Keep `OFFSET 0` and `FOR UPDATE` inside the `LATERAL`, so a large history import
    probes the unique index per staged key. Keep the retention guard in the repository
    method, source marks before the global cutoff, because importers call it without
    `TimeSeriesService`. Candidate for upstreaming.
51. **Daily total repair (FRO-10924).** A one-off that corrects the day rows samples left before rule 46.
    Keep `SeriesAggregateRepair`, migration `f10924aa1228`, `series_aggregate_repair` in `_CHILD_TABLES`
    (`repositories/detached_sources.py`), `SeriesRollupRepository.recalculate_days`,
    `repositories/series_aggregate_repair_repository.py`, `services/series_aggregate_repair.py`, the task, its
    beat entry and `app.sh` step, and `scripts/data_migrations/repair_series_aggregates.py`. Upstream has none
    of it. The table holds whole day rows, so health values: never show it in a route, schema, admin page or
    log, and never drop it from `_CHILD_TABLES`, or a deleted person's values stay. Keep
    `recalculate_days` apart from `roll_up`, which also rewrites sleep and workout rows the repair keeps no
    copy of. Keep the second find under the locks and the check for moved samples: without them the repair
    deletes rows nothing can replace. Keep `_keeps_other_days`: neighbouring days whose offsets are 24 hours
    apart share a key, so correcting one could replace the other's row for good; such a day stays as it is
    ("blocked"). Keep emptied rows in one attempt with the days their samples moved to (`moved_to`, `_groups`),
    and keep the row if such a day is closed to the repair (`_open_days`): deleted alone, their samples would be in
    no total. Keep ranges short and the retry a day at a time after a statement timeout, or busy sources
    fail and the pass repeats forever. Keep `_queue_merge` before the commit, and `_keep_rollup_lock`
    between slow steps and after the last one: else a merged total can stay wrong, or a rollup can write the same
    days at once. A downgrade below `f10924aa1228`, the one in rule 52 too, drops the copies: run `--restore` first
    if the repair has to be undone. Remove the task, script, beat entry and startup step after about 2027-05-01,
    once the marker is set and the copies are past their 30 days; the table then goes with a new migration.
48. **Sleep minute rounding (FRO-11760).** Convert sleep durations from seconds with
    `sleep_seconds_to_minutes` in `backend/app/utils/conversion.py`: it sums first, then
    rounds once, half up. Upstream floors them with `seconds_to_minutes` or `// 60`, which
    reports a night up to a minute short. Keep ours through merges, also for providers
    upstream adds. Activity minutes still floor. Candidate for upstreaming.
59. **Wearable silence and Apple device totals (Backend Engineer, FRO-12737).**
    Preserve the two read-only routes in `backend/app/api/routes/v1/summaries.py`
    and models in `schemas/responses/activity/summaries.py`. Keep
    `signal_gaps_service.py` and `signal_gaps_repository.py` measuring elapsed
    UTC silence over heart rate and MET per source. Prefer observed source offsets, then
    the user’s other sources, leaving unobserved zones unknown. For travel
    keep the first local 08:00, last 22:00 and post-change offset for skipped
    boundaries. Check
    the seven days before each local day and settle at a reading at or after
    local 22:00 or 24 hours after the next midnight. Otherwise late syncs and
    retention can look like missing wear. Keep `apple_device_totals_service.py`
    and `apple_device_totals_repository.py` summing only Apple-written steps
    and walking/running distance from `series_sample`
    per device. Use same-day Oura offsets for missing offsets and suppress
    that series on every possible date within ±14 h if placement fails.
    Never return partial totals. Merging devices or reading rollups hides the
    underlying contributions. Keep `oura_non_wear_time` (950, seconds, SUM)
    and `oura_low_battery_alert` (951, count, MAX) in `schemas/enums/series_types.py`
    and `aggregation_method.py`, the optional flag in `schemas/providers/oura/imports.py`
    and day and sleep mappings in `services/providers/oura/coverage.py` and
    `data_247.py`. A missing alert must stay distinct from false.
    Both reports are candidates for upstreaming.
