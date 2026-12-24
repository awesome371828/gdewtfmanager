# Operations: backups, restore verification, and reliability checks

## PostgreSQL backups (Relax Dev)

The bot cannot create a backup of the managed PostgreSQL service unless the host
provides a scheduled job/container with PostgreSQL client tools and the same
DATABASE_URL. Keep backups outside the database service and outside the bot
container's ephemeral filesystem.

Run `scripts/backup_postgres.sh` from a scheduled Relax Dev task or an external
trusted backup runner. Set DATABASE_URL, BACKUP_DIR on persistent storage, and
BACKUP_KEEP_DAYS. Schedule daily (for example, 02:30 UTC) using the host's
scheduler; GitHub Actions are intentionally not used.

The script writes a custom-format pg_dump archive, verifies its archive index
with pg_restore --list, atomically renames the completed file, and prunes old
archives. This is an archive-integrity check, not proof of a successful restore.

## Restore drill

Provision a separate, disposable, empty PostgreSQL database. Set
BACKUP_FILE and RESTORE_TEST_DATABASE_URL and run
`scripts/verify_restore.sh`. The script destructively restores into that
database and verifies a SQL query. Never set RESTORE_TEST_DATABASE_URL to the
production DATABASE_URL. Repeat this drill periodically and retain its logs.

## Tests

- Build gate: `python -m unittest discover -s tests -v`
- Local API concurrency smoke test: `python -m unittest discover -s tests -p 'test_api_load.py' -v`
- PostgreSQL integration test: set TEST_DATABASE_URL to a disposable database,
  then run `python -m unittest discover -s tests -p 'test_postgres_integration.py' -v`.

The API load test targets a local stub only; it does not issue live moderation
commands. The PostgreSQL test is skipped unless an isolated test DSN is set.

## Delivery semantics and ambiguous GDE.WTF writes

Telegram update IDs are claimed in public.bot_telegram_updates before handler
execution. Completed and interrupted updates are not replayed blindly. The
reliability migration is a startup prerequisite: the bot does not begin polling
if the persistent deduplication table cannot be created or checked.

Every GDE.WTF POST is first claimed in public.bot_gdewtf_operation_journal with
a stable Telegram chat/message/action key. Confirmed responses are recorded as
succeeded/failed. Timeouts, connection loss, server errors, and process
interruption are recorded as uncertain. The journal is an audit/idempotency
guard on the bot side, not a remote idempotency guarantee. GDE.WTF's documented
API does not expose a confirmed idempotency-key parameter. An uncertain write
must be reconciled against an authoritative remote read before any
operator-approved retry. Do not auto-replay warn/ban/unban/remove requests.

## Upstream API timeouts and recovery

The bot cannot repair an unresponsive `https://map.gde.wtf/api/ext` server.
Moderator auditing allows up to 10 seconds for a fresh `/mods` response by default,
configurable with `GDEWTF_MODS_AUDIT_TIMEOUT` (bounded to 3–20 seconds). The earlier
3-second deadline could reject a healthy but slow upstream. Auditing still stops
safely rather than using stale data.
The `/mod`, `/mods`, `/cities`, and other API operations have separate circuit
breakers, so a failed directory read does not block unrelated API operations.
The optional public city-directory fallback is bounded to four seconds and runs
in a background refresh task. Local city snapshots may be used for display,
but cannot substitute for fresh API moderator authorization or reconciliation.

If all endpoints fail, check upstream hosting, gateway/proxy timeouts, outbound
DNS/TLS connectivity from the bot host, and API server logs. Confirm that the
API key is configured; do not log the key. After deploying, try `!ping`, then
`!города` and `!модеры`, and review the endpoint latency metrics.

## Moderator audit and Telegram rate limits

The moderator cross-check sends bounded getChatMember queries (1.5 s each)
with limited concurrency. Each of its two phases (known users and panel-only
users) has a 4-second wall-clock budget. Any unfinished or failed lookup is
reported as **unverified**, never as a confirmed absent participant. Telegram
cannot enumerate the entire member roster, so the audit is necessarily partial.
Avoid rerunning the audit rapidly, especially in large groups.

Mutating API calls have an independent circuit breaker from read-only endpoints.
A timed-out POST is still an **uncertain** operation: never automatically retry
until an authoritative status check confirms the previous mutation's outcome.

The `!ping` command probes Telegram Bot API and GDE.WTF `/ping` concurrently,
using a 1.5-second Telegram deadline and 2-second external API deadline. It
reports each result independently, so a failed upstream cannot mask a healthy
Telegram connection. A network RTT of zero is not achievable.

## Diagnose GDE.WTF connectivity from the bot host

Run `python scripts/diagnose_api.py --timeout 8` inside the deployed bot
container/host, using its already-configured GDEWTF_API_BASE and
GDEWTF_API_KEY environment variables. The command performs a DNS lookup and
one read-only HTTPS GET /ping; reports status/latency without printing credentials.
A nonzero exit means the ping could not be confirmed. HTTP 401/403 suggests
invalid or missing credentials; DNS failure suggests host name resolution; a
timeout suggests upstream/network/proxy delay. It never issues moderation POSTs.
If /ping works but /mods times out, examine the upstream /mods route, database
query and reverse proxy on the API server: bot-side timeouts cannot fix them.

## Latency profiling

The bot logs slow Telegram updates, Telegram Bot API calls, GDE.WTF HTTP calls,
and PostgreSQL query spans. Compare p50/p95/max under representative real
traffic; do not use synthetic local timings as a production SLA.
