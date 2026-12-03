# Auto-Accept-Bot

A Telegram user-account worker for moderating join requests across a set of chats. One shared policy covers explicit chat IDs and the explicitly included or pinned chats in any configured Telegram folder. An allowlisted user or a current member of a reference group qualifies for approval. Other requests stay pending and are reconsidered on later scans.

## Run the checks

Use Python 3.13, Helm and a container engine. The tests use simulated accounts and never contact Telegram.

```sh
make setup test
make lint-chart
make image                  # CONTAINER=docker also works
```

The workflow on `main` tests the runtime image and publishes `ghcr.io/<owner>/auto-accept-bot:sha-<full-commit>` for linux/amd64. Set the chart’s image repository, tag and digest to the published artifact. The default image name supports local development.

## Bootstrap a session

Choose a private Kubernetes namespace. Each active replica needs a distinct authorization of the **same Telegram user account**. A copy of an existing session is the same authorization. Stop the old worker before using an imported session. Keep the same release and namespace for this account so all replicas use the same budget.

```sh
make setup
make bootstrap-secret SECRET_DIR=local/first
# To import a stopped SQLite session instead of logging in:
make import-secret LEGACY_SESSION=/private/path/account.session SECRET_DIR=local/first
```

Choose one of the two bootstrap commands per slot. The interactive login prompts locally for the API credentials, login code and 2FA password. Import uses a read-only SQLite backup. Both produce owner-only files. The session grants account access. Store the directory on protected storage and restrict access to cluster Secrets, backups and pod creation in this namespace. The Deployment mounts the session pool so any worker can claim an available slot. [Telethon sessions](https://docs.telethon.dev/en/stable/concepts/sessions.html)

Select the intended kubeconfig before using these deployment commands. Supply the namespace and the existing Secret name from your release values.

```sh
kubectl create namespace auto-accept-bot
make install-secret NAMESPACE=auto-accept-bot TELEGRAM_SECRET=auto-accept-telegram SECRET_DIR=local/first
helm upgrade --install auto-accept charts/auto-accept-bot \
  -n auto-accept-bot -f /private/path/values.yaml
kubectl -n auto-accept-bot logs deployment/auto-accept-worker
```

Start with one replica in dry-run. With one session Secret, a single pod owns Telegram and any additional pods wait for failover. A healthy standby reports Ready and logs `worker_standby`. It checks the slot every 15 seconds. A failed owner’s lease can take 90 seconds to expire. Extra independent sessions for the same account can be registered in `sessionSecrets` if multiple Telegram-connected pods are desired. Keep each slot name paired with its own authorization.

## Edit a policy

Set `policy` in the Helm values to a TOML string. The worker reads the projected ConfigMap directory on each cycle. Helm upgrades that only change policy do not restart the pod. Kubernetes propagates projected volume changes asynchronously. Before each Telegram write the worker also checks the current ConfigMap in the API, the shared policy generation and its leases. An already-sent request can still finish. [Kubernetes ConfigMaps](https://kubernetes.io/docs/concepts/configuration/configmap/)

```toml
[worker]
dry_run = true
scan_concurrency = 1
scan_seconds = 300
scan_max_seconds = 600
policy_refresh_seconds = 300
policy_ttl_seconds = 600
reference_roster_ttl_seconds = 900
reference_roster_retry_seconds = 300
read_spacing_seconds = 1
write_spacing_seconds = 2
uncertain_write_cooldown_seconds = 300
reads_per_minute = 60
writes_per_hour = 200
receipt_chat = -1000000000003

[policy]
folders = ["Admissions", 7]
chats = [-1000000000001]
references = [-1000000000002]

[policy.whitelist]
ids = [12345]
messages = ["https://t.me/c/24680/3"]

[policy.blacklist]
ids = []
messages = [{ chat_id = -1000000000003, message_id = 5 }]
```

Folder numbers select Telegram folder IDs. Strings select exact titles. Overlapping targets are deduplicated. Each list merges all inline IDs and configured messages. Message links can also use a public username. Use a private control chat and stable numeric message references for moderation policy. Put one positive numeric user ID on each line. Blank lines, comment lines starting with `#`, and the legacy sentinel `1` are ignored. A typo, ambiguous folder, unavailable list message or empty target set pauses moderation. Readiness recovers after a successful refresh. The worker refreshes Telegram list messages and folders every `policy_refresh_seconds` (default 300). A snapshot expires `policy_ttl_seconds` after the refresh started (default 600). Refresh failures pause moderation immediately. The TTL must exceed the refresh interval. Changes to the policy ConfigMap invalidate the previous generation.

For each reference group, a worker loads the whole member list on the first request that needs it. All applicants and target chats on that pod share the same in-memory set of numeric IDs. A roster expires `reference_roster_ttl_seconds` after its first read (default 900). Joins and departures are reflected on the next refresh, so someone who has left may qualify until expiry. Policy edits, changed folder or list contents, and recovery from a blocked policy refresh invalidate the cache. The worker checks the roster expiry again immediately before dispatching an approval.

Basic groups return one member list. For supergroups and channels the worker checks participant visibility and Telegram’s total, then reads pages of up to 200 members under the shared account budget. If Telegram hides a list, returns duplicates or supplies only part of the reported total, the worker discards the result. It retries on demand after `reference_roster_retry_seconds` (default 300). The whitelist and other complete rosters continue to qualify users. Requests with insufficient evidence stay pending. Account-wide flood waits and restrictions still pause all workers. Removal checks always read current membership from Telegram. The legacy per-user cache settings are accepted on upgrade and have no effect on roster lifetimes.

Each chat starts with a `scan_seconds` delay after a completed check. Consecutive checks with no actionable work double the delay up to `scan_max_seconds`. Activity resets it to the base interval. A new policy generation resets the schedule. Set both values equal for a fixed interval. Telegram list and folder refreshes use their own timer.

The blacklist is a **one-shot removal queue**. A pending entry prevents approval across all targets, including for otherwise eligible users. The worker checks each current target, records success or confirmed absence and posts a completion receipt in the configured control chat. In supergroups and channels it uses a two-minute expiring removal, with a three-minute buffer before acknowledging. A missing access hash or insufficient permissions keeps the job pending. Workers use folder peers and Telegram’s entity cache first, then page visible dialogs only as far as a configured chat lookup requires. They do not enumerate group rosters to discover unknown IDs.

After acknowledgment the user may qualify for future requests even if the ID remains in the source. To queue that user again, remove the ID from **all** blacklist sources, let a successful live refresh observe the removal, then add it back. Operators retain ownership of the list messages. Receipt retries reuse the original Telegram random ID. The shared state ConfigMap records queue progress across pod restarts.

## Account limits and recovery

Every replica shares a single in-flight application RPC reservation, including startup RPCs, pagination and membership reads. The chart sets a 1-second minimum between reads, a 2-second minimum between writes, 60 reads per rolling minute and 200 writes per rolling hour. There is no hourly read limit. Each interval is measured after the preceding response of the same kind. Network and coordination latency can increase the observed interval. Approvals, removals and receipts each consume one write. Both gaps and both rolling limits are live worker settings. With `write_spacing_seconds = 0`, writes remain serialized and the hourly limit still applies. Set `read_spacing_seconds = 0` to send the next read as soon as the previous RPC has finished and the rolling read budget allows it. Older policies containing only `rpc_spacing_seconds` retain a shared gap between all calls. Dry-run performs real, paced reads and logs intended actions with numeric chat and user IDs. Set `dry_run = false` through the live policy to enable writes.

A timed flood response sets a persistent, account-wide cooldown through the server wait plus 60 seconds. An anti-spam or account restriction sets a manual hold. For a manual hold, inspect the account in an official Telegram client, resolve the restriction and review the intended actions. Set `worker.resume_token` to the exact token in the `account_pause` event to resume. After a pod crash the next worker automatically releases an unfinished read reservation after 90 seconds. An unfinished write also recovers automatically. Reads continue and the deployment defers further writes for `uncertain_write_cooldown_seconds` (default 300) from the uncertain attempt. Editing the setting recalculates an active cooldown, including a deadline recorded by an older worker. On the next scan the worker fetches pending join requests again. Deferral logs give the cause, earliest retry time in UTC, writes used and hourly limit. Transient Kubernetes budget-update failures are retried with the same reservation token. Previously charged writes keep their place in the rolling budget. Keep a single release for this account. Personal use and other Telegram clients consume capacity outside this worker’s budget. Telegram does not publish a universally safe quota. [Telegram API errors](https://core.telegram.org/api/errors) · [Telethon flood limits](https://docs.telethon.dev/en/stable/concepts/errors.html#avoiding-limits)

## Kubernetes operation

The chart uses 16 chat partitions. Each active pod processes up to `scan_concurrency` different partitions concurrently (1–16, default 1). Edits take effect on the next scheduling pass. Each partition scans its due chats sequentially. Concurrent applicants share each roster refresh. All scans use the same serialized Telegram account budget. Pods claim one session Lease each, then compete for due partitions and a separate policy refresh Lease. Extra replicas share the same Telegram allowance. A pod cancels work when it cannot renew a lease. Shared ConfigMap updates use Kubernetes resource versions to preserve concurrent progress. The queue and budget ConfigMaps are retained across Helm uninstall. Preserve them during upgrades and recovery. Deleting or replacing them discards queue history, rate limits and holds.

The chart runs as UID 10001 with a read-only root filesystem, no Linux capabilities and a memory-backed directory for exec probes. There is no Service. A NetworkPolicy denies ingress. Egress requires DNS, the Kubernetes API and Telegram data centers. The ServiceAccount can get or update only its pre-created, named coordination objects and can read its policy. Protect write access to policy, Lease and state objects and restrict access to logs, which contain moderation IDs. Use `nodeSelector`, `tolerations` and `imagePullSecrets` in environment-specific values.

The first container log event is `worker_starting`, emitted before configuration, cluster or Telegram access. Subsequent events report slot waiting, session acquisition, Telegram authorization and policy loading. Each JSON record includes a human-readable `message`. Membership checks explain presence or absence, the reference chat and user, cache source and remaining TTL. Chat scans log each decision and a completion summary. Successful approvals include the timestamp Telegram provided on the pending request and `request_to_approval_seconds`, measured through the successful response and budget update. Error records include exception chains, safe call sites, protocol codes when available, operation context and recovery information. Credentials, Telegram message bodies, exception locals and request headers are excluded.

Active and standby readiness reflect policy availability and account holds. Standbys validate local settings and credentials and check the shared policy and budget on each 15-second slot check. Liveness tracks the event loop, so Telegram cooldowns do not trigger restart loops. For an immediate operational stop, scale the Deployment to zero. Keep its budget and queue state for the next startup.

At steady idle, each active pod samples two shared ConfigMaps once per 15 seconds and renews one session Lease once per 25 seconds. This amounts to about 10.4 API requests per minute per pod, including 2.4 writes. A Telegram application RPC adds two budget updates and their resource-version reads. Active shards, policy refreshes, moderation progress and conflicts add traffic. The 16 shard Leases are acquired when due work exists. Readiness and liveness probes read a local file.
