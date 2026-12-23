# Point-in-Time Recovery (PITR)

This document describes how WAL archiving, base backups, and point-in-time recovery work for Solana Private Channels's two PostgreSQL databases.

## Architecture

```
┌──────────────────┐       ┌─────────────────────────────┐
│ postgres-primary  │──WAL──▶ primary-wal-archive volume   │
│  (accounts DB)    │       └─────────────────────────────┘
└──────────────────┘
        ▲
        │ pg_basebackup (every 6h)
┌──────────────────┐       ┌─────────────────────────────┐
│ pg-backup-primary │──────▶ primary-basebackups volume    │
└──────────────────┘       └─────────────────────────────┘

┌──────────────────┐       ┌─────────────────────────────┐
│ postgres-indexer   │──WAL──▶ indexer-wal-archive volume   │
│  (indexer DB)     │       └─────────────────────────────┘
└──────────────────┘
        ▲
        │ pg_basebackup (every 6h)
┌──────────────────┐       ┌─────────────────────────────┐
│ pg-backup-indexer  │──────▶ indexer-basebackups volume    │
└──────────────────┘       └─────────────────────────────┘
```

### Volumes

| Volume | Contents |
|---|---|
| `postgres-primary-wal-archive` | Archived WAL segments from accounts DB |
| `postgres-indexer-wal-archive` | Archived WAL segments from indexer DB |
| `postgres-primary-basebackups` | Periodic full base backups (accounts DB) |
| `postgres-indexer-basebackups` | Periodic full base backups (indexer DB) |

### Configuration

| Env Var | Default | Description |
|---|---|---|
| `PG_BACKUP_INTERVAL_HOURS` | 6 | Hours between base backups |
| `PG_BACKUP_RETENTION_COUNT` | 3 | Number of base backups to retain |

Both must be positive integers of at most 4 digits, with no sign and no leading zero. The
sidecar exits at startup, before waiting for Postgres, on any other value. A retention of 0
is refused because it would delete the backup just taken.

After each backup and prune, the sidecar checks that a complete base backup is still on
disk and logs `Retention verified`. If none is left it logs an `ERROR` and skips WAL
pruning, so the archive is not trimmed with no base backup to restore from. It does not
exit, since a restart would only take another full backup. Alert on that `ERROR` line.
`Backup complete: <dir>` is logged only after that check passes and this cycle's backup is
still on disk. If pruning removed it (for example after the host clock jumped back) an `ERROR`
is logged instead. `Backup complete` does not mean WAL was pruned: a `pg_archivecleanup` failure
only warns, and the prune is skipped with no log line when the WAL archive directory is missing
or the oldest backup has no readable `backup_label`. `Base backup written` with no later
`Backup complete` means the cycle did not finish cleanly.

## Restore Procedure

### Prerequisites

- Docker Compose access to the target environment
- Identify the **target recovery time** (UTC timestamp)
- Identify which database to restore (`primary` or `indexer`)

### The one rule: the indexer DB is never ahead of the channel

The channel primary (accounts DB) and the indexer DB are backed up and restored on their
own, and each holds facts about the other. The indexer DB records which channel blocks it
read, which deposits were minted and which withdrawals were released. If it is restored to
a point *after* the channel's, it describes a history the channel no longer has: completed
deposits whose credit is gone, pending withdrawals whose burn was rolled back, and a
checkpoint above the channel's tip. Every case of that loses or double-pays funds.

So:

- **Indexer only.** Allowed. Restore `postgres-indexer` to any target inside the channel's
  retained history. The operators find every mint the channel already made in its own mint
  history. If any withdrawal was released after the target, the withdraw operator refuses
  to start, because the release can no longer be tied to a row; pick a target after the
  last release, or follow the manual procedure in the halt runbook (see below).
- **Primary, then indexer.** If the primary is restored, the indexer DB **must** be
  restored too, to a target **at least 60 seconds earlier** than the primary's. Every
  indexer row is written after the channel commit it describes, so an earlier target is
  safe by order alone; the margin covers clock skew between the two database hosts. Do not
  shrink it. Any release after the indexer target (including one in that margin) then makes
  the withdraw operator refuse to start until it is tied to its row, and one whose burn is
  after the primary target paid a burn the channel no longer has. Follow
  [Channel fence refused](runbooks/withdrawal_pipeline_halt_runbook.md#channel-fence-refused)
  from its step 2 before restoring.
- **Primary only is forbidden.** In most cases the withdraw indexer and both operators
  refuse to start on it (the channel fence, below), but not always: the fence covers the
  channel up to the withdraw indexer's last flushed checkpoint, normally a few seconds
  behind the channel and longer if that indexer was lagging. A primary target newer than
  that checkpoint passes every check, and anything the channel did between the checkpoint
  and the target is then lost without a refusal. The withdraw operator parks withdrawals
  not yet released whose burn the restore erased (`burn_not_on_channel`), once the
  replica is wiped. After a `truncate`, the operators' consumed walk does not catch such
  a restore either, one more reason it is forbidden. Always restore the indexer DB too.
- **Indexer targets must lie inside the channel's retained history.** After
  `private-channel-admin truncate`, the channel no longer serves history below its floor
  (`getFirstAvailableBlock`). The operators find forgotten mints only in the history the
  channel still serves, so they refuse to start when the restored withdraw checkpoint is
  more than one slot below the floor (`consumed set unavailable: ...`). Read the floor's
  block time and choose an indexer target well after it: a target just after it is refused
  too if the withdraw indexer was lagging then.

Every restore, of either database, stops all of `write-node`, `read-node`, `streamer`,
both indexers and both operators first, and starts them again only in the order in Step 6.

> **Note:** The Compose project name is `private-channel` (set via the `name:` key
> in `docker-compose.yml`), so volumes are prefixed `private-channel_` and containers
> `private-channel-`. Run `docker volume ls | grep postgres` to confirm. All
> `docker compose` commands below assume you're in the repo root (they resolve
> `docker-compose.yml` and the `private-channel` project automatically). Without env
> files compose refuses every command (`required variable ADMIN_SIGNER is missing a
> value`), so prepend the same env chain the stack was started with, the Makefile's
> `--env-file versions.env --env-file .env.local --env-file .env`. Leaving out `.env`
> recreates each service you `up` with the template passwords and keys of `.env.local`.
> The guarded `make docker-*` targets use this chain.

### Restore whole databases only

Restore a whole database, with the write node stopped, never selected rows of
`accounts`. An account row's data does not name its own pubkey, so a row-level
restore that puts one account's bytes under another key cannot be detected by
the node. Any row-level restore tool, or a design with more than one writer,
reopens this risk (audit finding SOLA6-104) and needs its own review.

### Step 1: Stop everything that reads or writes either database

The same services stop for either restore. An indexer or operator left running across a
primary restore keeps acting on the old channel history, and the checks run at boot only.
Worse, a withdraw indexer left running moves its fence onto the restored chain, after which
no later boot can see the restore at all. Stop everything first.

```bash
docker compose stop indexer-solana indexer-private-channel operator-solana operator-private-channel streamer read-node write-node

# Then the database being restored, and its backup sidecar.
# For postgres-primary:
docker compose stop postgres-replica postgres-primary pg-backup-primary

# For postgres-indexer:
docker compose stop pg-backup-indexer postgres-indexer
```

> `streamer` depends on both `postgres-replica` (accounts DB) and `postgres-indexer` (indexer DB), so it must be stopped for either restore scenario.

For a primary restore, restore **both** databases: do Steps 2 to 5 for `postgres-primary`
and then again for `postgres-indexer` with the earlier target, before Step 6. Do not run a
withdraw resync instead: it clears the fence, which turns off the checks until the next
checkpoint flush.

### Step 2: Clear the data volume

```bash
# For postgres-primary:
docker run --rm -v private-channel_postgres-primary-data:/data alpine sh -c "rm -rf /data/*"

# For postgres-indexer:
docker run --rm -v private-channel_postgres-indexer-data:/data alpine sh -c "rm -rf /data/*"
```

### Step 3: Restore the base backup

Pick the most recent base backup **before** your target recovery time.

```bash
# List available backups:
docker run --rm -v private-channel_postgres-primary-basebackups:/backups alpine ls -la /backups/

# Restore (example with base_20260304_060000):
docker run --rm \
  -v private-channel_postgres-primary-basebackups:/backups:ro \
  -v private-channel_postgres-primary-data:/data \
  postgres:16-alpine sh -c "
    cd /data
    tar xzf /backups/base_20260304_060000/base.tar.gz
    mkdir -p pg_wal
    tar xzf /backups/base_20260304_060000/pg_wal.tar.gz -C pg_wal/
  "
```

For postgres-indexer, substitute `primary` → `indexer` in volume names.

### Step 4: Configure recovery target

PostgreSQL 16 uses `postgresql.auto.conf` + `recovery.signal` (not the removed `recovery.conf`).

```bash
docker run --rm \
  -v private-channel_postgres-primary-data:/data \
  alpine sh -c "
    cat >> /data/postgresql.auto.conf << 'EOF'
restore_command = 'cp /wal_archive/%f %p'
recovery_target_time = '<YYYY-MM-DD HH:MM:SS UTC>'
recovery_target_action = 'promote'
EOF
    touch /data/recovery.signal
    chown 70:70 /data/postgresql.auto.conf /data/recovery.signal
  "
```

Replace the timestamp with your target recovery time.

### Step 5: Start the database

```bash
# For postgres-primary:
docker compose up -d postgres-primary
docker compose logs -f postgres-primary  # watch for "database system is ready"

# For postgres-indexer:
docker compose up -d postgres-indexer
docker compose logs -f postgres-indexer
```

Wait until recovery has finished and the database is promoted. The log's "ready to accept
connections" also appears earlier as a read-only line, so check the server instead. This
must print `f` (use `private-channel-postgres-indexer` for the indexer):

```bash
docker exec private-channel-postgres-primary sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Atc "SELECT pg_is_in_recovery()"'
```

Then remove the recovery settings Step 4 added. The promoted server ignores them, but
`postgresql.auto.conf` is copied into every replica built from it, and a replica that
inherits a recovery target in its own past refuses to start. Only after the `f` above: a
reset during recovery followed by a restart would recover past the target. Each reset
needs its own `-c`, since `ALTER SYSTEM` cannot run inside the transaction that one
multi-statement `-c` opens. Do this for each restored database:

```bash
docker exec private-channel-postgres-primary sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
  -c "ALTER SYSTEM RESET restore_command" \
  -c "ALTER SYSTEM RESET recovery_target_time" \
  -c "ALTER SYSTEM RESET recovery_target_action"'
# Expect no recovery lines left:
docker exec private-channel-postgres-primary grep -E "restore_command|recovery_target" /var/lib/postgresql/data/postgresql.auto.conf
```

### Step 6: Restart in order

Start only once every restored database prints `f` for `pg_is_in_recovery()` (Step 5).
The replica's wait loop and the primary's healthcheck both pass while it is still in
recovery, so neither proves it.

```bash
# After a primary restore: wipe the replica first. A standby left on the old timeline
# keeps serving blocks from before the restore. Replication slots are not part of a base
# backup; the replica recreates `replica_slot` on the primary before it clones it.
docker compose stop postgres-replica
docker run --rm -v private-channel_postgres-replica-data:/data alpine sh -c "rm -rf /data/*"
docker compose up -d postgres-replica pg-backup-primary

# The write node first. Wait until it is healthy. With PRIVATE_CHANNEL_REDIS_CACHE_URL set,
# also wait for "Redis cache aligned with Postgres": the Redis cache survives a restore of
# the same database, and the write node is what purges blocks from before the restore.
# Without Redis (the compose default) it logs "No Redis cache configured" instead.
docker compose up -d write-node
docker compose logs -f write-node   # with Redis: wait for "Redis cache aligned with Postgres"

# Then the read node (compose also waits for write-node to be healthy).
docker compose up -d read-node

# The withdraw operator next, before either indexer, and wait for its boot gate.
docker compose up -d pg-backup-indexer operator-private-channel
docker compose logs -f operator-private-channel   # wait for "Withdrawal bitmap verification passed"

# Then the rest.
docker compose up -d indexer-solana indexer-private-channel streamer operator-solana
```

The withdraw operator must pass its boot gate before `indexer-private-channel` starts. The
gate compares the escrow bitmap with the restored rows; once the withdraw indexer
re-indexes burns, their new nonces can reach a later generation and hide a rotation the
restored DB is behind.

After an indexer-only restore the replica wipe and the Redis wait are not needed, but the
channel services were stopped in Step 1, so start them in the same order.


If the withdraw indexer or an operator then refuses to start, see
[What a refusal after a restore means](#what-a-refusal-after-a-restore-means).

## Indexer-Specific Notes

What happens after `postgres-indexer` is restored to an earlier point:

1. **Re-indexing** - `indexer_state.last_committed_slot` is flushed in batches (about every
   5 seconds), so the restored checkpoint may sit below rows it already holds. Each indexer
   resumes from its checkpoint and re-reads what came after it. Re-indexing is idempotent:
   a transaction row is keyed by `(signature, instruction_index, inner_index)` and an
   existing key is skipped, and mint rows by mint address.
2. **Rows come back as they were at the target.** A deposit minted after the target comes
   back `pending`, a withdrawal released or reminted after it comes back `pending` too, and
   re-indexed burns may get different withdrawal nonces than before, because the nonce
   sequence is restored with the DB and sequences have gaps.
3. **Deposits and remints are matched to the channel's mint history.** At boot each
   operator walks every mint's channel history back to the newest mint of its own kind
   the DB already knows (a completed deposit, or a landed remint), and keeps every operator mint it finds by its source event. A claimed row whose
   mint is already on the channel is completed (deposit) or marked `failed_reminted`
   (withdrawal) with the original signature, and nothing is sent. A channel mint for the
   row that pays a different amount or account parks the row in `manual_review`.
4. **Released nonces must be explained.** The withdraw operator diffs the escrow's
   withdrawal bitmap against the DB at boot. A nonce released on Solana that no row's
   landed, journaled release signature explains refuses boot, because a release names no
   burn and the renumbered rows cannot be told apart. So does a DB whose highest nonce is in
   a bitmap generation the chain has rotated past.
5. **Startup reconciliation** - the escrow indexer still runs its balance reconciliation on
   startup (unless in backfill-only mode). Releases the restored DB no longer counts as
   `completed` show as a custody shortfall, so it exits with `RECONCILIATION ALERT ... shortfall`
   and restarts in a loop until those nonces are tied to rows (see below). It indexes before
   that check, so `observed_releases` still fills. With backfill off it checks first, so set
   `indexer.backfill.enabled = true` for its first start after a restore.

## What a refusal after a restore means

**Channel fence.** The withdraw indexer stores the hash of the newest channel block at or
below its checkpoint (`indexer_state.fence_slot`, `fence_blockhash` on the `withdraw` row).
At boot the withdraw indexer and both operators wait until the channel tip reaches that
slot and then compare the block. The check is at boot only: a service left running across
a primary restore may never be detected: a running withdraw indexer moves its fence onto
the restored chain. That is why Step 1 stops everything first. It refuses only on proof that the channel no longer has the fence block: the slot
holds a block with another hash, the node serves a later block whose parent is below
the fence slot (its chain skips the slot), or the node serves a block between the fence
slot and the checkpoint, where the indexer proved every slot empty. A block a node does not serve yet is never
proof, because a read node's cached tip can be ahead of its replica. The log reads
`Operator refusing to start: <proof>` (or `Indexer refusing to start: <proof>`), the
process exits with an `Error:` line naming `ChannelFence`. The metric
`private_channel_channel_fence_mismatch_total` increases in that process just before it exits,
so Prometheus rarely sees it; watch for the crash loop and the log line.

- Cause: the primary was restored without the indexer, or the indexer was restored to a
  target later than the primary's.
- Fix: stop everything again and restore `postgres-indexer` to a target at least 60
  seconds before the primary's target. Do not clear the fence columns by hand: that only
  hides the skew, and the money it protects is real.
- Funds already affected before the refusal (credits rolled back on the channel, or
  withdrawals paid for burns the channel no longer has) are not repaired automatically.
  Treat them through [withdrawal_pipeline_halt_runbook.md](runbooks/withdrawal_pipeline_halt_runbook.md#channel-fence-refused).

`channel fence not checked yet: ...` is not a verdict. The node could not answer within
10 minutes: the RPC failed, the tip stayed below the fence slot, the node does not serve
the fence block yet (a lagging replica), or the fence block was pruned by `truncate` (the
message says which). Fix the node or wait; the next restart checks again. A pruned fence
block means the indexer DB was restored to before a `truncate`, which is forbidden (see
above): restore it again to a target well after the floor's block time. `truncate` refuses
to cut past the fence block, so it cannot cause this unless it ran with
`--skip-withdraw-indexer-check`, which only deployments without a withdraw indexer may use.

A fence that is null (first boot after upgrade, or right after a withdraw resync) is not
checked; the first checkpoint flush writes it.

**Unexplained consumed nonce.** `Withdrawal nonces [...] are consumed on-chain but no row's
landed release signature explains them` or `The database's highest withdrawal nonce is in
generation ...`: the indexer DB was restored to before releases or a bitmap rotation that
the chain has. See
[withdrawal_pipeline_halt_runbook.md](runbooks/withdrawal_pipeline_halt_runbook.md#unexplained-consumed-nonce-on-startup).

**Consumed set unavailable.** `consumed set unavailable: ...` at operator boot: a mint's
channel history could not be read, or it ends before the newest mint the DB knows, or it
holds a memo in the retired scheme. History that ends early is accepted when `truncate`
pruned it (a warning is logged); a channel serving its whole history that lacks the known
mint was rewound. A withdraw checkpoint below the channel's first available block means
the indexer DB is older than the history the channel keeps: restore it to a target well
after the floor's block time. If no restore happened, a `truncate` cut right up to the
checkpoint over slots with no block: let the withdraw indexer run until its checkpoint
passes the floor, then restart the operator. Otherwise fix the RPC. Every mint a walk finds is kept in
`consumed_channel_mints`, so a restart in the middle of a recovery still knows the older
forgotten mints; never clear that table by hand.

## Backup Verification

### Check WAL archiving is active

```bash
# Should show WAL files accumulating:
docker run --rm -v private-channel_postgres-primary-wal-archive:/archive alpine ls -la /archive/ | tail -5
docker run --rm -v private-channel_postgres-indexer-wal-archive:/archive alpine ls -la /archive/ | tail -5
```

The compose stacks set no `archive_timeout`, so a segment is archived only when its 16 MB
fills or a base backup runs. On a quiet stack the newest writes can sit unarchived for hours,
and a restore to a later target time then has nothing to replay. To check the archiver itself,
run `SELECT pg_switch_wal();` and see `archived_count` rise in `pg_stat_archiver` with
`failed_count` unchanged. If you need a bounded loss window, add `-c archive_timeout=300` (the
CNPG default on k3s) to both Postgres commands; each switch archives a full 16 MB segment, so
size the archive volumes for it.

### Check base backups exist

```bash
docker run --rm -v private-channel_postgres-primary-basebackups:/backups alpine ls -la /backups/
docker run --rm -v private-channel_postgres-indexer-basebackups:/backups alpine ls -la /backups/
```

### Check sidecar logs

```bash
docker compose logs pg-backup-primary --tail 20
docker compose logs pg-backup-indexer --tail 20
```

### Smoke-test PITR

1. Insert a test row with a known timestamp
2. Note the current time (recovery target)
3. Insert another row after the target time
4. Perform PITR to the target time (steps 1-6 above)
5. Verify: first row present, second row absent

## PITR on k3s (CloudNativePG)

On k3s the Barman Cloud plugin archives WAL continuously and takes a base backup every 6h into the bucket set by `k3s_backup_destination_path`, one path per Cluster lifetime (`serverName`: the Cluster name plus a creation stamp). The rule above still holds: restore the indexer to a target at least 60 s before the ledger target, and restore whole databases only.

The Services `postgres-primary`, `postgres-replica` and `postgres-indexer` belong to the Cluster that declares them, and two Clusters cannot both own them. So a restore recovers into a new Cluster first and moves the names after:

1. Stop the app: `ansible-playbook down-k3s.yml -l <env>`, which also hibernates both Clusters (step 2 still reads a hibernated Cluster's spec), or scale only the app workloads to 0 to keep the old Clusters up for the check below.
2. Find the source `serverName`: `kubectl -n private-channel get cluster pc-ledger -o jsonpath='{.spec.plugins[0].parameters.serverName}'`.
3. Recover a new Cluster without the role Services, from the object store, to a target time and with a fresh `serverName`, by a pc-db upgrade with overrides (example for the ledger):
   ```bash
   ansible-playbook k3s.yml -l <env> --tags database -e k3s_stop_after=database -e '{"k3s_ledger_overrides":
     {"name": "pc-ledger-r1", "services": false,
      "recovery": {"serverName": "<source serverName>", "targetTime": "2026-11-09T10:00:00Z"}}}'
   ```
   helm keeps the old `pc-ledger` (resource-policy keep), so both exist side by side. The new Cluster's pods carry the same `private-channel.io/db` label, so the NetworkPolicies apply unchanged.
4. Check it (`kubectl exec` into `pc-ledger-r1-1`, query the rows around the target), then delete the old Cluster: `kubectl -n private-channel delete cluster pc-ledger`. Its volume stays `Released` under `pc-retain` until removed on the host.
5. Run the same command with `"services": true` (and the recovery block left in place, so the Cluster spec is unchanged): the role Services move to the new Cluster and every app URL works unchanged. Keep `k3s_ledger_overrides` with `name: pc-ledger-r1` in the env vars from now on.
6. `ansible-playbook k3s.yml -l <env>`: the app starts and the fence and bitmap checks run at boot. CNPG recreates the replica; no manual replica wipe is needed.

A mainnet go-live requires one timed drill of this procedure.
