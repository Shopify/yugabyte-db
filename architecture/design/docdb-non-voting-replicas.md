# Non-voting replicas

Status: in development. The cluster balancer, the initial election and the expected replica
counts classify replicas as described here. A YSQL tablespace can declare a non-voting placement,
and the master carries it in the table's replication info, but nothing places non-voting replicas
yet: the balancer still treats every observer on a live tserver as surplus and removes it.

## Placement model

A tablespace declares its non-voting replicas with the `non_voting_replica_placement` option,
next to `replica_placement` and `read_replica_placement`:

```sql
CREATE TABLESPACE ts WITH (
  replica_placement='{"num_replicas":3,"placement_blocks":[
     {"cloud":"c","region":"r","zone":"z0","min_num_replicas":1},
     {"cloud":"c","region":"r","zone":"z1","min_num_replicas":1},
     {"cloud":"c","region":"r","zone":"z2","min_num_replicas":1}]}',
  non_voting_replica_placement='{"num_replicas":2,"placement_blocks":[
     {"cloud":"c","region":"r2","zone":"*","min_num_replicas":1},
     {"cloud":"c","region":"r3","zone":"*","min_num_replicas":1}]}');
```

`TablespaceParser` parses it into `ReplicationInfoPB.non_voting_replicas`, a single
`PlacementInfoPB`. The field is present only when the option is: a tablespace without the option
parses to exactly the `ReplicationInfoPB` it did before the field existed, and
`has_non_voting_replicas()` is what tells a tablespace with non-voting replicas apart.

The placement is resolved against the live tservers by placement block alone, so it has no
`placement_uuid`. The parser rejects the key, even with an empty value, and
`CatalogManager::GetYsqlTablespaceInfo`, which fills in the live uuid and the unique read replica
uuid, leaves it unset. Read replica placements resolve by uuid, and a missing or live uuid there
is what put observers on the live tservers by accident (see "Stray observers and repair").

The rules:

- the JSON grammar is the read replica one: `num_replicas`, `placement_blocks` with
  `min_num_replicas`, `max_num_replicas` and wildcards, and `storage_tier` (subject to
  `enable_tiered_storage`); `leader_preference` is rejected, since non-voters never lead;
- `replica_placement` must be set too;
- it is independent of `read_replica_placement`, and its blocks may overlap the voter blocks.
  `ValidateReplicationInfo` in `tablespace_parser.cc` checks it on its own, like a read replica
  placement: `num_replicas > 0`, the block minima and maxima, duplicate blocks;
- only tablespaces carry it (see below);
- transaction status tables never get non-voters (see below).

## Where the option is validated and gated

**Backend.** CREATE and ALTER TABLESPACE validate the option in the postgres backend:
`validatePlacementConfigurations` calls `YBCValidatePlacements`, which reaches
`PgSession::ValidatePlacements` and `TablespaceParser::FromString` through pggate. ALTER
validates the full new option set, so `ALTER TABLESPACE ... RESET (non_voting_replica_placement)`
leaves the option out and always passes. CREATE TABLE and ALTER TABLE SET TABLESPACE validate the
tablespace's stored options again (`yb_validate_tablespace_placement_by_oid`), including whether
the live tservers can satisfy them; the satisfiability check ignores the non-voting placement.

**AutoFlag gate.** `yb_enable_non_voting_replica_placement` (gflag
`ysql_yb_enable_non_voting_replica_placement`, a `kLocalPersisted` PG AutoFlag) backs a
`PGC_SIGHUP` GUC of the same name. `validatePlacementConfigurations` rejects the option with
`ERRCODE_FEATURE_NOT_SUPPORTED` while the GUC is off, before parsing the value. That function runs
exactly once for CREATE TABLESPACE and once for ALTER TABLESPACE (through
`yb_tablespace_reloptions` with `validate`), and not for CREATE TABLE or ALTER TABLE SET
TABLESPACE: a tablespace with the option can only exist once the flag is on. The flag reaches
running backends like every PG-tagged flag: `PgSupervisor::RegisterPgFlagChangeNotifications`
registers a callback that rewrites the PG conf and sends SIGHUP to postgres when the flag changes,
including on AutoFlag promotion, and each backend applies the reload at its next command
boundary.

**Master.** The master does not check the flag and does not reject a tablespace for having the
option. `GetYsqlTablespaceInfo` validates every tablespace with
`CatalogManager::ValidateTableReplicationInfo`, and a failure marks the tablespace invalid, which
silently moves its tables to the cluster placement. So that function only rejects a malformed
non-voting placement (its block maxima, a set `placement_uuid`). Table-level and cluster-level
non-voting placement is rejected at the request entry points instead, with "non-voting replica
placement is only supported through YSQL tablespaces":

- `CatalogManager::CreateTable`, for every table type, which also covers the transaction status
  tables the master creates for a caller-supplied placement;
- `CatalogManager::AlterTable`, when the request carries replication info;
- `MasterClusterHandler::SetClusterConfig` (`ChangeMasterClusterConfig`, which yb-admin's
  `modify_placement_info` and the read replica commands send). `SetPreferredZones` edits the stored
  config in place and only touches affinitized leaders, so it can't add the field.

`IsReplicationInfoSet` counts a present `non_voting_replicas` whatever it holds, so a request that
carries only this field is rejected rather than ignored.

## Transaction status tables

Status tablets are used only through their leader, so non-voters would only add write traffic. A
tablespace-local status table takes its placement from the tablespace map entry its user tables
use, so the map keeps `non_voting_replicas`, and every resolution for a known table clears it for
`TRANSACTION_STATUS_TABLE_TYPE` with `CatalogManagerUtil::ClearNonVotingReplicasForTableType`:

- `CatalogManagerUtil::GetTableReplicationInfo`, used by the balancer, the expected replica counts,
  tablet splitting, the health and background tasks, and the master UI's under-replication page
  (through `GetTableReplicationInfoWithDefault` / `NoDefault`), and directly by the split and
  preferred-leader checks;
- `CatalogManager::GetTableReplicationInfo(table_replication_info, tablespace_id, table_type)`,
  the resolution by tablespace id, used by `CreateTable`, `CreateTransactionStatusTableInternal`'s
  tablet count, `BuildPlacementCandidates(table, ...)` and the master UI's table page.

Read replica placements of status tables are unchanged.

## Upgrade and rollback

| state | non-voting tablespaces | rollback |
|---|---|---|
| binaries upgraded, AutoFlags not promoted | none: the new backends reject the option, old ones don't know it | safe |
| AutoFlags promoted (finalized) | can be created | not supported: an old master's `SysCatalogTable::ReadPgTablespaceInfo` fails to parse a row with the option and skips it, so the tablespace's tables fall back to the cluster placement |

Older binaries ignore the new proto field. `ALTER TABLESPACE ... RESET
(non_voting_replica_placement)` stops using the feature, but it is a quiesce, not a rollback: it
doesn't reverse finalization or make a downgrade possible.

## Replica kinds

Raft has two member types that matter here: a VOTER counts toward quorum and can lead, an
OBSERVER replicates without voting and never leads. The PRE_ variants are the same replica while
it is being added, before the leader promotes it with `CHANGE_ROLE`. Quorum math counts VOTERs
only, so where an observer lives does not change Raft.

The master classifies a replica by its tserver and its member type:

| tserver | member type | kind |
|---|---|---|
| live | VOTER / PRE_VOTER | voter |
| live | OBSERVER / PRE_OBSERVER | non-voter |
| read replica cluster X | OBSERVER / PRE_OBSERVER | read replica of cluster X |
| read replica cluster X | VOTER / PRE_VOTER | invalid; no pass balances it |

A live tserver is one whose placement uuid is the live placement's
(`PerTableLoadState::IsTsInLivePlacement`).

A replica that has not opened its Raft group yet (NOT_STARTED, BOOTSTRAPPING) reports
`UNKNOWN_MEMBER_TYPE`. It stays with its tserver's kind: a voter on a live tserver, a read
replica on a read replica tserver.

## Cluster balancer passes

One cluster balancer run is a sequence of passes. Each pass balances one replica kind against
one placement, with its own `PerTableLoadState` and `GlobalLoadState`:

| pass | tservers | member types | placement | leader moves |
|---|---|---|---|---|
| `kLive` | live | VOTER, PRE_VOTER | `live_replicas` | yes |
| `kNonVoting` | live | OBSERVER, PRE_OBSERVER | none: `num_replicas` 0 | no |
| `kReadOnly(X)` | read replica cluster X | OBSERVER, PRE_OBSERVER | the table's read replica placement for X | no |

`PerTableLoadState::ShouldSkipReplica` applies both filters (`IsTsInRunPlacement` and
`IsMemberTypeInRun`). Everything a pass counts goes through it: replica counts, per-tserver load,
placement-block counts, over-replication candidates, wrong placement and tier migrations. So
the live pass never counts an observer as a voter, and its `running_tablets` hold voters only:
a RUNNING PRE_VOTER counts as starting (`IsReplicaConsensusReady`).

`GetDefaultMemberType` gives the member type a pass adds: PRE_VOTER for `kLive`, PRE_OBSERVER for
the others. Preferred zones and affinitized leaders apply only to `kLive`.

The passes run in this order (`ClusterLoadBalancer::RunClusterBalancerPasses`):

1. `kLive`;
2. `kNonVoting`, only when needed (see below);
3. one `kReadOnly` pass for each read replica cluster in the cluster config. A cluster entry
   whose uuid is empty or the live one gets no pass (`IsPlaceableReadReplicaPlacement`).

`kReadOnly` resolves the table's placement with `CatalogManagerUtil::FindReadReplicaPlacement`:
the placement whose uuid is the cluster's, else the first other one, which covers the window
before a tablespace refresh rebinds a changed uuid. Placements whose uuid is empty or the live
one are never returned. Without a placement the pass uses `num_replicas` 0, which removes the
table's read replicas. That includes a table whose only read replica placement has no uuid, as
when a tablespace omits it and the cluster has more than one read replica cluster to fill it in
from: such a placement places nothing at create time either.

### When the non-voting pass runs

The live pass already walks every replica of every analyzed tablet in `UpdateTablet`. When it
skips an OBSERVER or PRE_OBSERVER on a live tserver, it sets
`PerRunState::non_voting_pass_needed_`. The non-voting pass runs only then, so a cluster without
observers on live tservers pays for no extra pass and no extra scan.
`TEST_non_voting_pass_count()` counts the passes run, and
`--TEST_load_balancer_always_run_non_voting_pass` forces the pass.

## State shared by the passes of a run

`ResetGlobalState` clears the per-pass state, so state that must hold across passes lives in
`PerRunState`:

- **Config changes issued this run**, per tablet, with the adds and removes by tserver and the
  pass that issued them (`RecordAdd`, `RecordRemove`).
- **One config change per tablet per run.** Raft accepts one pending config change at a time, so
  once a pass has sent an add or remove for a tablet, later passes send nothing for that tablet
  in the same run (`ConfigChangesFromEarlierPass`). This covers an add or remove an earlier pass
  issued on the same tserver.
- **Shared budgets.** The add, remove and leader move budgets are set once per run, from the
  limits (`load_balancer_max_concurrent_adds`, `load_balancer_max_concurrent_removals`,
  `load_balancer_max_concurrent_moves`) minus the tasks pending when the first pass starts
  (`InitBudgetsOnce`). Every pass spends from them. A later pass's own pending-task count is not
  subtracted again: it holds the tasks already counted plus those this run issued, which were
  spent when issued. The per-table limits apply within a pass: leader moves only happen in
  `kLive`, and the remote bootstrap and over-replication limits count the pass's own replicas.

`CanAddTabletToTabletServer` rejects a destination that holds any replica of the tablet, of any
member type: the pass's running and starting replicas, plus the replicas `UpdateTablet` skipped
on the pass's tservers (`CBTabletMetadata::uncounted_replica_tablet_servers`). Together these are
the tablet's full replica map as far as the pass's destinations go, so the live pass never adds a
voter on the tserver of an observer of the same tablet.

### Pending tasks

The balancer's add, remove and step-down tasks from earlier runs (and, in production, those
issued by earlier passes of this run) are pending at the start of each pass. A pending add or
remove counts only in the pass that balances the replica it adds or removes:

- an add belongs to the pass whose tservers include the target and whose member types include
  the task's member type (`AsyncAddServerTask::member_type`);
- a remove belongs to the pass that counts the replica being removed.

In any other pass the task holds the tablet's config: the pass sends no add or remove for that
tablet until the task is gone (`PerTableLoadState::IsConfigChangeBlocked`). So a pending PRE_VOTER
add never counts as a non-voter, and a pending observer remove never makes the live pass look for
a voter that is not there. Pending step-downs apply in every pass: they only move the leader.

## Stray observers and repair

With no non-voting placement, the non-voting pass sees every observer on a live tserver as
over-replication and removes it, as `kReadOnly` does for read replicas of a table without a read
replica placement.

This also repairs a tablet that has two voters and an observer on a live tserver, which a read
replica placement that resolved to the live tservers could leave behind:

1. the live pass ignores the observer, sees two voters and treats the tablet as
   under-replicated. It cannot add on the observer's tserver, so it adds a voter on another live
   tserver if there is one;
2. the non-voting pass removes the observer, in a later run if the live pass changed the tablet
   in this one, or while a PRE_VOTER is still in the config (`IsConfigMemberInTransitionMode`);
3. if the live pass could not add before, it adds the voter once the observer is gone.

## Leadership

Only voters lead. All leader targets in the balancer come from the live pass's `running_tablets`
and `leaders`, which hold voters only: per-table and global leader balancing, moves across
affinitized priorities, moves off leader-blacklisted tservers, and the new-leader hint of a
step-down that precedes removing the leader (`SelectBestLeaderAfterStepdown`). Only the live pass
fills `sorted_leader_load_` and runs leader moves.

At create time:

- `CatalogManager::SelectProtegeForTablet` picks the protege of the initial election among the
  VOTER peers only, and returns NotFound if there is none;
- `CatalogManager::StartElectionIfReady` considers, for the initial election, only the replicas
  that are VOTERs in the committed config. The config decides rather than the replica's report,
  since a replica that has not opened its Raft group yet reports no member type.

## Expected replica counts

`CatalogManager::GetExpectedNumberOfReplicasForTable` fills `expected_live_replicas` and
`expected_read_replicas` from `CatalogManagerUtil::GetExpectedNumberOfReplicas`, reading the live
uuid and the read replica clusters from one snapshot of the cluster config. A read replica
placement counts only if it places something:

- `IsPlaceableReadReplicaPlacement`: its uuid is neither empty nor the live one. Create-time
  placement (`BuildPlacementCandidates`) and the balancer use the same rule;
- and its uuid names a read replica cluster in the cluster config, since no tserver carries any
  other uuid.

One case still differs: the `kReadOnly` pass of a cluster that none of the table's placements
names falls back to the table's first placeable placement (see above), and places read replicas
that this count leaves out.
