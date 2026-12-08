# Non-voting replicas

Status: in development. The cluster balancer, the initial election and the expected replica
counts classify replicas as described here. No table can ask for a non-voting replica yet, so
the balancer treats every observer on a live tserver as surplus and removes it.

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
