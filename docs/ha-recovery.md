# HA recovery: checks and limits

This repository has no HA deployment. No script here makes an HA database, an HA Temporal service, a backup or a restore. `deploy/ha-alpha` has only pins and an acquisition list. `campaign/node.sh 1.36` uses the pins for the K3s of one node.

The rules below apply when you run the product on your own HA services. They are requirements, not evidence. [Qualification status](qualification.md#fault-drills) has the results of the drills.

An earlier layout had three hosts with 2 vCPU and 4 GiB each. Its declared requests did not fit after the loss of one host. Each other host then needed 2300m CPU and 3328 MiB, and its limit after system reserves was 1500m CPU and 2816 MiB. These values are declared requests, not measurements.

## Check the streaming standbys

Three PostgreSQL instances have full redundancy only with two streaming standbys. The status of a CloudNativePG Cluster is not a witness for that. In one drill, one standby did not replicate for 23 minutes. In that time the status was `Cluster in healthy state` with three ready instances.

Run this query on the primary before and after each fault test. Use your own names in place of `runtime-control` and `runtime-postgres`:

```sh
P=$(kubectl -n runtime-control get cluster runtime-postgres -o jsonpath='{.status.currentPrimary}')
N=$(kubectl -n runtime-control get cluster runtime-postgres -o jsonpath='{.status.instanceNames[*]}')
kubectl -n runtime-control exec "$P" -c postgres -- psql -U postgres -XAtc \
  "select count(*) from pg_stat_replication where state = 'streaming'
   and replay_lsn is not null and application_name = any (string_to_array('$N', ' '))"
```

The result must be `2`. The query counts a row only when its `application_name` is an instance name of the Cluster. The row must also have a replay position. The WAL stream of a clone in progress has the name of the new instance. It has no replay position, so it does not count.

To replace a standby that does not stream:

1. On the primary, read the names of the streaming standbys:
   `select application_name from pg_stat_replication where state = 'streaming' and replay_lsn is not null`.
2. Read `.status.instanceNames` and `.status.currentPrimary` of the Cluster. An instance that is not the primary and is not in the list of step 1 does not stream.
3. Save the last lines of the Postgres log of that instance. The line `new timeline N forked off current database system timeline` shows that the instance cannot follow the new primary.
4. Delete the PersistentVolumeClaim of that instance, then its Pod. Do not delete the claim or the Pod of the primary.
5. The operator makes a new instance from the primary. Wait until the query gives `2`.

Replace one instance at a time. A drill used this procedure with dynamic volumes. No test used it with static volumes. An old static volume keeps its old data, so do not use its directory again without a check.

## Recovery from a backup

Do these steps in this order. [Recovery control](recovery-control.md) describes the activation file, the hold and the evidence records.

1. Work from a place outside all restored stores. Stop the old controllers, workers, database sessions, gateways and provider credentials. A timeout or an accepted cancel is not termination. Keep each unknown outcome and its liability.
2. Make a clean cluster with new credentials. Do not copy Deployments, Jobs, Secrets, nodes or tokens from the old cluster. Keep the product roles at zero replicas.
3. Restore PostgreSQL and the two Temporal stores in isolation. Do not write to the original archive. If a key, a segment or a digest is missing, stop.
4. Write a new activation file outside the restored stores, and run `orchestrator recovery-install` with the mode `restore`. The installation sets the hold.
5. Start the API for inspection. Do not deliver dispatch credentials. Reconcile the original runtime identities.
6. Reconcile the old effects and liabilities. Clear the hold only with a `fence` record that covers all authorities. Then deliver new dispatch credentials.

Inspection, full redundancy and useful effects have separate clocks and separate verdicts.

## What an HA claim needs

No test here proves these points. Each case needs a witness outside the product, a deadline and a cleanup record ([evidence format](evidence-format.md)). No tool in this repository checks such records.

- **Loss of one host.** Start with full redundancy and a fixed load. Lose exactly one host, and do this for each host. Inspection, a new durable command and normal progress must return within 120 s. Compare all acknowledged operations, effects and holds. No acknowledgement can be lost, and no effect can occur twice. The deadline assumes the connect time of 5 s and the limit of 20 s for a dead connection ([operations](operations.md#database-connections)).
- **One writer.** This is the point that failed: a drill lost one acknowledged write ([Fault drills](qualification.md#fault-drills)). Keep transactions open on the primary. Partition the hosts, stop the primary for longer than its lease, and then let it join again. Examine the old connections and new connections. A lease or a readiness setting does not prove that only one writer exists. A commit wait that ends because its backend ends is not an acknowledgement.
- **Restore in another region.** The target is 5 minutes of lost state at most, and 1 hour at most until control inspection returns. Test a missing key, a wrong key, a copied activation file and an old call that continues.
- **Certificates and tokens.** Test renewal, expiry and reconnection with sessions that stay open. The local TLS tests do not cover the deployed services.
- **Temporal on PostgreSQL.** The local tests use the Temporal development server. They do not qualify a Temporal server with PostgreSQL stores.
