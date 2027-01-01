# Admission during receipt expiry

PostgreSQL committed **60.59 replacement imports/s**, up **10.7%**
from 54.72 during seconds 120–360. The APIs accepted 4.3% more
replacements. The first wave of expiring receipts left a 21% smaller
gap between retirements and new receipts. Both run orders improved
on all three measures.

**The deployment still fell short of maintaining 10,000 receipts.**
Cleanup also ran faster. By second 360 the gap was almost unchanged,
and the average number of receipts in the database was about 83% of
the target on both builds.

We kept the [writer queue](task_receipt_writers.md) and shortened
two operations inside it. The capacity check skips ordinary tasks
that have released their last charge. Updates to a task reuse its
identity evidence when the referenced actors and discovery metadata
are unchanged.

## First expiry wave

Two APIs accepted 10,000 protected dry-run imports from 32 clients.
Two Hubuum worker processes had two slots each. Details expired
after 30 seconds and receipts after 120. Clients submitted up to
1,000 replacements per batch. We compared two fresh deployments of
each build in the order shown.

| Seconds 120–240 | Control 1 | Revised 1 | Revised 2 | Control 2 |
| --- | ---: | ---: | ---: | ---: |
| Receipts retired | 9,903 | 9,913 | 9,889 | 9,928 |
| New receipts prepared | 7,525 | 8,045 | 8,385 | 8,021 |
| Retired minus prepared | 2,378 | 1,868 | 1,504 | 1,907 |
| Replacements ready | 7,532 | 8,045 | 8,383 | 8,022 |
| Successful commits/s | 51.11 | 59.78 | 59.62 | 56.97 |
| Mean physical receipts, % of target | 82.80 | 82.15 | 82.17 | 82.73 |

Across both pairs the gap shrank by 913 receipts. The APIs prepared
884 more while cleanup retired 29 fewer. A prepared receipt reserves
capacity. A later transaction makes the task ready for workers.
Either transaction can cross a window boundary. We counted each
transition by its own PostgreSQL commit timestamp. All successful
commits in seconds 120–360 were for replacements. The original tasks
had finished by the start of the first wave.

The gap measures the **net change** within an interval. Mean occupancy
estimates how many receipts were present throughout it, weighting
each sample by the time until the next sample. Occupancy fell slightly
in both first waves despite the smaller gap at the end.

## Time inside the receipt lock

Each value is the mean of the two per-run statistics in milliseconds
during seconds 120–240. The first lock call includes the wait and
reading the retention header. The hold starts when that call returns
and ends at commit, including later calls in the same transaction.

| Operation | Control call | Revised call | Control p95 call | Revised p95 call | Control hold | Revised hold |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Admission | 32.22 | 27.41 | 69.42 | 60.29 | 4.27 | 3.87 |
| Completion | 15.85 | 12.72 | 54.10 | 49.16 | 3.77 | 3.65 |
| Claim | 1.10 | 0.99 | 4.25 | 3.97 | 3.98 | 3.85 |
| Activation | 1.56 | 1.07 | 4.56 | 4.11 | 4.38 | 4.25 |

The admission call fell 15% and the completion call fell 20%. The
[task insert](task_scaling.md#start-with-the-shared-expiry-wave)
accounted for most of the shorter admission hold, falling from
1.98 to 1.64 ms. The time from the terminal update until commit fell
from 1.13 to 0.99 ms.

How much time did workers spend requesting locks while an admission
held one? We clipped each call and hold to the window and counted the
time covered by at least one admission hold. Concurrent callers each
contribute their own time. These totals can exceed wall time. They
show overlap and cannot establish which transaction blocked a caller.

| Caller across both first waves | Control call seconds | Control overlap | Revised call seconds | Revised overlap |
| --- | ---: | ---: | ---: | ---: |
| Admission | 500.63 | 322.55 (64%) | 450.47 | 298.94 (66%) |
| Completion | 205.08 | 118.57 (58%) | 182.26 | 108.30 (59%) |

The time spent in both kinds of calls fell even though more tasks
finished. Other admissions still overlapped about two thirds of the
time clients spent requesting admission locks.

## Refill through second 360

| Measure | Control 1 | Revised 1 | Revised 2 | Control 2 |
| --- | ---: | ---: | ---: | ---: |
| Successful commits/s, seconds 120–360 | 51.52 | 60.45 | 60.73 | 57.92 |
| Prepared, seconds 120–360 | 14,320 | 15,340 | 15,667 | 15,177 |
| Retired, seconds 120–360 | 15,932 | 17,003 | 17,002 | 16,580 |
| Retired minus prepared, seconds 120–360 | 1,612 | 1,663 | 1,335 | 1,403 |
| Mean physical receipts, % of target | 82.62 | 82.04 | 83.68 | 83.16 |
| All accepted replacements | 14,701 | 15,877 | 15,711 | 15,573 |
| HTTP 503s per 1,000 replacements | 24.22 | 21.73 | 18.78 | 27.36 |
| Submission p95, ms | 1,256 | 1,153 | 1,110 | 1,232 |
| Last batch past cutoff, seconds | 6.08 | 9.33 | 0.40 | 7.08 |

In seconds 240–360 the revised runs made up only 205 and 169 receipts
of the first-wave gap. The controls recovered 766 and 504. Over the
full 240 seconds, the revised runs prepared 1,510 more receipts and
retired 1,493 more. The final gap grew by 51 in the first pair and
shrank by 68 in the second.

Client totals include the final batch even when it finished after the
cutoff. The revised runs accepted 31,588 replacements and returned 640
HTTP 503s, against 30,274 and 782 on the control. That is **22% fewer
503s per 1,000 replacements**. The gain in replacements varied from
1,176 in the first pair to 138 in the second. All 101,862 tasks across
the four runs passed activation, lease, execution fence, completion,
detail purge and receipt retirement checks.

## Scaling Hubuum worker processes

With PostgreSQL held at four CPUs, **eight processes beat four in
all four revised comparisons**. Doubling from four to eight improved
backlog throughput by 11.9% and whole-drain throughput by 5.2%.
Completion p95 rose from 11.31 to 50.06 ms. For small imports,
[start with four processes at two slots each](../distributed_deployment.md#sizing-hubuum-task-workers).
Test eight when the queue stays full and that delay is acceptable.

This test isolates workers. One API seeded 5,000 protected dry-run
imports of one collection each before workers started. No details or
receipts expired. Each process offered two slots. The deployment
reserved one for internal work. Every run reached its ordinary slot
limit, and each of the eight revised workers completed between 299
and 322 of the 2,500 timed tasks.

| Processes | Ordinary slots | Control tasks/s | Revised tasks/s | Control whole drain/s | Revised whole drain/s | Control completion p95, ms | Revised completion p95, ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 40.41 | 44.10 | 40.79 | 45.15 | 3.59 | 3.36 |
| 2 | 3 | 102.75 | 105.14 | 101.56 | 105.59 | 5.47 | 5.21 |
| 4 | 7 | 161.65 | 158.28 | 155.46 | 154.92 | 11.13 | 11.31 |
| 8 | 15 | 176.69 | 177.05 | 162.10 | 162.98 | 49.52 | 50.06 |

We averaged per-run measurements. Each build ran twice at one and two
processes. We added two more runs per build at four and eight after
both builds slowed in the second pass. The table below retains every
valid result, in tasks/s. Each pair shows control / revised.

| Processes | Pass 1 | Pass 2 | Pass 3 | Pass 4 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 39.04 / 48.77 | 41.77 / 39.42 | — | — |
| 2 | 105.88 / 104.11 | 99.62 / 106.17 | — | — |
| 4 | 175.07 / 172.19 | 139.02 / 122.67 | 169.60 / 174.81 | 162.90 / 163.45 |
| 8 | 179.19 / 187.60 | 165.62 / 153.59 | 178.08 / 182.72 | 183.87 / 184.30 |

The faster build varied at every process count. The revised mean was
2.1% lower at four and 0.2% higher at eight. These runs support a gain
from more processes. They do not establish a consistent gain from the
code change when the queue is already full.

On the revision, the mean completion lock call rose from 2.24 ms at
four processes to 32.07 ms at eight. Completion holds rose from 4.12
to 4.55 ms. At eight processes, writers held the lock for 82% of the
timed interval. Claim request to terminal commit rose from 47.60 to
97.76 ms at p95. Only six of 10,000 timed completions at eight
processes were overtaken by a later request.

The [reader](../../tests/python/support/task_scaling.py) counts the
2,500 successful commits from the 40th percentile up to the
90th, excluding the upper bound. It requires all workers registered
at the start, work from every process and a nonempty queue. Whole
drain runs from the first scheduler call to the last successful
commit. Completion p95 runs from the first completion lock request
to commit.

All 120,000 imports across the 24 valid drains passed checks for
receipt preparation, activation, lease, execution fence and completion.
The clients also verified 12,000 duplicates and 12,000 conflicts.
Seeding returned no HTTP 503s.

## Why the changes help

An ordinary task can keep its ID and receipt after it releases every
capacity charge. The previous admission query still included that row
in its counts and sums. The revised query visits ordinary tasks with a
current ID that have at least one of the following charges.

- Outstanding work counts towards the queue limits.
- A lease counts towards the execution limits.
- Resident input or output counts towards the byte limits.

The same condition applies to the deployment, principal, kind and
collection checks. A partial index on `task_accounting` covers that
set. The counters and byte sizes are nonnegative, so excluded rows
contributed zero to every aggregate. Physical artifact reservations
still contribute through the other branch of `capacity_occupancy`.
The separate reconciliation check still sees unresolved work without
a current task ID. The candidate exclusion, internal limits and order
of rejection reasons stay the same.

The identity trigger used to convert both versions of a task to JSON
and rebuild its references even for a lease update. It now preserves
the old evidence when the submitter, initiator, deleting user,
cancellation requester and discovery metadata all match, including
nulls. The trigger compares the values after earlier triggers run.
It still rejects attempts to change the evidence directly. Inserts,
changes to any reference and rows missing evidence follow the full
capture path. Trusted restores keep their existing checks.

Both changes shorten work inside the existing transactions. The
[receipt locks](task_receipt_writers.md#how-a-claim-can-pass-a-waiting-writer),
revision order, checkpoint publication, recovery and execution fences
stay in place. New PostgreSQL tests isolate each remaining charge and
each identity input. They also exercise a submitter deletion followed
by acknowledgement and an attempt to supply replacement evidence.

## Alternatives tested separately

We tried each change in a fresh disposable database using the control
image. Each pilot ran once. The first four timing columns show means
in milliseconds for seconds 120–240. Replacements include the last
client batch. None of these runs enter the production comparison.

| Pilot | Admission call | Completion call | Admission hold | Completion hold | Retired minus prepared | Replacements |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Extra writer queue | 55.80 | 5.98 | 4.35 | 3.85 | 2,668 | 12,973 |
| Control | 31.97 | 14.78 | 4.24 | 3.81 | 2,051 | 15,665 |
| Reuse identity | 29.92 | 14.11 | 4.18 | 3.64 | 1,880 | 15,570 |
| Filter with index | 27.59 | 13.48 | 3.86 | 3.82 | 1,779 | 15,589 |
| Filter alone | 29.94 | 15.23 | 4.18 | 3.78 | 1,618 | 15,744 |
| Reuse and indexed filter | 28.68 | 13.34 | 3.97 | 3.66 | 1,746 | 15,516 |

The extra queue let only one full retention writer at a time request
the lock shared with completions. It cut the completion call by 60%
in the first wave, but the APIs accepted 17% fewer replacements.
Successful commits fell to 42.78/s in seconds 240–360. We dropped it.

The filter alone had the smallest first-wave gap in this sample.
We kept the index because the admission hold was shorter with it and
the isolated test below showed how the cost grows with retained rows.
The combined pilot cut mean admission and completion calls by 12% and
19% over seconds 120–360. We tested both changes together in the
production image to check the cost of maintaining the index as tasks
change state.

## Cost of the capacity check

In an isolated PostgreSQL 18.7 database, all **4,608** decisions matched
the unfiltered function, including 2,638 approvals and 1,970 rejections.
We varied the candidate across 48 rows, 12 policies and all eight
combinations of the three checks.

Each cell below holds two medians in microseconds. We ran the test
without the index, twice with it, then without it again. The control
column shows the original function in the two indexed runs. Both
functions ran in alternating order with four warmups and 30 measured
rounds per population in each run.

| Current task IDs | Outstanding | Original | Filter alone | Filter with index |
| ---: | ---: | ---: | ---: | ---: |
| 3,000 | 0 | 593 / 610 | 166 / 168 | 26 / 26 |
| 3,000 | 1,000 | 614 / 613 | 304 / 304 | 306 / 304 |
| 10,000 | 10,000 | 2,008 / 1,980 | 1,875 / 1,830 | 1,871 / 1,827 |
| 30,000 | 1,000 | 4,995 / 4,916 | 1,547 / 1,546 | 305 / 307 |

Each outstanding task had 200 bytes of input. The rest had released
all charges. We used 32 principals, ran `ANALYZE` after loading each
population and disabled JIT. The SQL timer excludes index maintenance,
network time and checkpoint work. With 1,000 outstanding tasks, adding
27,000 released rows barely moved the indexed time. The check still
scans charged tasks. With all 10,000 outstanding, it took about 1.85 ms.

## Where to look next

The [checkpoint repository](task_checkpoint_sessions.md#reading-the-clocks)
has a separate lock. In a 120-second first wave the revised API
sessions held it for 84.5 seconds on average and worker sweeps for
30.5 seconds. The control totals were 83.6 and 31.6 seconds. These
are whole sessions counted at completion. A session can straddle the
window, so their sum only approximates occupancy.

Of the revised API total, 22.8 seconds went to opening the session
under lock, 22.3 to capturing a checkpoint and 24.4 to publishing it.
Activating both previously covered and newly published requests took
14.8 seconds. The next experiment should separate the cost of reading,
capturing and publishing a checkpoint from the number of publications
per replacement. Check the time to make replacements ready and mean
receipt occupancy alongside successful commits. A faster drain by
itself can increase the number of receipts clients need to replace.

## Reproduction

Use the [shared expiry profile](task_scaling.md#start-with-the-shared-expiry-wave)
and [worker setup](task_claim_overlap.md#how-to-reproduce-the-comparison).
Both builds start from `681e655a` and include the
[shorter import transaction](task_import_completion.md) and
[receipt writer changes](task_receipt_writers.md). The revision adds
only the capacity and identity changes above to the PostgreSQL
migration. **Rebuild intermediate Project 3 databases** before testing
a different build. The supported upgrade from v0.0.27, rollback and
reapplication passed on PostgreSQL 18.7.

Each deployment used a new PostgreSQL 18.7 database with four CPUs and
4 GiB on a 14-CPU Docker VM. Every application container had two CPUs,
512 MiB and eight connections. We used the same benchmark binary,
driver and [PostgreSQL probe](../../crates/hubuum-storage-postgres/src/scale_benchmark/task_scaling.sql)
throughout. The [measurements](task_admission_contention.json) include
build and patch hashes, settings, per-run totals, lock timings and SQL
results. Keep the raw deployments, keys and request logs private.

Build the production images with both TLS features. Run the control
then the revision, then reverse the order, using fresh directories.
The shared tests use container snapshots and omit host measurements.
They are diagnostic runs outside P6 acceptance.

```bash
image=hubuum-server:task-785-wave
out=target/expiry-wave-1
python3 -I -S tests/python/run.py integration task-retention \
  --trace-retention-locks --image "$image" --profile shared \
  --container-snapshots --sample-checkpoint-sessions \
  --scale-binary target/release/hubuum-scale-benchmark \
  --refill-max-batch 1000 --timeout 3600 --steady-seconds 360 \
  --output-directory "$out"
python3 -I -S tests/python/run.py integration task-scaling \
  --retention-run "$out/run-1" --output-directory "$out-analysis"
```

Run the worker test separately. Use eight, four, two and one processes
with the control first at each count. Reverse both orders. For the
extra comparisons run four then eight with the control first, then
eight and four with the revision first.

```bash
python3 -I -S tests/python/run.py integration task-scaling \
  --image "$image" --worker-processes 8 --slots 2 --seed 5000 \
  --workload small --runs 1 --output-directory target/expiry-workers-8
```

## Incomplete or invalid runs

One additional control deployment stopped when 181 of 1,000 fresh
requests in a batch returned HTTP 429. Eight API settlements timed out
waiting for a database connection just before the burst. The logs do
not establish the cause of the refusals. A worker reported one task
interrupted during shutdown. The failed deployment never finished
cleanup. It is excluded from the four complete runs, so the reported
HTTP rates describe completed deployments only.

One combined pilot drained all 26,000 tasks but recorded a lease mark
785 µs after its commit. A one-process control drain recorded a lock
return 616 µs after its commit during seeding. The reader rejected
both timelines.

In one eight-process revised drain the last worker joined after 2,147
completions, past the 2,000-commit cutoff. The latest registration
among valid drains came after 1,948 completions. The scaling figures
describe a full roster. Startup contention can delay a scale-out.

We retained all four failed deployments and repeated only the
affected cases with unchanged settings.
