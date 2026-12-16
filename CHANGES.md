# Changes

## Version 1.1.5

* Reduce the size of the release by about 1.8 MB: depend on `prometheus-metrics-exposition-textformats` instead of `prometheus-metrics-exposition-formats`, and exclude the latter from `micrometer-registry-prometheus`. The removed jar bundles about 730 shaded protobuf classes that ecChronos does not use, as `/metrics` only serves the Prometheus text and OpenMetrics formats, which are unchanged. The Prometheus protobuf format is not available, and asking the registry for it fails with `UnsupportedOperationException`

## Version 1.1.4

* Reject a repair `interval` of 0 or less in `ecc.yml` and `schedule.yml`, instead of repairing the table continuously. Use `enabled: false` to disable repair of a table - Issue #2029
* Run the tests on JDK 25 and Cassandra 6.0 in CI. JDK 25 runs the unit tests and the Standalone, Topology, Jolokia Python and Jolokia Python PEM integration suites against Cassandra 6.0, and the same integration suites run on JDK 21 against Cassandra 5.0. `scripts/run-ci.sh` gets the option `--cassandra` to run the suites against another Cassandra version. Cassandra 6.0 is only tested with this subset and with an alpha version, see COMPATIBILITY.md - PR #2037
* Fix the test cluster for Cassandra 6.0: ecChronos ignores the `system_metrics` keyspace in the schema refresh, and the test image sets the authenticator and the authorizer in the nested format Cassandra 5 and later write, whether or not `class_name` is followed by a space - PR #2037
* Validate the `connection.threadPool` settings in `ecc.yml` when the configuration is loaded. An invalid `corePoolSize`, `maxPoolSize` (below 1 or below `corePoolSize`) or `keepAliveSeconds`, or an explicit null, now fails with a message that names the property and the value, instead of crashing startup later with an empty `IllegalArgumentException`. A `queueCapacity` of zero or less still disables queueing, which is now documented in `ecc.yml` - Issue #1993
* Add repair type `PRIMARY_RANGE` (`primary_range` in the configuration, `-r primary_range` in ecctool and `repairType=PRIMARY_RANGE` in the REST API) for scheduled and on-demand repairs. Every managed node runs a full repair of all its primary ranges in one repair session, like `nodetool repair -pr`, so repairing all nodes covers the ring once. `size_target` does not apply. It takes the same single slot table lock as incremental repair, so the two never run on a table at the same time, plus a single slot lock per datacenter involved, named so it does not collide with the vnode datacenter lock. `repair.lock_type` does not apply and it is not coordinated with vnode repair. The last successful run is recorded in `ecchronos.repair_history` as rows typed `PRIMARY_RANGE`, which the repair state of vnode repair skips explicitly (new `RepairHistoryProvider.lastSuccessfulRepair`). A table without such a row is taken for a new table, as for vnode repair, so its first repair waits for `initial_delay`. Scheduled primary range repair raises the `REPAIR_WARNING` and `REPAIR_ERROR` alarms at `repair.alarm.warn` and `repair.alarm.error`, with the source `PRIMARY_RANGE_ELAPSED` so they are separate from the vnode alarms of the same table, and ceases them when a repair has succeeded. Not for mixed-version clusters, older versions fail to list on-demand repairs while a `PRIMARY_RANGE` row exists - Issue #2005
* Add repair type `ALL_REPLICATED_RANGES` (`all_replicated_ranges` in the configuration, `-r all_replicated_ranges` in ecctool and `repairType=ALL_REPLICATED_RANGES` in the REST API) for scheduled and on-demand repairs. Every managed node runs one full repair session of every range it replicates, with the replicas in all datacenters (`primaryRange=false`, no `ranges` or `hosts`), so a table can be repaired from one ecChronos instance by running it on nodes that together replicate every range of the keyspace. A range is repaired once for every managed node that replicates it, so it costs up to the replication factor times the work of `PRIMARY_RANGE` on all nodes. A range that no managed node replicates is not repaired, and a warning naming the keyspace is logged when a job is created or an on-demand repair is requested. It takes the same locks as `PRIMARY_RANGE`, so the two exclude each other per table and per datacenter, and it records its own history rows typed `ALL_REPLICATED_RANGES`, which the repair state of vnode repair skips, and its own alarms with the source `ALL_REPLICATED_RANGES_ELAPSED`. `size_target` and `repair.lock_type` do not apply. Not for mixed-version clusters, older versions fail to list on-demand repairs while an `ALL_REPLICATED_RANGES` row exists - Issue #2020
* Add the options `datacenters` and `random_datacenters` to repair type `ALL_REPLICATED_RANGES`, in the `repair` section of `ecc.yml` and per table in `schedule.yml`, to repair some of the datacenters a table is replicated to. `datacenters` is a list of datacenters and `random_datacenters` is a number of datacenters that is selected at random, for each repair, among the ones the table is replicated to. At most one of them can be set, and only for `repair_type: all_replicated_ranges`. They are sent to Cassandra as the `dataCenters` repair option, the datacenter of the node that runs the repair is always included, and only the datacenters a repair involves are locked. A configured datacenter that the table is not replicated to is left out, and a warning names it. Repairs that are run on demand use the settings of `ecc.yml`, unless the request gives datacenters of its own, with `--datacenters` or `--random_datacenters` in `ecctool run-repair` or the `dataCenters` or `randomDataCenters` parameter of the REST API, which replace both options. They are only valid with `-r all_replicated_ranges` (otherwise a 400 response) and are kept in memory, so a repair that is restarted by ecChronos continues with the settings of `ecc.yml` - Issue #2023
* Add the option `single_session_locks_per_datacenter` to `lock_factory.cas` in `ecc.yml`, the number of slots of the datacenter locks that the repair types `PRIMARY_RANGE` and `ALL_REPLICATED_RANGES` take. It is 1 by default, which is how it was, so one such repair runs per datacenter at a time, and a higher value lets repairs of different tables run in a datacenter together. The table lock keeps one slot, so two repairs of a table still exclude each other. All instances managing a cluster must use the same value. It can be changed at runtime with `ecctool config --single-session-locks-per-datacenter` and the key `single_session_locks_per_datacenter` of `PATCH /repair-management/v2/config`, for the instance and until it is restarted - Issue #2035
* Reject repair size targets that exceed the maximum signed 64-bit byte count after unit conversion.
* Fix flaky Jolokia agent download in cassandra-test-image: use repo1.maven.org instead of search.maven.org and retry curl on transient failures - Issue #1996
* Add `ecctool get-logging-level` and `ecctool set-logging-level` to read and change log levels of a running agent without restarting it, similar to `nodetool getlogginglevel`/`setlogginglevel`. Backed by new REST endpoints `GET /repair-management/v2/logging`, `GET /repair-management/v2/logging/{logger}` and `PUT /repair-management/v2/logging/{logger}` with body `{"level": "<level>"}`, applied through Spring Boot's LoggingSystem so the change also propagates to java.util.logging (embedded Tomcat). The level is one of TRACE, DEBUG, INFO, WARN, ERROR, OFF, or `reset` to clear the explicit level so the logger inherits again; `ROOT` can be read and set. An invalid level or logger name is rejected with a clear error and no change. Changes are in memory only and are lost on restart, apply to a single agent (select it with `--url`), and are unrestricted like the other REST endpoints, so a very verbose level such as TRACE on a busy agent can fill the disk - Issue #1999
* Fix NodeWorkerManager.removeNode() permanently pausing the node-worker pool: it called ThreadPoolTaskExecutor.stop(Runnable), which is the SmartLifecycle stop-with-callback and pauses the whole executor (nothing ever resumes it), and it also left the removed node's worker thread blocked in its event queue occupying a pool slot. After the first node removal (driver topology event or the periodic node reconciliation), every node added later got a worker that never ran, so it received no repair schedules and nothing was logged. The manager now keeps each worker's Future and cancels (interrupts) only that node's worker on removal, which ends the worker and returns its thread to the pool; the pool is never paused - Issue #1992
* Make repair type dispatch explicit and exhaustive: the places that select behavior by repair type (scheduled and on-demand job creation, repair group tasks and token range state of cluster-wide on-demand jobs) are now `switch` expressions without a default, so adding a `RepairType` value is a compile error until every dispatch point handles it, instead of silently being treated as vnode. Also make on-demand job listing skip (and log at INFO) a status row with a repair type this version does not know, instead of failing the whole listing, and document how to add a repair type and that `lock_type` does not apply to incremental repair. No change in behavior for existing repair types - Issue #1989
* Make the integration test cluster subnet configurable via ECC_TEST_NET_PREFIX in cassandra-test-image/src/main/docker/.env (default 172.24.0) - Issue #1990
* Fix a job whose tasks cannot be made, for example because the replicas of its table cannot be read, being tried again on every scheduler pass, starving the jobs after it on the node and being shown as the running job. The job is now skipped for a backoff that doubles for every failure in a row, up to 32 times the usual backoff, while the other jobs of the node run, and the failure is counted by the new metric `ecc.job.iterator.failures`. A job that is not run for a pass is no longer shown as running - Issue #2030
* Fix `RepairConfiguration.newBuilder(from)` not copying `targetRepairSizeInBytes` and `ignoreTWCSTables`, so a copy got the defaults and was not equal to the original. No behavior change was found, as nothing reads the two fields from a copied configuration (only used for on-demand jobs). `targetRepairSize` is also added to `RepairConfiguration.toString()` - Issue #2028
* Remove the Guava dependency. What was used is replaced by the JDK or by small helpers in `utils`: `OrderedCollections` for immutable sets and maps that keep their order, `AbstractIterator`, `NamedThreadFactory` and the annotation `VisibleForTesting`. `ReplicationState`, `VnodeRepairState` and the repair history interfaces of `core` and `data` now use `Set` and `java.util.function.Predicate` instead of the types of Guava, which is a change of the module API for other code that implements or calls them. Checkstyle refuses imports of `com.google.common`. The release is about 3 MB smaller - Issue #2054

## Version 1.1.3

* Route embedded Tomcat's java.util.logging output through SLF4J/logback so it shares the ecChronos log format and is controlled centrally by logback.xml, instead of bypassing logback and printing in java.util.logging's default two-line SimpleFormatter style. A jul-to-slf4j bridge is installed at startup (SLF4JBridgeHandler) and a logback LevelChangePropagator keeps the java.util.logging levels in sync so suppressed records are dropped at the source. Routine connector/TLS certificate startup chatter (AbstractEndpoint.logCertificate, emitted at INFO) is quieted by defaulting org.apache.tomcat/org.apache.catalina/org.apache.coyote to WARN, while genuine Tomcat warnings and errors are still logged
* Write a version/commit header at the top of each ecChronos log file, including every file created on rotation, so an archived log can be attributed to the exact build that produced it. A custom logback layout (VersionLogbackHeaderLayout) emits `# ecChronos <version> (commit <sha>) - log opened <timestamp>` for the INFO/DEBUG/TRACE rolling file appenders, falling back to `unknown` when the build metadata is absent. Also rename the build-filtered version resource to the unique name ecchronos-version.properties to avoid a classpath collision with version.properties shipped by third-party jars (jolokia, equalsverifier), which could otherwise cause the version endpoint and log header to report `unknown`
* Log the ecChronos agent version and the git commit it was built from at startup, and extend the version REST endpoint and `ecctool version` output to include the abbreviated build commit SHA (client and connected node), so a running agent and CLI can be traced back to an exact build; the commit is resolved at build time via the git-commit-id Maven plugin and degrades to `unknown` when built without a .git directory or run from source
* Flatten ScheduledJobQueue to a single job list that produces exactly one sorted snapshot per scheduler pass, removing the vestigial EnumMap<Priority, PriorityQueue> and its per-priority snapshot copy (the heaps were effectively re-sorted every pass because the ordering key is wall-clock dependent). This roughly halves per-pass allocation on the scheduler hot path (measured ~25-33% reduction in the full production iterator path, ~52-60% for the queue's own allocation, scaling with job count) while preserving selection order and the add/remove/deschedule thread-safety and no-double-finishJob contracts. Ordering uses the per-pass-frozen priority key introduced in #1904 - Issue #1903
* Proactively rebuild JMX/Jolokia connectors on client-certificate rotation: a scheduled watcher (JmxCertificateWatcher, modeled on CRLFileManager) polls the JMX TLS certificate/key/CA files and, on an on-disk change, invalidates the managed JMX connectors so the next JMX call reconnects with the new certificate - pre-empting the single certificate_expired handshake failure + error log that the reactive fix (#1960) would otherwise absorb. Reconnection stays lazy (no global JVM-property mutation under live load, no concurrency hazard with in-flight calls); the watcher is only active when JMX TLS is enabled with PEM certificates; the #1960 reactive invalidation remains the backstop. Poll interval configurable via connection.jmx.certificateWatchIntervalInSeconds (default 300) - Issue #1961
* Unify the Jolokia java.net.http.HttpClient construction behind a single shared builder (JolokiaHttpClientBuilder in the connection module) used by both the notification channel (JolokiaHttpClient) and the JMX adapter channel (ManagedJolokiaHttpClientFactory), so the cross-cutting HTTP settings (HTTP/1.1 pin, connect timeout, SSLContext injection, Expect:100-continue decision) are defined once instead of maintained - and previously drifting - in two places. The SSLContext source stays per channel by design (notification: reloadable CertificateHandler; adapter: connect-time Configuration key/trust stores, since the ServiceLoader-instantiated SPI builder cannot receive a CertificateHandler); this asymmetry is documented in code. Refactor only, no behavioural change: both clients remain HTTP/1.1 with Expect:100-continue off and each keeps its own extras (notification: executor + TLS session tuning; adapter: followRedirects/cookie/priority) - Issue #1972
* Gate the periodic per-table on-disk size fetch (TableStorageStates / the liveDiskSpaceUsed JMX call on the TableStateUpdater thread) on whether target_repair_size (size_target) is configured, instead of on statistics.enabled. Its only consumer is size-target sub-range splitting, and no metric uses table size. Behaviour fix: with statistics disabled, target_repair_size splitting now works (previously it was silently disabled); with statistics enabled but no size_target configured anywhere, the per-60s size fetch per (table, node) no longer runs (avoiding pure overhead and an extra JMX call site). size_target may be set globally (ecc.yml) or per-table (schedule.yml); a size target on a disabled table is ignored - Issue #1968
* Downgrade the benign best-effort Jolokia notification-listener removal failure from ERROR to DEBUG in JolokiaHttpClient.removeJolokiaNotification: a failed listener removal is swallowed (the repair outcome is unaffected) and the short-lived listener is reaped by Jolokia's own TTL, so a transient transport failure here no longer produces misleading ERROR-level noise under concurrent load (cf. #1473 / #1549). Log-level change only, no behavioural change - Issue #1962
* Remove duplicate cipher suite configuration in ReloadingCertificateHandler: cipher suites were applied twice (via SSLEngine.setEnabledCipherSuites and via Netty's SslContextBuilder.ciphers); the javax call is removed and SslContextFactory remains the sole configuration point - Issue #1002
* Take ownership of the Jolokia JMX adapter HTTP transport via a custom org.jolokia.client.spi.HttpClientBuilder (registered through META-INF/services): disable Expect:100-continue on the adapter requests (removing the intermittent "HTTP error 100" class of repair failures at the source, cf. #1549/#1473), pin the adapter HTTP client to HTTP/1.1 explicitly regardless of Jolokia library defaults (cf. #1964), and build a managed java.net.http.HttpClient + SSLContext from the connection's TLS material so the adapter client/SSLContext lifecycle is owned by ecChronos rather than governed solely by process-global jolokia.* system properties; a fresh client is produced on each connect so certificate rotation is picked up on reconnect (cf. #1960) - Issue #1970
* Pin the Jolokia HTTP client to HTTP/1.1 instead of letting the JDK HttpClient default to HTTP/2. HTTP/2 is negotiated over TLS via ALPN, and TLS-terminating proxies placed in front of the Jolokia agent may terminate TLS without advertising ALPN, leaving the client unable to agree on HTTP/2 so notification requests fail or return no usable response. Jolokia's HTTP API gains nothing from HTTP/2, so HTTP/1.1 is forced to match what such proxies forward to the backend - Issue #1964
* Fix repairs staying blocked after an on-disk TLS certificate rotation: the JMX/Jolokia connector pins its SSL context at creation time and was never rebuilt, so once the old certificate expired every repair JMX call failed at the TLS handshake (certificate_expired) indefinitely. A handshake/TLS failure (SSLException, including SSLHandshakeException) is now treated as a stale connection and invalidates the connector, so the next JMX call rebuilds it with the current certificate - Issue #1960
* Bound the cold-start repair-history readback to a configurable number of repair intervals (repair.history_lookback_intervals, default 2) uniformly for vnode and incremental repairs, instead of reading the full 30-day history lookback per (table, node) at startup; 0 disables history-based priming (tables honor initial_delay). A warning is logged at startup when initial_delay is shorter than repair_interval - Issue #1952
* Fix repair-history lookback being double unit-converted at startup, which produced an astronomically large window that underflowed to a negative start time and matched no rows; ecChronos then treated every table as never-repaired and waited out initial_delay instead of resuming from history. The lookback is now used as-is (milliseconds), and the query start time is clamped to >= 0 as a safeguard - Issue #1950

## Version 1.1.2

* Cache the set of replicated tables in ReplicatedTableProvider and refresh it only on schema/topology changes instead of recomputing on every call: this stops the per-60s node x keyspace recomputation on the table-size updater's hot path and the repeating "Keyspace ... not replicated by node" WARN flood (now a single consolidated line at most once per refresh, at a lower level) - Issue #1944
* Fix per-node table sizes clobbering each other on a multi-node instance: TableStorageStatesImpl replaced its entire per-node size map on every update, so only the last-updated node was retained and getDataSize returned 0 for all others; it now stores sizes per node independently and getDataSize is side-effect free - Issue #1941
* Fix the periodic table-size updater permanently dying on any non-IOException: the fixed-rate task now guards its whole body (and each per-node update) so a single unexpected exception no longer suppresses all future runs and silently freezes table-size tracking until restart - Issue #1940
* Fix the standalone agent re-repairing already-repaired tables far below the configured interval: a repair that started before the current repair-state snapshot but finished after it was dropped from the history iteration window (bounded on the repair start time), so its vnode repairedAt never advanced; the window lower bound now includes a lookback margin so such completions are observed - Issue #1930
* Enable DEBUG logging for ecChronos by default, written to ecc.debug.log; third-party libraries and the console/ecc.log output remain at INFO. Also add a disabled-by-default TRACE file appender (ecc.trace.log) with inline instructions for enabling it when investigating issues
* POST Jolokia notification register/remove commands to the base Jolokia endpoint (/jolokia/) instead of /jolokia/notification so JMX notification registration keeps working with Jolokia 2.6.4+, which rejects POST requests carrying any path info with HTTP 400 and an empty body; the trailing slash keeps nginx-fronted (PEM/TLS) setups with a /jolokia/ location prefix working too. Without this repairs hang because the progress listener can never be registered - Issue #1927
* Set the Content-Type: application/json header on Jolokia notification register/remove POST requests so JMX notification registration keeps working with Jolokia 2.6.4+, which only parses request bodies when a proper Content-Type is present; without this repairs hang because the progress listener can never be registered - Issue #1927
* Log a warning for unknown properties in configuration files (ecc.yml, security.yml, schedule.yml) instead of silently ignoring them, helping operators catch typos and obsolete options; parsing still succeeds so there is no behavior change at startup - Issue #1916
* Create repair schedules for a newly added node without requiring an ecChronos restart - Issue #1754
* Exit ecctool quietly instead of printing a BrokenPipeError traceback when its output is piped to a reader that closes early (e.g. head, grep, less) - Issue #1906
* Fix a latent scheduler crash where the job sort could throw "Comparison method violates its general contract" (TimSort) because the comparator read wall-clock time during the sort; the per-node pass now freezes each job's time-dependent priority once and sorts on the stable key - Issue #1904
* Add 'ecctool version' subcommand showing the ecctool client version and the connected ecChronos node's version, with graceful degradation when the node is unavailable - Issue #1900
* session-scoped distributed locks serialize repairs - Issue #1890
* Stagger each managed node's first scheduler pass at startup across one run interval so all nodes do not refresh repair state and contend for locks simultaneously (startup only; runtime-added nodes unchanged) - Issue #1897
* Do not report a false repair-task failure when the repairAsync response is lost in transit (for example a Jolokia HTTP 100): classify the transport glitch as transient, and for incremental repairs discover and await the already-started session instead of re-triggering an overlapping repair - Issue #1892
* Retry on-demand repair tasks that fail transiently (for example a JMX request failure) instead of failing the whole job, with configurable attempts and backoff (on_demand_retry, default 3 attempts) - Issue #1848
* Add configurable request timeout to ecctool (default 30s, overridable via --timeout or ECCTOOL_TIMEOUT_SECONDS) - Issue #1804
* Add ecctool metrics subcommand - Issue #1864
* Optimize the lock-resource hot path (avoid String.format in RepairResource) and add scheduler saturation observability metrics (refresh rate/duration, pass-within-window ratio, lock success rate/latency, and a schedule-falling-behind warning) - Issue #1854
* Back off adaptively on repeated lock CQL timeouts and distinguish ecChronos client saturation from Cassandra unavailability in logs and metrics - Issue #1852
* Add CPU/cgroup-aware scheduler concurrency: cap TaskExecutor threads via scheduler.max_concurrency (also tunable at runtime through the config REST API / ecctool) and warn at startup when managed-node count greatly exceeds available CPUs - Issue #1850
* Self-heal nodes_sync entries using heartbeats and TTL, and surface not-recently-refreshed nodes as stale in state output - Issue #1826
* Reduce scheduler CPU usage by skipping repair-state refresh for jobs that cannot run this pass and decoupling the refresh throttle from the scheduler run interval - Issue #1851

## Version 1.1.1

* Fix schedules/repairs REST endpoints hanging indefinitely when a JMX metric fetch stalls - Issue #1839
* Add manual ecctool and REST commands to list and fail hung incremental repair sessions across managed nodes - Issue #1833
* Automatically recover from hung incremental repair sessions by cancelling stalled sessions on their coordinator (opt-in, runtime-tunable, disabled by default) - Issue #1825
* Fix incremental repair falsely reported COMPLETED when the Cassandra session aborts without repairing data - Issue #1811
* Confirm incremental repair advanced repaired state before reporting success - Issue #1812
* Warn when incremental repairs repeatedly report success without advancing repaired state - Issue #1812
* Scope repair session termination to the affected node instead of aborting repairs across all managed nodes - Issue #1815
* Extend repaired-state confirmation to on-demand incremental repair - Issue #1814
* Resume scheduled repairs automatically after a run policy is cleared instead of leaving them BLOCKED until restart - Issue #1821
* Report OVERDUE/LATE before BLOCKED so repair lag is not masked in status output - Issue #1822

## Version 1.1.0

* Upgrade ecChronos to Spring Boot 4 - Issue #1711
* Add JSON output format for ecctool state - Issue #1739
* Fix repair jobs stuck ON_TIME when Jolokia returns empty body due to transient network issues - Issue #1740
* Fix Jolokia JMX connection health check always returning true for stale connections - Issue #1764
* Support runtime configuration of maxWaitTimeInMinutes via ecctool config - Issue #1783
* Incremental Repair does not works properly - Issue #1777
* Fix incremental repair lock granularity allowing concurrent repairs of the same table - Issue #1805
* Jolokia MbeanServer check makes ecctool gets stuck - Issue #1799

## Version 1.0.6

* Bump dependency versions - Issue #1723

## Version 1.0.5

* Bump Spring Boot to 3.5.16 and override Tomcat embed to 10.1.56 to fix CVE-2026-53434 - Issue #1706

## Version 1.0.4

* Throttle refreshState() per job to prevent RepairStateSnapshot accumulation under adaptive rescheduling - Issue #1685
* Exclude spring-boot-starter-logging from distribution - Issue #1687
* Remove springdoc runtime dependency from packaged distribution - Issue #1686
* Fix stale Jolokia connection after Cassandra pod recreation - Issue #1682

## Version 1.0.3

* Fix schedule discovery failure during DC upgrade never retried - Issue #1670
* Fix orphaned HttpClient thread/exchange leak on TLS cert reload - Issue #1662
* Fix repeated refreshState() in batched lock session causing snapshot accumulation - Issue #1661

## Version 1.0.2

* Fix TLS certificate hot-reload for Jolokia HTTP client - Issue #1657
* Add resource-level blocking gate to serialize overlapping lock acquisition - Issue #1643
* Add local lock gate to eliminate intra-instance CAS contention - Issue #1640
* Add runtime configuration of scheduler parameters via ecctool - Issue #1638
* Implement Batched Lock Acquisition Strategy to Improve Repair Throughput in Large Clusters - Issue #1618
* Add javax.net.ssl.sessionCacheSize=50 to jvm.options to bound Jolokia SSL sessions - Issue #1626

## Version 1.0.1

* Enable removeOnCancelPolicy on RepairHangMonitor shared executor - Issue #1621
* Fix lambda snapshot capture in RepairStateImpl preventing GC of old snapshots - Issue #1622
* Fix SSLSessionImpl accumulation: apply cache bounds to JVM default SSLContext and cache instance - Issue #1620
* Fix RepairStateSnapshot retention by decoupling RepairGroup from snapshot object graph - Issue #1616
* Set HttpClient keepalive timeout to 5s to prevent connection pool memory growth - Issue #1614
* Add MaxMetaspaceSize and ReservedCodeCacheSize to jvm.options - Issue #1610
* Fix native memory leak: replace per-task executor with shared pool in RepairHangMonitor - Issue #1611
* Add -Xss512k to jvm.options to limit thread stack memory - Issue #1608
* ecctool run-repair now displays actual error message from REST API on failure - Issue #1603
* Implement Lazy Repair State Updates in RepairStateImpl - Issue #1585
* Bound SSL session cache to prevent unbounded SSLSessionImpl growth - Issue #1601
* Fix HTTP Exchange Retention and Resource Leaks in JolokiaNotificationController - Issue #1583
* Reduce Memory Footprint of VnodeRepairState - Issue #1586
* Avoid Repeated Gauge Registration in TableRepairMetricsImpl - Issue #1584
* Pre-size LinkedHashMap Allocation in VnodeRepairStatesImpl.Builder - Issue #1587
* Optimize VnodeRepairStatesImpl combineWithRepairedAt Allocations - Issue #1582
* Implement ReplicaSet Interning for VnodeRepairState Instances - Issue #1581
* Implement Flyweight Caching for LongTokenRange Instances - Issue #1580
* Deprecate JMX Port Discover to use port field in ecc.yml - Issue #1578
* Refactor DistributedJmxBuilder to Reduce Cyclomatic Complexity - Issue #1573

## Version 1.0.0

## Version 1.0.0-beta7

* Add per-node JMX operation serialization to prevent HTTP errors under concurrent load - Issue #1560
* Fix job status incorrectly changing to BLOCKED on lock contention backoff - Issue #1548
* On-Demand Repairs Stuck in IN_QUEUE at 100% Due to Re-Scheduling Loop, Blocking New Repairs - Issue #1553
* HTTP errors in logs with shared HttpClient under concurrent load - Issue #1549
* Improve memory management - Issue 1539
* Remove sufficientNodesForLocking pre-check and catch driver exceptions instead - Issue #1468
* Improve "Running Task" log message to reduce noise and add repair progress context - Issue #1470

## Version 1.0.0-beta6

* Lock improvments - Issue #1534
* Remove Rejections from OnDemandJobs - Issue #1529
* Change default value for locks_per_resource to 3 - Issue #1532
* Add JVM and system metrics via Micrometer binders - Issue #1530

## Version 1.0.0-beta5

* Add -XX:+ExitOnOutOfMemoryError in jvm.options - Issue #1520
* Rethrow is OOM is root cause in DistributedJmxProxyFactoryImpl - Issue #1520
* Recomended general improvments - Issue #1489
* Don't log unexpected error when updating reoair config for a new node - Issue #1487
* Make HangPreventingTask check actual repair status - Issue #1501
* Repair non-system keyspaces with names begining with system - Issue #1486
* Repair schedules in LATE/OVERDUE status - Issue #1479
* Process multiple jobs per scheduler tick to improve throughput - Issue #1479
* Add host id to alarms - Issue #1491
* Fix alarm not raised when CQL session is broken - Issue #1477
* Intermittent Jolokia Communication Failures Cause Ecchronos to Incorrectly Mark Repairs as Failed - Issue #1473
* Reduce log noise: downgrade "Node not managed by local instance" messages from INFO to DEBUG - Issue #1469

## Version 1.0.0-beta4

* Repair schedules not updated when cluster topology changes (scale-out/scale-in) - Issue #1460
* Return default values if schema changes in Cassandra have not been completed - Issue #1458
* Jolokia connection does not reload certificates after expiry - Issue #1441
* Catch exception from older versions of Jolokia Agents - Issue #1440
* Rework the i, n, and j flags to keep backward compatibility - Issue #1430
* Add missing error messages in ecctool - Issue #1431

## Version 1.0.0-beta3

* Jolokia connection fails when TLS is enabled - Issue #1415
* Log yaml config at startup
* Improve concurrency in IpTranslator
* Create DatacenterAware Integration tests with Multi Agent setup - Issue #1382
* Strip port number from internal ip address in IpTranslator
* Fix stale JMX connections when a node restarts with a new IP address - Issue #1400
* Reftresh translation map in IpTranslator if maping is missing - Issue #1393
* Refactor Test Infrastructure to Support Multiple ecChronos Agent Instances - Issue #1371
* Migrate old test strategy to use containers instead of in host process - Issue #1349
* Add JSON output and columns filtering - Issue #1225
* Add extra exceptions to be caught for Jolokia jmx extensions - Issue #1324
* Ensure Jolokia connection does not hang forever during connection - Issue #1337
* Add Configurable Option to Disable TLS Hostname Verification in JMX/Jolokia Connections - Issue #1333
* Add ignore-unreplicated-keyspaces to avoid nothing to repair error message - Issue #1323

## Version 1.0.0-beta2

* Fix nullpointer issues in IpTranslator
* Make sure to close CqlSessions if can't get a fully working connection to the cluster
* Add option to translate broadcastRPCAddress to RPCAddress for jmx connections - Issue #1283
* ecChronos remains in not running status - Issue #1301
* On-demand repair fails with ERROR status instead of being blocked when repairs are disabled - Issue #1289

## Version 1.0.0-beta1

* Add runDelay and healthCheckInterval parameters to tune the repair connection durinbg repairs - Issue #1281
* Fix MalformedURLException for IPv6 addresses - Issue #1264
* Add timeout config option - Issue #1279
* Add Rejections sub-command - Issue #1015
* Investigate Creation of a REST Endpoint to Disable Repairs at DC Level - Issue #1009
* JMX Connection Using PEM Certificates Not Always Successful - Issue #1277
* Add Resolve Reverse DNS Logic to Jolokia Notification Controller - Issue #1262
* Add PEM Certificate Support for Jolokia TLS Configuration - Issue #1153
* Enable alarms in ecchronos agent - Issue #1108
* Add statistics configuration and metrics implementation - Issue #1191
* Restore retryPolicy location in ecc.yml to maintain backward compatibility - Issue 1180
* An invalid node id should throw a useful exception - Issue #1199
* Manual repair to obey disabled tables - Issue #1109
* Resolve initial contact points at each connection attempt - Issue #1178
* Remove DatacenterAwarePolicy - Issue #1128
* Run Repair --all Fails With "Repair Request Failed" in DatacenterAware Mode - Issue #1158
* Separate Lock Failure Cache by Node to Prevent Cross-Node Lock Blocking - Issue #1159
* On-demand repair jobs in multi-agent environments may be executed by the wrong agent - Issue #1146
* ecchronos manual repairs via ecctool should obey the ignore_twcs_tables flag - Issue #1107
* Fail During Repair with Custom Jolokia Port - Issue #1149
* Create Integration Tests Using the New Jolokia Functionality - Issue #845
* ClassCastException when using Jolokia for JMX metrics retrieval - Issue #1126
* ecc.sh in evolved ecchronos uses old SpringBooter package reference - Issue #1123
* ecctool with node and keyspace gives an error -Issue #1055
* REST Interface to provide list of nodes - Issue #1045
* Fix REST interface only shows the schedules for the last table added - Issue #1030
* Enable Multithreading Support in the EcChronos Agent for Node Operations - Issue #959
* Modify ecctool to Allow Repairs to be Created Without Requiring a Node ID - Issue #903
* Create ecchronos-binary Module with ecctool for Interacting with the ecChronos REST API - Issue #867
* Update TestContainers Template to Enable or Disable Jolokia in Cassandra - Issue #844
* Reconcile Jolokia Notification Listener Implementation with RepairTask - Issue #831
* Introduce REST Module for Scheduling and Managing Cassandra Repairs - Issue #771
* Create On Demand Repair Job on Agent - Issue #775
* Modify DistributedNativeConnectionProvider to Return a Map<UUID, Node> - Issue #778
* Bump Spring, Tomcat, Jackson and other dependencies to Remove Vulnerabilities in Agent - Issue #776
* Add Locks In SchedulerManager - Issue #768
* Cassandra-Based Distributed Locks - Issue #741
* Create New Repair Type Called "VNODE" - Issue #755
* Create ReplicaRepairGroup Class for Grouping Replicas and Token Ranges - Issue #721
* Hot Reload of Nodes List - Issue #699
* Investigate Creation of RepairScheduler and ScheduleManager - Issue #714
* Implement ScheduledJobQueue for Prioritized Job Management and Execution - Issue #740
* Implement RepairGroup Class for Managing and Executing Repair Tasks - Issue #738
* Create IncrementalRepairTask Class - Issue #736
* Implement ScheduledRepairJob, ScheduledJob and ScheduledTask for Automated Recurring Task Scheduling in Cassandra - Issue #737
* Create RepairTask Abstract Class to Handle Repair Operations - Issue #717
* Create ReplicationState and ReplicationStateImpl Class for Managing Token-to-Replicas Mapping - Issue #722
* Create a RepairHistory to Store Information on Repair Operations Performed by ecChronos Agent - Issue #730
* Generate Unique EcChronos ID - Issue #678
* Create RepairConfiguration class for repair configurations - Issue #716
* Create DistributedJmxProxy and DistributedJmxProxyFactory - Issue #715
* Create a New Maven Module "utils" for Common Code Reuse - Issue #720
* Implement ReplicationStateImpl to Manage and Cache Token Range to Replica Mappings - Issue #719
* Implement NodeResolverImpl to Resolve Nodes by IP Address and UUID - Issue #718
* Specify Interval for Next Connection - Issue #674
* Retry Policy for Jmx Connection - Issue #700
* Update Architecture and Tests Documentations to Add the Agent Features and The cassandra-test-image - Issue #707
* Enhance Test Infrastructure by Adding Cassandra-Test-Image Module With Multi-Datacenter Cluster and Abstract Integration Test Class - Issue #706
* Investigate Introduction of testContainers - Issue #682
* Create EccNodesSync Object to Represent Table nodes_sync - Issue #672
* Expose AgentJMXConnectionProvider on Connection and Application Module - Issue #676
* Create JMXAgentConfig to add Hosts in JMX Session Through ecc.yml - Issue #675
* Expose AgentNativeConnectionProvider on Connection and Application Module - Issue #673
* Create DatacenterAwareConfig to add Hosts in CQL Session Through ecc.yml - Issue #671
* Create Initial project Structure for Agent - Issue #695
* Add CRL support for CQL connections - Issue #883
