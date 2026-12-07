# Contributing

You are most welcome to create pull requests and issues to ecChronos.
Before creating pull requests it is recommended to first discuss your idea with at least one of the owners of the repository.
For keeping track of the history it is recommended that most communication is performed or summarized within pull requests or issues.

## Development

### Prerequisites

* Maven
* Java 17 / 21 / 25
* Docker (for test setup)
* Python 3

### Branches

Target the lowest applicable version of ecChronos when fixing an issue.
Bug fixes should be targeted to the lowest maintained version where the bug reside.
New features should, in general, be added to the master branch.

### Code Style

This project uses the cassandra code style which is based on Sun’s Java coding conventions.
Formatting rules for eclipse can be found [here](../code_style.xml).

Provided patches should be contained and should not modify code outside the scope of the patch.
This will make it quicker to perform reviews and merging the pull requests.

### Logging

The table below describe the main criteria(s) for each debugging level. The levels are in the order of (from most to least):
<br>
<pre>
  all > trace > debug > info > warn > error > off
</pre>

| Log&nbsp;level | Description                                                                                                                                                                                                                                                                                                                                          |
|----------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| all            | All levels will be logged <br> <b>Example:</b> -                                                                                                                                                                                                                                                                                                     |
| trace          | Detailed debugging (flows, request/response, details, etc). Will have a performance impact and is therefore not for production, unless it is a planned troubleshooting activity. Mainly used during development. <br>  <b>Example:</b> Every method call is logged in detail for a certain request and response flow. Used data is logged in detail. |
| debug          | Simple debug logging which can be turned on and used in production if necessary (should have no impact on performance). The logs at this level should be of the type a developer might need to spot a quick fix to a problem or to at least isolate the problem further. <br> <b>Example:</b> Specific events with contextual details.               |
| info           | For logging the normal flow and operation of the service(s). <br> <b>Example:</b> Service health, progress of requests/responses etc.                                                                                                                                                                                                                |
| warn           | Behaviors in the service(s) which are unexpected and potentially could lead to errors, but were handled for the moment. However, the service(s) as such are still working normally and as expected. <br> <b>Example:</b> A primary service switching to a secondary one, connection retries, reverting to defaults etc.                              |
| error          | A service or dependency have failed in the sense no requests can be served and/or data processed cannot be trusted. <br> <b>Example:</b> Connection attempts that ultimate fail. Crucial resources not available.                                                                                                                                    |
| off            | No levels will be logged at all. <br> <b>Example:</b> -                                                                                                                                                                                                                                                                                              |                                                                                                                                                                                                                                                |

If the log message may require lengthy calculations, method calls to collect data or concatenations, use an <i>is...Enabled</i> block to guard it. An example would be:
<pre>
  if (LOG.isDebugEnabled())
  {
    LOG.debug("Environment status: {}", <b>getSyncEnvironmentStatus()</b>);
  }
</pre>

### Builds

The builds required to merge a pull request are contained within the [Github configuration](../.github/workflows/actions.yml) and include tests, code coverage as well as PMD checks.

All checks need to pass before merging a pull request.
The current PMD rules are constantly evolving.
If you encounter a PMD rule that seems odd or non-relevant feel free to discuss it within an issue or pull request.

#### Tests in CI

The `Test report` workflow runs these jobs on every pull request and on pushes to `master`:

| Job                       | JDK        | Cassandra                                                        |
|---------------------------|------------|------------------------------------------------------------------|
| Python unit tests         | -          | -                                                                |
| Unit tests                | 17, 21, 25 | The tests' default on JDK 17 and 21, 6.0 on JDK 25               |
| Style check               | 17         | -                                                                |
| Integration, all suites   | 17         | 5.0 (4.1 for the standalone suite as well)                       |
| Integration, subset       | 21         | 5.0                                                              |
| Integration, subset       | 25         | 6.0                                                              |

The subset is the Standalone, Topology, Jolokia Python and Jolokia Python PEM integration suites.

Only the "All tests passed" job is a required status check. It succeeds when every other job has succeeded, so changing
the matrix does not require changing the branch protection rules. Pushes to branches other than `master` run the
smaller `Quick checks` workflow (Python unit tests, style check and unit tests on JDK 17).

The JDK is the runtime that runs the build and the tests, and the code is compiled for the same Java version
(`-Djava.version`). Cassandra 6.0 is not released yet: the `cassandra:6.0` Docker image is currently the same image as
`6.0-alpha2`, so a failure on JDK 25 can come from Cassandra and not from ecChronos.

#### Built with

* [Maven](https://maven.apache.org) - Dependency and build management
* [docker-maven-plugin](https://github.com/fabric8io/docker-maven-plugin) - For integration tests

### Maintained versions

The following table state what versions of ecChronos is still under active maintenance.

| Version |  First Release   | Status |
|:-------:|:----------------:|:------:|
|  1.x.x  | Not yet released |   -    |


### REST API

Whenever there are any changes to the REST API, the OpenAPI specification must be generated.
Generation of the OpenAPI specification is done by running the `python-integration-tests` tests.
The generated specification is stored in `docs/autogenerated`.

### ecctool documentation

If changes have been made to ecctool, the documentation must be generated using `mvn clean install -P generate-ecctool-doc -DskipUTs`.
On top of that, if there's any change in the output of ecctool the [examples](ECCTOOL_EXAMPLES.md) must be updated manually.

# Tests

Make sure to add tests to the relevant phase(s) when possible.
If mocks or a single Apache Cassandra instance is necessary it may be run as a unit test.
If multiple Apache Cassandra instances are necessary then test cases should be added to `standalone-integration` tests.
If HTTP related functionality is changed then `ecchronos-binary` test cases should be changed.

## Running the tests

There are a few different tests that can be run:

* Unit tests
* Docker tests
    * Integration tests
    * Acceptance tests

It's recommended to run all tests `mvn clean verify -Dprecommit.tests` before creating a PR.
Make sure to add test cases to the appropriate test suite.

### Unit tests

The unit tests are run by `mvn clean test`.
They are running simple tests that sometimes utilize a single embedded Cassandra node.

#### ecctool Python unit tests

The ecctool unit tests in `ecchronos-binary/src/test/bin` that do not need a Cassandra cluster (`test_ecctool_*.py`,
`test_rest_timeout.py` and `test_primary_range_repair_lib.py`) are not part of the Maven build. They run in CI as the
"Python unit tests" job, once per workflow run, and need neither Java, Maven nor Docker. To run them locally:

```bash
python3 -m pip install pytest==9.2.0
cd ecchronos-binary
python3 -m pytest --noconftest src/test/bin/test_ecctool_*.py src/test/bin/test_rest_timeout.py src/test/bin/test_primary_range_repair_lib.py
```

`--noconftest` is required. `conftest.py` imports `global_variables.py`, which needs the cluster test environment
(`BASE_DIR`, `JOLOKIA_VERSION`, `ECC_TEST_NET_PREFIX` and more) that these tests do not use.
`scripts/run-ci.sh python-unit` runs the same command.

The other files in that directory (`test_ecchronos.py`, `test_topology.py` and so on) are integration tests that need
the cluster and are run by the Maven profiles described below. Do not name a test that needs the cluster
`test_ecctool_*.py`, as the job above would then pick it up and fail.

### Docker tests

The current test setup employs Testcontainers to create a simplified Cassandra instance for unit testing and a full Cassandra cluster for integration and manual tests. To conduct manual tests, you can utilize the template provided in the [cassandra-test-image](../cassandra-test-image/src/main/docker/docker-compose.yml). To set up the cluster, navigate to the directory containing the docker-compose.yml file and execute the following command:

```bash
CASSANDRA_VERSION=5.0 JOLOKIA_VERSION=2.6.1 docker-compose -f docker-compose.yml up --build
```

`CASSANDRA_VERSION` can be any version that has a `cassandra` Docker image, for example `6.0`. The integration tests
take the version from `-Dit.cassandra.version`, for example `-Dit.cassandra.version=6.0`.

The suites of the CI workflow can be run locally with `scripts/run-ci.sh`, which can select the JDK and the Cassandra
version, for example:

```bash
scripts/run-ci.sh --java 25 --cassandra 6.0 unit it-standalone-50
```

`--cassandra` replaces the Cassandra version of every selected suite, so the suite names that contain a version
(`it-standalone-41` and `it-standalone-50`) only name the suite and not the version that runs. `--java` uses the JDK in
`JAVA_HOME_<version>_X64` if that is set (as in the GitHub runners) and otherwise the `java` on the `PATH`.
Run `scripts/run-ci.sh --help` for the options.

`JOLOKIA_VERSION` is required and has no default; it must match the `jolokia.adapter.version`
property in the root `pom.xml` so the Jolokia agent attached to Cassandra stays in lockstep with
the `jolokia-client-jmx-adapter` used by ecChronos. If it is unset, the build fails fast.

For integration tests, the system uses the [AbstractCassandraCluster](../cassandra-test-image/src/test/java/cassandracluster/AbstractCassandraCluster.java) class. This class can be imported into other modules by including the cassandra-test-image test package in the `pom.xml`, as follows:

```xml
<dependency>
    <groupId>com.ericsson.bss.cassandra.ecchronos</groupId>
    <artifactId>cassandra-test-image</artifactId>
    <classifier>tests</classifier>
    <version>${project.version}</version>
    <scope>test</scope>
</dependency>
```

Before executing tests in other modules, ensure that the cassandra-test-image JAR file has been generated. This can be done by running the following Maven command:

```bash
mvn package -Dbuild-cassandra-test-jar -DskipTests
```

### Integration tests

The integration tests tries to start ecChronos with a cluster of nodes and verfiy that repairs are run.
They are activated by using `-P standalone-integration-tests`, e.g. `mvn clean install -P standalone-integration-tests`.

### Acceptance tests

The acceptance tests use pytest and behave to verify the Python scripts as well as the REST server in ecChronos.

#### Full Integration Tests (`python-integration-tests`)
This profile is designed for CI environments and provides complete test coverage:
- Creates certificates and sets up TLS authentication
- Uses Docker containers with full security configuration
- Does **not** create a virtual environment automatically
- Installs Python dependencies directly to the system/current environment

To run locally:
```bash
mvn clean verify -Dprecommit.tests
```

**Prerequisites:**
- Install Python dependencies manually: `pip install -r ecchronos-binary/target/test/requirements.txt`
- OR create and activate your own virtual environment before running

#### Local Development Tests (`local-python-integration-tests`)
This profile is optimized for local development:
- Automatically creates a Python virtual environment
- Installs all required dependencies in isolation
- Uses simplified configuration (no TLS/auth)
- Faster execution for development cycles

To run:
```bash
mvn clean install -Dlocalprecommit.tests
```

#### Incremental repair tests (`incremental-repair-integration-tests`)
These profiles run `test_incremental_repair.py` and `test_incremental_repair_migration.py` against a real 4 node,
2 datacenter cluster. They are not part of `python-integration-tests`, which runs `test_ecchronos.py`.

- `incremental-repair-integration-tests` is the CI profile, with TLS and authentication.
- `local-incremental-repair-integration-tests` is the local one, without.

```bash
mvn verify -P local-incremental-repair-integration-tests -Dit.cassandra.version=5.0 -DskipUTs
```

#### Primary range repair tests (`primary-range-repair-integration-tests`)
These profiles run `test_primary_range_repair.py` against the same kind of cluster, as a suite of its own so that it can
be run, and fail, without the incremental repair tests.

- `primary-range-repair-integration-tests` is the CI profile, with TLS and authentication.
- `local-primary-range-repair-integration-tests` is the local one, without.

```bash
mvn verify -P local-primary-range-repair-integration-tests -Dit.cassandra.version=5.0 -DskipUTs
```

`test_primary_range_repair.py` creates its own keyspace and does not use the tables in `create_keyspaces.cql`. They are
shared with the behave and topology tests, which assert the exact set of tables and schedules, so a table added there
affects those suites. It takes the locks it needs to hold in `ecchronos.lock` itself, with a TTL, and releases them
afterwards. The parsing and the checks it uses are in `primary_range_repair_lib.py`, which is unit tested without a
cluster, see above.

#### All replicated ranges repair tests (`all-replicated-ranges-repair-integration-tests`)
These profiles run `test_all_replicated_ranges_repair.py`, in the same way and as a suite of its own, so that it can be
run, and fail, without the other repair tests.

- `all-replicated-ranges-repair-integration-tests` is the CI profile, with TLS and authentication.
- `local-all-replicated-ranges-repair-integration-tests` is the local one, without.

```bash
mvn verify -P local-all-replicated-ranges-repair-integration-tests -Dit.cassandra.version=5.0 -DskipUTs
```

The test relies on the topology of the test cluster: two nodes in each datacenter, and a test keyspace replicated
`{datacenter1: 2, datacenter2: 1}`. Every node of `datacenter1` then replicates every token range, and every range has
one replica in `datacenter2`. That is what lets it show that a repair of one node covers the whole table, with the other
datacenter taking part, by reading `system_distributed.repair_history`. Like the primary range test it creates its own
keyspace, takes the locks it holds itself, and keeps its parsing and checks in `primary_range_repair_lib.py`, which both
tests share. The two repair types take the same locks, so the lock tests are the same.

It also covers the datacenters an on-demand repair can choose, with `--random_datacenters 0` and `--datacenters`: it reads
the `dataCenters` option Cassandra started the repair with from `system_distributed.parent_repair_history`, checks which
nodes took part, and shows that a repair of `datacenter1` alone completes while the lock of `datacenter2` is held. The
behave features `ecctool-run-repair.feature` and `ecc-rest-repair.feature` have scenarios for the same options: a
repair that is accepted, and the requests that are refused (datacenters for another repair type, both kinds at once, a
negative number).

The number of slots of the datacenter locks (`lock_factory.cas.single_session_locks_per_datacenter`) is covered by a
second configuration of the same suite. It runs last: the agent is started again with two slots, and the test checks
that the agent reports them, that a repair completes while slot 1 of each datacenter is held, and that it waits while
both slots of a datacenter are held. Whether two repairs of different tables really run at the same time is not tested
with real repairs, as it depends on when each node looks for work. `TestSingleSessionLockSlots` (unit test) shows it for
the locks, with the real resource factory and lock factory on a lock table that keeps who holds what.

### Running acceptance/integration tests towards local ccm cluster

Running acceptance and integration tests towards local ccm cluster will save a lot of time because the Cassandra instances
will be reused for the tests.
This is especially useful during test development to have shorter feedback loop.

**NOTE: These tests does not use TLS or auth therefore,
it's recommended to run all the tests using `mvn clean verify -Dprecommit.tests` once you're done with development**

1. Setup local ccm cluster

```
ccm create test -n 4 -v 4.1 --vnodes; ccm updateconf "num_tokens: 16"; ccm start;
```

2. Prepare keyspaces and tables:

```
ccm node1 cqlsh -f cassandra-test-image/src/main/docker/create_keyspaces.cql
```

3. Run the tests.

Python integration tests
```
mvn clean install -P local-python-integration-tests
```

Standalone integration tests
```
mvn clean install -P local-standalone-integration-tests
```

All the above in one property.
```
mvn clean install -Dlocalprecommit.tests
```

### Running acceptance tests towards local ecChronos&Cassandra

For development, it's much faster to run behave tests without needing to do the ecChronos/Cassandra setup each time.
Running behave tests manually is roughly 7x faster than running through `python-integration-tests`.

1. Install behave and dependencies (this is only needed first time)

```
pip install behave
pip install requests
pip install jsonschema
pip install cassandra-driver
```

2. Prepare tables and configuration for tests

Create keyspaces and tables in Cassandra (make sure to replace datacenter name with whatever you have).
It is important that `ecchronos` keyspace has replication factor of 1 (tests depend on this).

```
CREATE KEYSPACE IF NOT EXISTS ecchronos WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1, 'datacenter2': 1};
CREATE TYPE IF NOT EXISTS ecchronos.token_range (start text, end text);
CREATE TYPE IF NOT EXISTS ecchronos.table_reference (id uuid, keyspace_name text, table_name text);
CREATE TABLE IF NOT EXISTS ecchronos.nodes_sync(ecchronos_id TEXT, datacenter_name TEXT, node_id UUID, node_endpoint TEXT, node_status TEXT, last_connection TIMESTAMP, next_connection TIMESTAMP, PRIMARY KEY(ecchronos_id, datacenter_name, node_id)) WITH CLUSTERING ORDER BY(datacenter_name DESC, node_id DESC);
CREATE TABLE IF NOT EXISTS ecchronos.on_demand_repair_status (host_id uuid, job_id uuid, table_reference frozen<table_reference>, token_map_hash int, repaired_tokens frozen<set<frozen<token_range>>>, status text, completed_time timestamp, repair_type text, PRIMARY KEY(host_id, job_id)) WITH default_time_to_live = 2592000 AND gc_grace_seconds = 0;
CREATE TABLE IF NOT EXISTS ecchronos.lock (resource text, node uuid, metadata map<text,text>, PRIMARY KEY(resource)) WITH default_time_to_live = 600 AND gc_grace_seconds = 0;
CREATE TABLE IF NOT EXISTS ecchronos.lock_priority (resource text, node uuid, priority int, PRIMARY KEY(resource, node)) WITH default_time_to_live = 600 AND gc_grace_seconds = 0;
CREATE TABLE IF NOT EXISTS ecchronos.reject_configuration (keyspace_name text, table_name text, start_hour int, start_minute int, end_hour int, end_minute int, dc_exclusion set<text>, PRIMARY KEY(keyspace_name, table_name, start_hour, start_minute));
CREATE TABLE IF NOT EXISTS ecchronos.repair_history(table_id uuid, node_id uuid, repair_id timeuuid, job_id uuid, coordinator_id uuid, range_begin text, range_end text, participants set<uuid>, status text, started_at timestamp, finished_at timestamp, PRIMARY KEY((table_id,node_id), repair_id)) WITH compaction = {'class': 'TimeWindowCompactionStrategy'} AND default_time_to_live = 1728000 AND CLUSTERING ORDER BY (repair_id DESC);
CREATE KEYSPACE IF NOT EXISTS test WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 2, 'datacenter2': 1};
CREATE TABLE IF NOT EXISTS test.table1 (key1 text, key2 int, value int, PRIMARY KEY(key1, key2));
CREATE TABLE IF NOT EXISTS test.table2 (key1 text, key2 int, value int, PRIMARY KEY(key1, key2));
CREATE KEYSPACE IF NOT EXISTS test2 WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 2, 'datacenter2': 1};
CREATE TABLE IF NOT EXISTS test2.table1 (key1 text, key2 int, value int, PRIMARY KEY(key1, key2));
CREATE TABLE IF NOT EXISTS test2.table2 (key1 text, key2 int, value int, PRIMARY KEY(key1, key2));
CREATE KEYSPACE IF NOT EXISTS "keyspaceWithCamelCase" WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 2, 'datacenter2': 1};
CREATE TABLE IF NOT EXISTS "keyspaceWithCamelCase"."tableWithCamelCase" (key1 text, key2 int, value int, PRIMARY KEY(key1, key2));
```

To speed up tests it is recommended to change scheduler frequency to 5 seconds in ecc.yml.

```
scheduler:
  frequency:
    time: 5
    unit: SECONDS
```

3. Start ecChronos

**ecChronos must be listening on `http://localhost:8080`**

```
ecctool start
```

4. Change working directory to `ecchronos-binary/src/test/behave`

```
cd ecchronos-binary/src/test/behave
```

5. Run the tests

**Make sure to change define variables before running.**

- ecctool - should point to your local ecctool (Mandatory)
- cassandra_address - should point to your Cassandra IP (Mandatory)
- cql_user - should be the CQL user that has permissions for ecchronos keyspace
  (Mandatory if auth is enabled, otherwise skip defining).
  This will be used to clean up the ecchronos.on_demand_repair_status table.
- cql_password - should be the password for CQL user that has permissions for ecchronos keyspace
  (Mandatory if auth is enabled, otherwise skip defining).
  This will be used to clean up the ecchronos.on_demand_repair_status table.
- no_tls - disables secure connection towards Cassandra.

Example (no auth, no tls), run all behave tests

```
behave --define ecctool=/usr/bin/ecctool --define cassandra_address="127.0.0.1" --define no_tls
```

Example (no auth, no tls), run specific tests (feature)

```
behave --define ecctool=/usr/bin/ecctool --define cassandra_address="127.0.0.1" --define no_tls --include features/ecc-spring.feature
```

Example (auth, tls), run all behave tests

```
behave --define ecctool=/usr/bin/ecctool --define cassandra_address="127.0.0.1" --define cql_user="cassandra" --define cql_password="cassandra"
```

Example (auth, tls), run specific tests (feature)

```
behave --define ecctool=/usr/bin/ecctool --define cassandra_address="127.0.0.1" --define cql_user="cassandra" --define cql_password="cassandra" --include features/ecc-spring.feature
```

### Soak test (long-running multi-interval repair)

The soak test runs a Cassandra cluster and a single ecChronos agent with a dedicated
`soak` keyspace on a short repair interval for a configurable duration (default one hour),
so the repair scheduler is exercised across many successive intervals rather than a single
window. It is opt-in and is **not** part of the normal CI build.

The `soak` keyspace contains two populated tables (`table_a`, `table_b`) and one
intentionally empty table (`table_empty`), to verify that an empty table is still
scheduled and repaired like the populated ones.

**What it asserts**

* Primary (authoritative): the REST `/schedules` endpoint reports a `lastRepaired`
  timestamp that advances for every soak table (including the empty one) across
  successive intervals, and no schedule gets stuck in an `ERROR`/`BLOCKED` state.
* Supporting (best-effort): the Prometheus `/metrics` endpoint is scraped each interval
  and logged as telemetry (`repaired_ratio`, `repair_sessions_seconds_count`,
  `ecc_scheduler_*`, etc.).

**Running it**

The test lives in `ecchronos-binary/src/test/bin/test_soak.py` and is wired to the
`local-soak-tests` Maven profile, activated by its own dedicated `soak.tests` property so
it is decoupled from the `localprecommit.tests` pre-commit property and never runs as part
of a normal pre-commit/CI build. Build the binary/test jar first, then run the profile:

```bash
mvn package -Dbuild-cassandra-test-jar -DskipTests
mvn verify -P local-soak-tests -Dsoak.tests -Dit.cassandra.version=5.0.4
```

The run is tunable via Maven properties (see the table below), for example a short smoke
run spanning two intervals:

```bash
mvn verify -P local-soak-tests -Dsoak.tests -Dit.cassandra.version=5.0.4 \
    -Dsoak.duration.minutes=4 -Dsoak.repair.interval.minutes=2
```

The repair interval defaults to 10 minutes and is clamped up to a hard floor of 2 minutes
(the interval must stay long enough for a cycle to repair every vnode on every node before
the next cycle is due).

**Debug logging and collected logs**

The agent runs with DEBUG logging enabled for the `com.ericsson.bss.cassandra.ecchronos`
package only (dependency libraries stay at `INFO`). On completion (and on failure), the
test collects each Cassandra node's `/var/log/cassandra` directory — `system.log`,
`debug.log` and `gc.log`, including any rotated/compressed segments — into
`ecchronos-binary/target/test/soak-logs/cassandra/<node>/`. The agent's own logs are
written to the mounted log directory as `ecc.log` and `ecc.debug.log`.

### Maven configuration properties

| Property                   | Default    | Description                                              |
|----------------------------|------------|----------------------------------------------------------|
| it.cassandra.memory        | 1073741824 | Memory limit for the docker instance                     |
| it.cassandra.heap          | 256M       | Amount of heap memory Cassandra should use at most       |
| soak.duration.minutes      | 60         | Soak test total run time, in minutes                     |
| soak.repair.interval.minutes | 10       | Soak repair interval, in minutes (clamped to a 2m floor) |
| soak.churn.rows.per.cycle  | 500        | Rows written to each populated soak table per cycle      |

### Running within IDEA/Eclipse

If you already have a three node cluster setup (through docker, ccm, etc) this can be used instead.

Make sure to run the following command (with correct data centers specified in the create_keyspaces.cql) to prepare the cluster.
```
cqlsh -f standalone-integration/src/test/resources/create_keyspaces.cql
```

The test cases needs to be run with the following system properties set:

| Variable                 |  Description                                  |
|--------------------------|-----------------------------------------------|
| it-cassandra.ip          | The host ip of one of the Cassandra instances |
| it-cassandra.native.port | The native port used                          |
| it-cassandra.jmx.port    | The JMX port used                             |

### Break down into end to end tests

The `standalone-integration` tests runs a setup similar to the standalone application to verify automated repairs.