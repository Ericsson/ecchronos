Feature: ecctool run-repair

  Scenario: Run local parallel_vnode repair for keyspace test2 and table table2
    Given we have access to ecctool
    And we have a nodeid
    When we run local repair for keyspace test2 and table table2 with type PARALLEL_VNODE
    Then the output should contain a valid repair header
    And the output should contain a repair row for test2.table2 with type PARALLEL_VNODE
    And the output should not contain more rows
    And the output should contain a valid repair summary

  Scenario: Run local primary_range repair for keyspace test2 and table table2
    Given we have access to ecctool
    And we have a nodeid
    When we run local repair for keyspace test2 and table table2 with type primary_range
    Then the output should contain a valid repair header
    And the output should contain a repair row for test2.table2 with type PRIMARY_RANGE
    And the output should not contain more rows
    And the output should contain a valid repair summary

  Scenario: Run local all_replicated_ranges repair for keyspace test2 and table table2
    Given we have access to ecctool
    And we have a nodeid
    When we run local repair for keyspace test2 and table table2 with type all_replicated_ranges
    Then the output should contain a valid repair header
    And the output should contain a repair row for test2.table2 with type ALL_REPLICATED_RANGES
    And the output should not contain more rows
    And the output should contain a valid repair summary

  Scenario: Run local all_replicated_ranges repair for keyspace test2 and table table2 with datacenters
    Given we have access to ecctool
    And we have a nodeid
    When we run local datacenter repair for keyspace test2 and table table2 with type all_replicated_ranges and datacenters datacenter2
    Then the output should contain a valid repair header
    And the output should contain a repair row for test2.table2 with type ALL_REPLICATED_RANGES
    And the output should not contain more rows
    And the output should contain a valid repair summary

  Scenario: Run local all_replicated_ranges repair for keyspace test2 and table table2 with random datacenters
    Given we have access to ecctool
    And we have a nodeid
    When we run local datacenter repair for keyspace test2 and table table2 with type all_replicated_ranges and random datacenters 0
    Then the output should contain a valid repair header
    And the output should contain a repair row for test2.table2 with type ALL_REPLICATED_RANGES
    And the output should not contain more rows
    And the output should contain a valid repair summary

  Scenario: Run local vnode repair for keyspace test2 and table table2 with datacenters
    Given we have access to ecctool
    And we have a nodeid
    When we run local datacenter repair for keyspace test2 and table table2 with type vnode and datacenters datacenter2
    Then the output should contain a datacenters repair type error message

  Scenario: Run local primary_range repair for keyspace test2 and table table2 with random datacenters
    Given we have access to ecctool
    And we have a nodeid
    When we run local datacenter repair for keyspace test2 and table table2 with type primary_range and random datacenters 1
    Then the output should contain a datacenters repair type error message

  Scenario: Run local all_replicated_ranges repair for keyspace test2 and table table2 with both datacenter options
    Given we have access to ecctool
    And we have a nodeid
    When we run local datacenter repair for keyspace test2 and table table2 with type all_replicated_ranges and both datacenter options
    Then the output should contain a datacenters and random datacenters error message

  Scenario: Run local repair for keyspace test2
    Given we have access to ecctool
    And we have a nodeid
    When we run local repair for keyspace test2
    Then the output should contain a valid repair header
    And the output should contain a repair row for test2.table2 with type VNODE
    And the output should contain a repair row for test2.table1 with type VNODE
    And the output should not contain more rows
    And the output should contain a valid repair summary

  Scenario: Run local repair for all keyspaces and tables
    Given we have access to ecctool
    And we have a nodeid
    When we run local repair
    Then the output should contain a valid repair header
    And the output should contain a repair row for keyspaceWithCamelCase.tableWithCamelCase with type VNODE
    And the output should contain a repair row for test2.table2 with type VNODE
    And the output should contain a repair row for test2.table1 with type VNODE
    And the output should contain a repair row for test.table2 with type VNODE
    And the output should contain a repair row for test.table1 with type VNODE
    And the output should contain a valid repair summary

  Scenario: Run cluster-wide repair for keyspace test2 and table table2
    Given we have access to ecctool
    When we run repair for keyspace test2 and table table2
    Then the output should contain a valid repair header
    And the output should contain 4 repair rows for test2.table2 with type VNODE
    And the output should not contain more rows
    And the output should contain a valid repair summary

  Scenario: Run invalid cluster-wide repair for keyspace test2 and table table2
    Given we have access to ecctool
    When we run invalid repair for keyspace test2 and table table2
    Then the output should contain a nodeid error message

  Scenario: Run cluster-wide repair for keyspace test2
    Given we have access to ecctool
    When we run repair for keyspace test2
    Then the output should contain a valid repair header
    And the output should contain 4 repair rows for test2.table2 with type VNODE
    And the output should contain 4 repair rows for test2.table1 with type VNODE
    And the output should not contain more rows
    And the output should contain a valid repair summary

  Scenario: Run cluster-wide repair for all keyspaces and tables
    Given we have access to ecctool
    When we run repair
    Then the output should contain a valid repair header
    And the output should contain 4 repair rows for keyspaceWithCamelCase.tableWithCamelCase with type VNODE
    And the output should contain 4 repair rows for test.table2 with type VNODE
    And the output should contain 4 repair rows for test.table1 with type VNODE
    And the output should contain 4 repair rows for test2.table2 with type VNODE
    And the output should contain 4 repair rows for test2.table1 with type VNODE
    And the output should contain a valid repair summary

  Scenario: Run local twcs repair for keyspace ecchronos and table repair_history
    Given we have access to ecctool
    And we have a nodeid
    When we run twcs repair for keyspace ecchronos and table repair_history with type VNODE
    Then the output should contain a valid repair header
    And the output should contain a repair row for ecchronos.repair_history with type VNODE
    And the output should not contain more rows
    And the output should contain a valid repair summary

  Scenario: Run local invalid twcs repair for keyspace ecchronos and table repair_history
    Given we have access to ecctool
    And we have a nodeid
    When we run local repair for keyspace ecchronos and table repair_history with type VNODE
    Then the output should contain a repair request failed message

  Scenario: Run local disabled repair for keyspace  test and table table3
    Given we have access to ecctool
    And we have a nodeid
    When we run enabled repair for keyspace test and table table3 with type VNODE
    Then the output should contain a valid repair header
    And the output should contain a repair row for test.table3 with type VNODE
    And the output should not contain more rows
    And the output should contain a valid repair summary

  Scenario: Run local invalid disabled repair for keyspace test and table table3
    Given we have access to ecctool
    And we have a nodeid
    When we run local repair for keyspace test and table test3 with type VNODE
    Then the output should contain a repair request failed message

