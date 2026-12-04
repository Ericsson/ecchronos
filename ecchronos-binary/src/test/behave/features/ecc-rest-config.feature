Feature: API to manage runtime configuration

  Scenario: Get current configuration
    Given I use the url localhost:8080/repair-management/v2/config
    When I send a GET request
    Then the response is successful
    And the response contains session_window_ms
    And the response contains cooldown_ms
    And the response contains locks_per_resource
    And the response contains single_session_locks_per_datacenter

  Scenario: Update session window
    Given I use the url localhost:8080/repair-management/v2/config
    When I send a PATCH request with body {"session_window_ms": 120000}
    Then the response is successful
    And the response has session_window_ms equal to 120000

  Scenario: Update cooldown
    Given I use the url localhost:8080/repair-management/v2/config
    When I send a PATCH request with body {"cooldown_ms": 5000}
    Then the response is successful
    And the response has cooldown_ms equal to 5000

  Scenario: Update locks per resource
    Given I use the url localhost:8080/repair-management/v2/config
    When I send a PATCH request with body {"locks_per_resource": 5}
    Then the response is successful
    And the response has locks_per_resource equal to 5

  Scenario: Update single session locks per datacenter
    Given I use the url localhost:8080/repair-management/v2/config
    When I send a PATCH request with body {"single_session_locks_per_datacenter": 2}
    Then the response is successful
    And the response has single_session_locks_per_datacenter equal to 2
    And the response has locks_per_resource equal to 5

  Scenario: Refuse fewer than one single session lock per datacenter
    Given I use the url localhost:8080/repair-management/v2/config
    When I send a PATCH request with body {"single_session_locks_per_datacenter": 0}
    Then the response is bad request

  Scenario: Reset single session locks per datacenter
    Given I use the url localhost:8080/repair-management/v2/config
    When I send a PATCH request with body {"single_session_locks_per_datacenter": 1}
    Then the response is successful
    And the response has single_session_locks_per_datacenter equal to 1

  Scenario: Update multiple parameters
    Given I use the url localhost:8080/repair-management/v2/config
    When I send a PATCH request with body {"session_window_ms": 600000, "cooldown_ms": 10000}
    Then the response is successful
    And the response has session_window_ms equal to 600000
    And the response has cooldown_ms equal to 10000

  Scenario: Get config reflects previous update
    Given I use the url localhost:8080/repair-management/v2/config
    When I send a PATCH request with body {"cooldown_ms": 7777}
    Then the response is successful
    When I send a GET request
    Then the response is successful
    And the response has cooldown_ms equal to 7777
