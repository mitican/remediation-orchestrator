<a id="maestro-mcp-server-streamable-http"></a>

# Remediation Orchestrator MCP server (Streamable HTTP)

This package exposes an [MCP](https://modelcontextprotocol.io/) server over **Streamable HTTP** using the official [Model Context Protocol Go SDK](https://github.com/modelcontextprotocol/go-sdk). The handler is mounted at `/api/v1/mcp` (and `/api/v1/mcp/`) by the Remediation Orchestrator HTTP server.

## Tool: `recidivist_check`

The node is identified by a single identifier, with optional query-style parameters.

### Request (MCP arguments)

| Parameter            | Type    | Description                                                                 | Default |
|----------------------|---------|-----------------------------------------------------------------------------|---------|
| `identifier`         | string  | Node identifier (e.g. hostname or serial). **Required.**                     | —       |
| `identifier_type`    | string  | How to interpret the identifier: `hostname`, `serial`, or `auto`.            | `auto`  |
| `cluster_id`         | string  | Cluster scope; required in multi-cluster deployments.                      | —       |
| `time_window`        | string  | Lookback duration (e.g. `72h`, `7d`).                                      | Module config |
| `total_failure_threshold`  | integer | Override threshold for total failures in the time window.                   | Module config |
| `repeat_failure_threshold` | integer | Override threshold for same triage class failures.                          | Module config |

### Response (standard `is_recidivist` return type)

JSON body:

```json
{
  "cluster_id": "my-cluster",
  "failure_count": 3,
  "is_recidivist": true,
  "recidivist_id_field": "serial",
  "recidivist_id": "S0123456X7890123",
  "time_window_duration": "72h",
  "total_failure_threshold": 3,
  "failure_history": [
    { "timestamp": "2026-01-18T08:00:00Z", "triage_class": "imex" },
    { "timestamp": "2026-01-19T14:30:00Z", "triage_class": "imex" }
  ],
  "repeat_failure_threshold": 2,
  "repeat_class": "imex"
}
```

- **Mock behavior:** `is_recidivist` is `true` when `len(identifier)` is odd; other fields are filled with plausible mock values. No database or real recidivism backend is used.

## Tool: `recidivist_check_batch`

Batch recidivism check for multiple identifiers in one request. Equivalent to REST `POST /api/v1/recidivist-check/batch`.

### Request (MCP arguments)

| Parameter                  | Type     | Description                                                       | Default       |
|----------------------------|----------|-------------------------------------------------------------------|---------------|
| `identifiers`              | string[] | List of hostnames or serials to check. **Required.**              | —             |
| `identifier_type`         | string   | How to interpret identifiers: `hostname`, `serial`, or `auto`.   | `auto`        |
| `cluster_id`               | string   | Cluster scope.                                                    | —             |
| `time_window`              | string   | Lookback duration (e.g. `72h`, `7d`).                             | Module config |
| `total_failure_threshold`  | integer  | Threshold for total failures in the time window.                  | Module config |
| `repeat_failure_threshold` | integer  | Threshold for same triage class failures.                         | Module config |

### Response

A `results` object: each key is one of the requested identifiers, and each value is the same status shape as `recidivist_check` (e.g. `cluster_id`, `is_recidivist`, `failure_count`, `failure_history`, `total_failure_threshold`, `repeat_failure_threshold`, `repeat_class`).

Example (partial):

```json
{
  "results": {
    "dgx-a100-001": {
      "cluster_id": "my-cluster",
      "is_recidivist": true,
      "recidivist_id_field": "hostname",
      "recidivist_id": "dgx-a100-001",
      "time_window_duration": "72h",
      "total_failure_threshold": 3,
      "failure_history": [],
      "repeat_failure_threshold": 2,
      "repeat_class": "imex"
    },
    "dgx-a100-007": {
      "cluster_id": "my-cluster",
      "is_recidivist": false
    }
  }
}
```

- **Mock behavior:** Same as single check: `is_recidivist` is `true` when `len(identifier)` is odd for each identifier.

## Tool: `node_history`

Get node history (breakfix and state events for a single node).
### Request (MCP arguments)

| Parameter               | Type    | Description                                                                 | Default |
|-------------------------|---------|-----------------------------------------------------------------------------|---------|
| `identifier`            | string  | Node identifier (hostname or serial). **Required.**                         | —       |
| `identifier_type`       | string  | How to interpret the identifier: `hostname`, `serial`, or `auto`.          | `auto`  |
| `lookback_days`         | integer | Number of days to look back.                                                | 7       |
| `cluster_id`            | string  | Filter by cluster.                                                          | —       |
| `include_tickets`       | boolean | Include ticket information.                                                | false   |
| `include_diagnostics`   | boolean | Include diagnostic results.                                                | false   |
| `include_failure_details` | boolean | Include raw failure data from the DB in the response.                    | false   |
| `as_of_time`            | string  | Optional ISO 8601 timestamp: return history as of this time.               | —       |

### Response

JSON body: `host_name`, `serial_number`, `cluster_id`, `current_state`, `history_window` (first_seen, last_seen from actual events; lookback_days), `events` (list of event strings), `summary` (total_breakfix_entries = count of ENTERED_BREAKFIX in window, time_in_breakfix_hours, is_recidivist), `recent_tickets`, `diagnostics`, `failure_details`, `hostname_history`.

Conditional fields (included only when the corresponding request flag is true):

| Field             | When included              |
|-------------------|----------------------------|
| `recent_tickets`  | `include_tickets` is true (default false)  |
| `diagnostics`     | `include_diagnostics` is true (default false) |
| `failure_details` | `include_failure_details` is true (default false)

- **Mock behavior:** Returns plausible mock data; no real backend.

## Tool: `node_history_batch`

Get breakfix and state history for multiple nodes in one request. Equivalent to `POST /api/mcp/node-history/batch`. Supports partial success: results array for successful lookups, errors array for failed ones.

### Request (MCP arguments)

| Parameter             | Type     | Description                                                      | Default |
|-----------------------|----------|------------------------------------------------------------------|---------|
| `identifiers`         | string[] | List of node identifiers (hostnames or serials). **Required.**   | —       |
| `identifier_type`     | string   | How to interpret identifiers: `hostname`, `serial`, or `auto`.   | `auto`  |
| `lookback_days`       | integer  | Number of days to look back.                                     | 7       |
| `cluster_id`          | string   | Filter by cluster.                                               | —       |
| `include_tickets`     | boolean  | Include ticket information.                                     | false   |
| `include_diagnostics`     | boolean  | Include diagnostic results.                                     | false   |
| `include_failure_details` | boolean  | Include raw failure data from the DB in the response.            | false   |
| `as_of_time`             | string   | Optional ISO 8601 timestamp: history as of this time.            | —       |

### Response

- **results:** Array of `{ "identifier", "identifier_type", "data" }` where `data` is the same shape as single-node `node_history`.
- **errors:** Array of `{ "identifier", "error" }` for identifiers that could not be resolved.

- **Mock behavior:** Returns mock data per identifier; identifier `unknown-node` returns an error to demonstrate partial success.

## Tool: `workflow_timeline`

Get the timeline of one workflow run in execution order: function calls, activities, child workflows and errors. The tool replays the run in the same way as `GET /api/v1/script/debug?workflow_id=<workflow_id>&run_id=<run_id>`. Use the `workflow_id` and `run_id` of a node history event.

### Request (MCP arguments)

| Parameter         | Type     | Description                                                              | Default    |
|-------------------|----------|--------------------------------------------------------------------------|------------|
| `workflow_id`     | string   | Workflow ID. **Required.**                                               | —          |
| `run_id`          | string   | Run ID.                                                                  | latest run |
| `event_types`     | string[] | Return only these event types (see below).                               | all types  |
| `prints_only`     | boolean  | Return only the `print()` calls of the script. Do not use with `event_types`. | false |
| `include_details` | boolean  | Include the arguments, results and other details of each event.          | false      |
| `limit`           | integer  | Number of events to return, from 1 to 1000.                              | 100        |
| `offset`          | integer  | Number of events to skip.                                                | 0          |

The event types are `FunctionCall`, `FunctionReturn`, `FunctionError`, `ActivityStart`, `ActivityComplete`, `ActivityFail`, `ChildWorkflowStart`, `ChildWorkflowComplete`, `ChildWorkflowFail` and `OnFailureHandlerStarted`.

### Response

- **Workflow metadata:** `workflow_id`, `run_id`, `workflow_type`, `status`, `start_time`, `close_time`, `script_id`, `script_name`.
- **total_events:** The number of events that match `event_types`.
- **events:** One page of events. Each event has `sequence_id`, `type`, `timestamp`, `name` (function, activity or child workflow type) and, when they apply, `message` (the text of a `print()` call), `error`, `start_sequence_id` (the event that started this one), `child_workflow_id` and `child_run_id`. `details` is present only when `include_details` is true.
- **more:** `true` when more events match after this page.
- **next_offset:** The `offset` for the next page. It is present only when `more` is `true`.

A `print()` call in a script runs the `builtins/print` activity. Its `ActivityStart` event has the printed text in `message`. With `prints_only`, the tool returns only these events, so `total_events` is the number of `print()` calls in the run.

The events of one response are at most 256 KB. A page ends before an event that does not fit, so it can hold fewer than `limit` events. A single event that is larger than 256 KB is returned alone. Each call replays the run again, so a large run takes time on each page.

## Transport

The server uses the SDK's **Streamable HTTP** transport (SSE + JSON-RPC). Connect with any MCP client that supports Streamable HTTP:

```text
https://<maestro-host>/api/v1/mcp
```

<a id="usage-in-maestro"></a>

## Usage in Remediation Orchestrator

Create the server where other servers are constructed and call `RegisterRoutes` with the authorized mux:

```go
mcpServer := mcpserver.NewMcpServer(reg)
// ...
mcpServer.RegisterRoutes(authMux)
```

This registers the MCP handler at `/api/v1/mcp` and `/api/v1/mcp/`, both scoped to `rbac.ScopeMCPRead`. For tests, `NewStreamableHTTPHandler()` returns the raw `http.Handler` without route registration.

## Dependency

- [github.com/modelcontextprotocol/go-sdk](https://github.com/modelcontextprotocol/go-sdk) (official MCP Go SDK).

## Tenancy

On multitenant instances each tenant's mux carries its own MCP handler, wired to that tenant's module instances (built in `moduleloader.BuildHTTPMuxFromTOML`, cached by tenant and config ref). Sessions are therefore tenant-isolated by construction, and the session guard additionally binds each session to the identity that initialized it, with an idle expiry that slides on use. A request naming no tenant resolves the default tenant at the boundary, so bare clients keep working. Single-tenant deployments register one boot-time server from the static module set, as before.

Tools register only when their backing module is loaded, so `tools/list` reflects the tenant's module set; calling a tool the tenant does not have reports it as unknown. Because the handler is cached by tenant and config ref, editing a tenant's config builds a new handler with a new session table: in-flight MCP conversations on that tenant get "session not found" and must re-initialize. That is accepted behavior, matching how the tenant's HTTP routes rebuild on config change.
