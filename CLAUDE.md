# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

McPike is a minimal MCP (Model Context Protocol) HTTP server that wraps the BOSS query-evaluation engine. It exposes a single MCP tool (`evaluate`) that accepts a BOSS expression string and returns the result. The entire server is one C++17 source file (`Source/McPike.cpp`).

## Build

BOSS is fetched and built automatically — no manual setup required:

```sh
cmake -B build
cmake --build build
```

By default the build clones `symbol-store/BOSS` at `main` via CMake `ExternalProject` and builds it into `build/boss-build/`. Override with:
- `-DBOSS_GIT_TAG=<branch|tag|commit>` — build a different BOSS revision.
- `-DBOSS_SOURCE_DIR=/path/to/BOSS` — reuse an existing local BOSS checkout (built in `<dir>/Release`) instead of cloning; useful for offline work or BOSS co-development.
- `-DBOSS_DEFAULT_ENGINES="FITSDKEngine;ArrowComputeEngine"` — semicolon-separated engine names, forwarded to the BOSS sub-build so BOSS builds those engines. Entries may also use the repo-spec form `Namespace/Engine[:Branch]` (e.g. `another-org/MyEngine:dev`) to pull a default engine from outside the `symbol-store` org — McPike forwards the bare name to BOSS's `BOSS_DEFAULT_ENGINES` and routes the full spec via `BOSS_BUILD_ENGINES`, and BOSS skips its `symbol-store/`-prefix auto-add for an engine that `BOSS_BUILD_ENGINES` already lists. (`-DBOSS_BUILD_ENGINES="ns/Engine:branch;..."` is also forwarded directly for engines that should be built but not default-loaded; add `-DGITHUB_TOKEN=...`, or set `$GITHUB_TOKEN`, for private engine repos.)

Like BOSS, the `libmicrohttpd` 0.9.77 and `nlohmann/json` 3.11.3 dependencies are fetched automatically via `ExternalProject` into `~/.cmake-downloads/McPike` and built into `build/deps/`.

## Architecture

- **`Source/McPike.cpp`** --- the entire server. Key layers top to bottom:
  - `handleMCPRequest()` --- parses JSON-RPC 2.0 and answers `initialize`, `ping`, `logging/setLevel`, `tools/list` and `tools/call` (the only tool: `evaluate`). The `evaluate` tool description includes the engines' answer to `(GetEngineDescription)`. Returns an empty string for notifications (-> 204 No Content).
  - `OutputFormat` --- the process-wide print settings. `applyCommand()` matches `(PrintCompact ...)` and `(PrintPrecision ...)` with BOSS's pattern matching after `convertToBOSSExpression()`; `print()` rounds flonums and prints with `boss-print` or `sexp_write_to_string`.
  - `WorkerContext` --- one chibi context per worker thread (`currentWorker()`). `WorkerContext::evaluate()` reads an expression once, answers print commands, and otherwise evaluates it with `boss::eval_expr`; the MCP and WebSocket paths call it.
  - `handleBrowserRequest()` / `evaluateDatum()` --- the GET path: decodes the URL path into a datum, evaluates it, and serves `(ContentType "<type>" <result>)` and `(Binary ...)` results with their content type. MonitoringEngine serves its page and files through this path.
  - WebSocket path (`handleWebSocketHandshake()`, `runConnection()`, `WebSocketRegistry`) --- evaluates each text frame and sends the result. McPike keeps one monitor session: a `(Session <id> <reply>)` result makes the socket the monitor, McPike closes the previous monitor's socket with close code 4000, and evaluates `(ConnectionClosed <id>)` when a monitor socket closes.
  - `handleHTTPRequest()` / `requestCompleted()` --- libmicrohttpd callbacks. Routes `POST /mcp` to `handleMCPRequest`, `GET /ws` to the WebSocket handshake, `GET /sse` to the SSE stream, and every other `GET` except `/.well-known/...` and `/favicon.ico` to `handleBrowserRequest`. Everything else gets 404.
  - `runServer()` --- starts an `MHD_Daemon` with an internal polling thread and one worker thread per core. On macOS it first tries `launch_activate_socket("Listeners")` (launchd on-demand activation); otherwise it binds `127.0.0.1:<port>`. It waits for SIGTERM/SIGINT, closes the WebSockets and exits with `std::_Exit`, because a worker whose query MonitoringEngine holds never returns.
  - `main()` --- creates and destroys one BOSS context to run chibi's one-time initialisation, reads `--port` (default 5080), and calls `runServer` with a lambda that calls `currentWorker().evaluate()`.

- **`ExpressionParser.hpp`** --- included from BOSS's `Source/` tree (not in this repo; not an installed public header, so the build references the BOSS source tree directly). Provided by the fetched BOSS checkout under `build/boss-src/Source`, or `${BOSS_SOURCE_DIR}/Source` when overriding. Provides `boss::initialize_boss_context`, `boss::BossContextGuard`, `boss::eval_expr`, `boss::EvalResult` and the Scheme procedures `boss-print` and `convert-to-boss-expression`.

- **`launchd/uk.lsds.boss.mcpike.plist.in`** --- template for the macOS launchd agent (label `uk.lsds.boss.mcpike`) that activates McPike on demand when a client connects to port `MCPIKE_LAUNCHD_PORT` (default 5080). `MCPIKE_LAUNCHD_ALL_INTERFACES` (default `OFF`) changes the socket's `SockNodeName` from `127.0.0.1` to `0.0.0.0`; the socket stays IPv4-only because `runServer` serves only the first descriptor that `launch_activate_socket` returns. On macOS, `CMakeLists.txt` substitutes the port and address with `configure_file` and the McPike binary's path and directory with `file(GENERATE)`, and writes `build/uk.lsds.boss.mcpike.plist`. `README.md` describes installing and restarting the agent. The socket's `Bonjour` key makes launchd advertise the socket over multicast DNS as `_mcp._tcp.local`, even while McPike is not running.

## MCP endpoint

`POST http://localhost:5080/mcp`
Protocol version: `2024-11-05`
Single tool: `evaluate` with one required string argument `expression`.

McPike answers two print commands itself, before BOSS sees them, so they never wait for the monitor's approval. Each command changes the output of every client until the next command or a restart:
- `(PrintCompact On)` prints results on one line with `sexp_write_to_string`; `(PrintCompact Off)` (the default) prints them with BOSS's `boss-print`.
- `(PrintPrecision <digits>)` rounds every float in a result to that many digits after the decimal point (0 to 17); `(PrintPrecision Full)` (the default) stops rounding. Strings keep their digits.

The on-demand launchd instance is discoverable via Bonjour/mDNS as `_mcp._tcp.local` (port 5080, loopback-only unless the build sets `MCPIKE_LAUNCHD_ALL_INTERFACES=ON`). Note that Claude has no native mDNS discovery, so register it with a fixed URL: `claude mcp add --transport http mcpike http://localhost:5080/mcp`.
