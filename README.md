# McPike

McPike is a small [Model Context Protocol](https://modelcontextprotocol.io) (MCP) server for the
[BOSS](https://github.com/symbol-store/BOSS) query engine. It offers one MCP tool, `evaluate`,
which takes a BOSS expression, evaluates it with the engines that BOSS loaded at startup, and
returns the result as text.

## Requirements

- macOS or Linux. Starting McPike on demand through launchd works on macOS only.
- CMake 3.24 or newer, Git, GNU Make and a recent Clang or GCC.
- Network access to GitHub for the first build.

The build downloads and compiles BOSS, libmicrohttpd 0.9.77, nlohmann/json 3.11.3 and every
engine that you name, so you do not install any of them yourself. Downloaded archives are kept in
`~/.cmake-downloads/McPike`.

## Building with an engine pipeline

BOSS evaluates expressions with a pipeline of engines that you choose when you configure the
build. `BOSS_DEFAULT_ENGINES` lists those engines, separated by semicolons:

```sh
cmake -B build "-DBOSS_DEFAULT_ENGINES=FITSDKEngine;MailAppEngine;ArrowComputeEngine"
cmake --build build
```

The build writes the server to `build/McPike`. BOSS builds every listed engine and loads them as
its default pipeline when McPike starts. Each entry takes one of three forms:

| Entry | Repository and branch that BOSS builds |
|---|---|
| `ArrowComputeEngine` | `symbol-store/ArrowComputeEngine`, default branch |
| `little-big-h/RefinableSynopsisEngine` | `little-big-h/RefinableSynopsisEngine`, default branch |
| `little-big-h/RefinableSynopsisEngine:dev` | `little-big-h/RefinableSynopsisEngine`, branch `dev` |

To change the pipeline, run the `cmake -B build ...` command again with the new list, then
build again.

Further options:

- `-DBOSS_GIT_TAG=<branch|tag|commit>` builds another BOSS revision than `main`.
- `-DBOSS_SOURCE_DIR=/path/to/BOSS` uses an existing BOSS checkout, built in `<dir>/Release`,
  instead of cloning BOSS.
- `-DBOSS_BUILD_ENGINES="Namespace/Engine:Branch;..."` builds engines without adding them to the
  default pipeline.
- `-DGITHUB_TOKEN=...`, or the `GITHUB_TOKEN` environment variable, lets the build fetch engines
  from private repositories.

### Optional: approving queries with MonitoringEngine

McPike works without MonitoringEngine; it then evaluates every query as soon as it arrives. If you
want to review queries before BOSS evaluates them, add `MonitoringEngine` to the pipeline, for
example as its last entry:

```sh
cmake -B build "-DBOSS_DEFAULT_ENGINES=FITSDKEngine;MailAppEngine;ArrowComputeEngine;MonitoringEngine"
cmake --build build
```

MonitoringEngine needs two more things to build:

- CMake 4.3 or newer.
- Emscripten, with `emcmake` on the `PATH`. MonitoringEngine compiles BOSS to WebAssembly for its
  web page. If Emscripten reports that it cannot find Python, set `EMSDK_PYTHON` to a Python 3
  interpreter for the build, for example
  `EMSDK_PYTHON=/opt/homebrew/bin/python3 cmake --build build`.

MonitoringEngine holds every query that reaches it until someone approves or rejects it on its
web page:

```
http://localhost:5080/EvaluateInEngines/List/Monitoring/:/report/////index
```

On that page:

- **Approve** (Ctrl+Enter) releases the shown query, and **Reject** (Alt+Enter) asks for an
  optional reason and returns the rejection to the MCP client.
- The auto-approve menu approves every query for 1, 3, 5 or 10 minutes, or for 8 hours.
- Dragging an expression's head opens a menu that wraps the expression in `Hide` or `Synopsize`
  before you approve it.
- **Download query log** saves every query that you approved or rejected since the page loaded, as
  a `.bql` file. The page keeps the log in memory only, so a reload starts an empty log.

McPike accepts one monitor page at a time. When a second page connects, McPike closes the first
page's connection, and the first page shows that another monitor has taken over. Its Refresh
button takes over again.

## Running McPike

```sh
build/McPike             # listens on 127.0.0.1:5080
build/McPike --port 5081 # listens on another port
```

The MCP endpoint is `POST http://localhost:5080/mcp`.

To restart a McPike that you started from a shell, stop it with Ctrl+C (or `kill`, which sends
SIGTERM) and start it again.

## Starting McPike on demand with launchd (macOS)

On macOS, CMake writes a launchd agent to `build/uk.lsds.boss.mcpike.plist`. CMake fills in the
template `launchd/uk.lsds.boss.mcpike.plist.in` with the absolute path of `build/McPike` and
with the port, so the generated file needs no editing. The agent makes launchd listen on
`127.0.0.1:5080` and start McPike when the first client connects. launchd also advertises the
port over Bonjour as `_mcp._tcp.local`, even while McPike is not running; by default, only programs
on the same Mac can connect. launchd writes McPike's output to `/tmp/boss-mcp-out.log` and
`/tmp/boss-mcp-error.log`.

To listen on a different port, configure the build with `-DMCPIKE_LAUNCHD_PORT=<port>`.

To let other hosts connect, configure the build with `-DMCPIKE_LAUNCHD_ALL_INTERFACES=ON`. CMake
then sets the socket's address to `0.0.0.0`, and launchd accepts connections on every IPv4
address of the Mac. McPike accepts only the first socket that launchd passes to it, so the agent
does not listen on IPv6 addresses. McPike does not authenticate clients: every host that can
reach the port can evaluate any expression with every engine in the pipeline, including engines
that read local mail or files. Enable this option only on a network whose hosts you trust.

1. Install and load the agent:

   ```sh
   cp build/uk.lsds.boss.mcpike.plist ~/Library/LaunchAgents/
   launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/uk.lsds.boss.mcpike.plist
   ```

2. Check the agent. `launchctl print` shows `state = running` and a `pid` once a client has
   connected:

   ```sh
   launchctl print gui/$(id -u)/uk.lsds.boss.mcpike
   ```

### Restarting McPike

McPike keeps running after a rebuild, so it serves results from the old binary until it
restarts. Restart it in one of two ways, depending on what changed.

If only `build/McPike` changed, ask launchd to stop McPike and start it again:

```sh
launchctl kickstart -k gui/$(id -u)/uk.lsds.boss.mcpike
```

`launchctl kickstart -k` stops the running McPike process and starts the new binary at once,
without waiting for a client to connect. `launchctl print gui/$(id -u)/uk.lsds.boss.mcpike` then
shows a new `pid`.

If the plist changed (a different port, `MCPIKE_LAUNCHD_ALL_INTERFACES`, or a moved build
directory), launchd must read the plist again. Unload the agent, copy the new plist and load the
agent:

```sh
launchctl bootout gui/$(id -u)/uk.lsds.boss.mcpike
cp build/uk.lsds.boss.mcpike.plist ~/Library/LaunchAgents/
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/uk.lsds.boss.mcpike.plist
```

`launchctl bootout` can return before McPike has exited. If `launchctl bootstrap` then fails, wait
until `launchctl print gui/$(id -u)/uk.lsds.boss.mcpike` no longer finds the agent and run
`launchctl bootstrap` again.

Either way, the restart ends every query that MonitoringEngine is holding for approval, so the
clients that sent those queries receive no result. McPike also forgets `PrintCompact` and `PrintPrecision` and returns to
the defaults.

### Removing the agent

To remove the agent, run `launchctl bootout gui/$(id -u)/uk.lsds.boss.mcpike` and delete
`~/Library/LaunchAgents/uk.lsds.boss.mcpike.plist`.

## Connecting Claude Code

Claude Code cannot discover services over Bonjour, so register McPike with its fixed URL:

```sh
claude mcp add --transport http mcpike http://localhost:5080/mcp
```

The description of the `evaluate` tool lists the operators of every engine in the pipeline. After
you change the pipeline and restart McPike, run `/mcp` in Claude Code to reconnect, so that Claude
Code reads the new description.

## Reducing the size of results

By default McPike pretty-prints results and prints floats with full precision. A client can send
two commands through `evaluate`; McPike answers them itself, so MonitoringEngine never holds them:

| Command | Effect |
|---|---|
| `(PrintCompact On)` | prints each result on one line, without indentation |
| `(PrintCompact Off)` | pretty-prints results again (the default) |
| `(PrintPrecision 2)` | rounds every float in a result to 2 digits after the decimal point (0 to 17) |
| `(PrintPrecision Full)` | stops rounding (the default) |

The settings apply to every client of the server until the next command or until McPike restarts.

## Troubleshooting

- **The build stops with "Failed to rebase".** Someone force-pushed a branch that the build
  follows. CMake keeps one BOSS checkout at `build/boss-src` and one inside each engine's build,
  at `build/boss-build/<Engine>-prefix/src/<Engine>-build/BOSS-prefix/src/BOSS`. If
  `git -C <checkout> status` shows no local changes, reset that checkout to the remote branch with
  `git -C <checkout> reset --hard origin/<branch>` and build again.
- **The BOSS or engine build fails.** CMake writes the BOSS build's output, including the engine
  builds, to `build/BOSS-prefix/src/BOSS-stamp/BOSS-build-out.log`.
- **McPike does not answer under launchd.** Read `/tmp/boss-mcp-error.log` and
  `/tmp/boss-mcp-out.log`, and check the agent with `launchctl print`.
