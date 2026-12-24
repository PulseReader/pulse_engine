# pulse_engine

Loads, searches and follows logs away from whatever shows them. A desktop window, a terminal UI and an MCP server all drive it the same way: send a `Command`, read `Update`s.

```toml
[dependencies]
pulse_engine = { git = "ssh://git@github.com/PulseReader/pulse_engine.git", branch = "main" }
```

It depends on [pulse_core](https://github.com/PulseReader/pulse_core). It has no window, terminal or network code of its own. The caller supplies `Parts`: how to read this computer and servers, which log formats exist, and where settings are kept.

```rust
let engine = Engine::start(parts);
engine.commands.send_blocking(Command::Open {
    request: 1,
    project,
    sources: None,
    stream: true,
})?;
while let Ok(update) = engine.updates.recv_blocking() {}
```

Each `Open` adds a session, so several projects can be open at once. Commands and updates that concern one project carry its `session`, and `Close` ends it. SSH connections are shared: two projects on one server sign in once. If the last session that needed a question is closed, `Withdrawn` says to take the question away.

The engine does not keep passwords. To remember them, wrap the servers in [pulse_ssh](https://github.com/PulseReader/pulse_ssh)'s `Remembering` before putting them in `Parts`.

`updates` must keep being read, because the engine waits when it is full. `stop` tells every thread to end and returns whether they did within the time you give it.

## Read-only front ends

An MCP server or script can open and search logs without changing anything:

1. Wrap the settings in `ReadOnly`, so nothing is saved.
2. Answer every `Update::Question` with `Answer::Cancel`, so no password is ever asked for. Saved passwords can still be used through `Remembering::without_saving`.
3. Add files with `AddFiles` or `AddRemote`, then `Open` with `stream: false`.
4. Wait for `Ready`, then `Fetch`. A `Page` holds the matching lines, how many there are in total, and `next`, which is the `from` of the following page.

## Trying it without real logs

`pulse_engine::testing` has in-memory files, servers, a simple format and a settings store.

```sh
cargo test
```
