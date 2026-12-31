<p align="center">
  <img src="docs/logo.svg" alt="PulseReader logo" width="96">
</p>

<h1 align="center">pulse_engine</h1>

<p align="center">Loads, searches and follows logs away from whatever shows them.</p>

A desktop window, a terminal UI and an MCP server all drive it the same way: send a `Command`, read `Update`s.

| [The window](https://github.com/PulseReader/pulse_app) | [The terminal](https://github.com/PulseReader/pulse_tui) |
| --- | --- |
| <img src="https://raw.githubusercontent.com/PulseReader/pulse_app/main/docs/viewer.png" alt="The PulseReader app's log viewer"> | <img src="https://raw.githubusercontent.com/PulseReader/pulse_tui/main/docs/tui.png" alt="pulse-tui in a terminal"> |

```toml
[dependencies]
pulse_engine = { git = "ssh://git@github.com/PulseReader/pulse_engine.git", branch = "main" }
```

It depends on [pulse_core](https://github.com/PulseReader/pulse_core). It has no window, terminal or network code of its own. The caller supplies `Parts`: how to read this computer, servers and cloud storage, which log formats exist, and where settings are kept.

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

Searches run on their own thread. Until a new `Show` is answered, `Rows` for the view before it can still arrive, so check `view` before drawing. Only the last of several quick searches is answered.

For a `.gz`, `.bz2`, `.xz`, `.zst` or `.lz4` file, a `Reader` returns the unpacked bytes. If it can also read from any point, it says how long they are in `unpacked_size`, and only the lines asked for are read. Otherwise the whole file is read.

The engine does not keep passwords. To remember them, wrap the servers in [pulse_ssh](https://github.com/PulseReader/pulse_ssh)'s `Remembering` before putting them in `Parts`.

For cloud storage, put [pulse_cloud](https://github.com/PulseReader/pulse_cloud)'s `CloudClient` in `Parts::clouds`; it keeps access keys itself. `ConnectBucket` checks the sign-in, `Browse` lists a folder, `AddRemote` adds sets of files from it and `AddFolder` adds everything under it as one log. A bucket is saved once it connects, and `ForgetBucket` removes it when no project reads from it.

`Change` edits projects and sources, and each change is saved through `Parts::keeper`; [pulse_settings](https://github.com/PulseReader/pulse_settings) is the one that saves to disk. A server is saved once `Connect` succeeds, unless it matches one already set up on the computer, and `ForgetServer` removes it. Once a second the engine asks the keeper whether another program has written, and if so sends the new `Workspace`.

The engine also records when a project was made and last opened, when each source was last connected, and the format it was read as (`read_as`). A format you pick yourself stays in `format`. `Workspace::last_connected` gives the latest time among a project's sources.

`updates` must keep being read, because the engine waits when it is full. `stop` tells every thread to end and returns whether they did within the time you give it.

## Large logs

The engine keeps a small record for each line in memory and writes the line's text to a temporary file in `PulseReader/` under the system temp folder. Where other users can write to that temp folder, as with `/tmp` on Linux, the folder is `PulseReader-<user id>/`, so each user has their own. The file is deleted as soon as it is made, so nothing is left behind, but it takes about as much disk space as the logs that were read, and there is no size limit yet. If the disk is full the engine reports `ProblemKind::DiskFull`.

A front end does not get every row. `Parts::window` says how many it wants at a time (`pulse_engine::WINDOW` is 20,000), and `Rows` and `Earlier` carry that window:

- `trimmed` rows left the start (`Rows`) or the end (`Earlier`) of the window.
- `from` is where the new rows go in what is left, and `before` is how many matching rows are above the window.
- `total` and `counts` are for the whole view, not only the window.

`Scroll` moves the window: `Older`, `Newer`, `Latest`, or `Line` to bring one line into it. `FindHit` looks for the next or previous match in the whole view and answers with `Hit`; scroll to that line to show it. New lines move the window only while it is at the newest end.

## Diagnostic log

Set `Parts::diagnostics` to `Some(Diagnostics::at(path))` to keep a small file of what went wrong: when the engine started and stopped, the kind of each problem, and which session and source it was. It holds no log text, file names, server names or passwords. At 1 MB it is renamed to `path.1` and started again. On a Mac, `~/Library/Logs/PulseReader/engine.log` is the usual place.

## Read-only front ends

An MCP server or script can open and search logs without changing anything:

1. Wrap the settings in `ReadOnly`, so nothing is saved.
2. Answer every `Update::Question` with `Answer::Cancel`, so no password is ever asked for. Saved passwords can still be used through `Remembering::without_saving`.
3. Add files with `AddFiles`, `AddRemote` or `AddFolder`, then `Open` with `stream: false`.
4. Wait for `Ready`, then `Fetch`. A `Page` holds the matching lines, how many there are in total, and `next`, which is the `from` of the following page.

## Trying it without real logs

`pulse_engine::testing` has in-memory files, servers, a simple format and a settings store.

```sh
cargo test
cargo test --release --test soak -- --ignored
```

The second command writes and rotates logs for ten minutes and checks that no line is lost or repeated. `PULSE_SOAK_SECONDS` changes how long.
