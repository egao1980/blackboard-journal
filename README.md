# blackboard-journal

`task-protocol` journal adapter for [`blackboard-protocol`](https://github.com/egao1980/blackboard-protocol). Section updates, KSAR enqueue, and workspace fork/merge append journal events. `replay-blackboard` rebuilds the board. No snapshot layer.

Protocol core stays dep-free. This is the persistence adapter — same split as `task-backend-sql` / `conversation-backend-sql`.

```lisp
(asdf:load-system "blackboard-journal")

(let* ((journal (stack-task:make-in-memory-journal))
       (bb (stack-blackboard-journal:make-journaled-blackboard
            :journal journal)))
  (stack-blackboard:write-section bb :a 1)
  (stack-blackboard:update-sections
   bb (lambda (update)
        (stack-blackboard:write-section update :b 2)
        (stack-blackboard:remove-section update :a)))
  (stack-blackboard-journal:replay-blackboard journal))
```

SQL durability is `task-backend-sql` under the same journal handle.

## Order and what is journaled

- **One event per update, in memory order.** `enable-blackboard-journal` adds a section-write interceptor (id `blackboard-journal:blackboard-journal`) to the root board. It appends the event inside the lock of the board written, before the commit. `write-section`, `remove-section`, a direct `update-sections` and the commit of `merge-workspace` are each one event. Replay of a board written by several threads gives the board memory had.
- **A write the journal cannot record is refused.** The error of the append (for example `task-serialization-error` for a value that cannot be serialized) comes out of the write, and the section is unchanged.
- **Add gates first.** Interceptors run in the order they were added. One added after `enable-blackboard-journal` can refuse an update that is already in the journal.
- **Events.** A single write is `"write-section"` (`:workspace :key :value`), a single removal `"remove-section"` (`:workspace :key`), as in 0.1.0. An update of several sections is `"update-sections"` (`:workspace`, `:changes` as `(:write key value)` / `(:remove key)`). An update that changes nothing is not journaled.
- **Merge.** The sections a merge changes are journaled as its parent's update. The `"merge-workspace"` event that follows carries `:committed t`: replay completes the workspace and does not merge the sections again, so a `:fail-on-conflict` merge answered by a restart replays as it was answered. A `"merge-workspace"` event of 0.1.0 (no `:committed`) is replayed by merging.
- **Numbering.** The context counts the events of its task. It reads the journal once, in `enable-blackboard-journal`; an append does not read the history. Use one context per journal and task at a time.
- `enqueue-ksar`, `fork-workspace` and the `"merge-workspace"` event are appended after the call returns, as before.

## License

MIT — see [LICENSE](LICENSE).
