# blackboard-journal

`task-protocol` journal adapter for [`blackboard-protocol`](https://github.com/egao1980/blackboard-protocol). Section updates, KSAR enqueue, and workspace fork, merge, discard and cancel append journal events. `replay-blackboard` rebuilds the board, from the newest snapshot when there is one.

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
- **Metadata** ([below](#who-wrote-and-why)). An event of a section update has `:metadata` when the board was given a function for it and it returned some.
- **Numbering.** The context counts the events of its task. It reads the journal once, in `enable-blackboard-journal`; an append does not read the history. Use one context per journal and task at a time.
- **Nested forks** (0.5.0). `"fork-workspace"` has `:board`, the name of the workspace whose board was forked, or NIL for the root. Replay forks from that board, so the workspace inherits from it and merges into it. An event without `:board` (before 0.5.0) replays as a child of the root, as it did.
- **Discard and cancel** (0.5.0). `discard-workspace` and `cancel-workspace` are `"discard-workspace"` and `"cancel-workspace"` events (`:name`; the `:reason` of a cancel is not kept). Replay takes the workspace off the board, or marks it `:cancelled` and drops its KSARs. What a handler still writes to a discarded workspace replays too, and stays off the board.
- **Names and forks (0.7.1).** Each fork carries its board step number as `:fork-id`. Later events identify their workspace by `:workspace-id`, including the source board of a nested fork. Reusing a name replaces the visible workspace. Late writes to the earlier board still reach its children without changing the replacement. Older events without an ID replay by name, so a previously ambiguous history remains ambiguous.
- **Without the agenda** (0.6.0). `(replay-blackboard journal :agenda nil)` restores the sections and the workspaces and no KSAR, so that what already ran does not run again. With `:blackboard` the watchers of that board are not activated by the replay, whatever `:agenda` is.
- **Detach** (0.6.0). `disable-blackboard-journal` takes the journal off a board: nothing is journaled from then on, and the board can be collected. The journal keeps its events and stays open.
- **Steps of only symbols** (0.8.1). A step such as `(:workspace nil :key :token :value t)` also has `:number`, its own number. In a list of only symbols the redaction of task-protocol 0.10.2 hides the element after a sensitive name, and the section would lose its value (#18).
- `enqueue-ksar`, `fork-workspace` and the `"merge-workspace"`, `"discard-workspace"` and `"cancel-workspace"` events are appended after the call returns.

## Who wrote, and why

```lisp
(defvar *who* nil)
(let ((bb (stack-blackboard-journal:make-journaled-blackboard
           :journal journal
           :metadata (lambda (board changes) (declare (ignore board changes)) *who*))))
  (let ((*who* '(:author "ann")))
    (stack-blackboard:write-section bb :plan "P"))
  (stack-blackboard-journal:section-last-event bb :plan)) ; → 2, (:author "ann"), :WRITE
```

- **`:metadata`** of `enable-blackboard-journal` and `make-journaled-blackboard`: a function of the board and its `section-change` list, called once per update, in the writing thread with the board's lock held. The plist it returns is kept in the event of the update, so a write and its author are one event. Metadata that cannot be serialized refuses the write, like a value.
- **`(section-last-event board key)`** → the number of the event that wrote or removed the section last, its metadata, and `:write` or `:remove`. The number names that version of the section: it is the same after a replay, a snapshot and a compaction. A replayed board answers like the one that was journaled. The fourth value (0.8.0) is the number of the event since which the section is there: its first write after it was removed last. Two versions with the same one have no removal between them, also when the journal was compacted.
- **`(section-changes board &key after keys)`** (0.8.0) → the changes of the root board's sections that the journal has, oldest first, as plists `(:event :time :kind :key :value :metadata)`. `:after` is an event number. After a compaction the journal has of the time before the last change of each section and no more; those have no `:time`. It reads the whole journal of the task.
- **`(annotate-section board key metadata)`** replaces the metadata of a section that did not change, as an `"annotate-section"` event. The value and the number stay and no watcher fires.
- A snapshot keeps the last event of each section. One taken before 0.7.0 does not have them: its sections answer NIL until they are written again. One taken before 0.8.0 does not say since when they are there.

## Snapshots

```lisp
(stack-blackboard-journal:snapshot-blackboard bb)   ; → the journal event
(stack-blackboard-journal:replay-blackboard journal) ; starts from it
(stack-blackboard-journal:snapshot-blackboard bb :compact t) ; → event, events removed
```

- **One event.** `snapshot-blackboard` appends the board step `"snapshot-blackboard"`: the root's sections (`:sections`, as `(key value)`) and what else the board is made of (`:steps`, as `(name result)`): each fork, each update of a workspace, each merge, discard and cancel, each KSAR still on the agenda. A workspace comes back with its own writes, its removals and its status.
- **Sensitive names** (0.8.2). The last event of a section is kept with the key in a vector, so that the redaction of the journal leaves its number alone when the key is, say, `:team/secrets` (#20).
- **Replay starts from the newest snapshot** and applies the events after it. The events before it are not applied. A journal with no snapshot replays as before, every event, oldest first; journals of 0.1.0 and 0.2.0 replay unchanged.
- **The agenda.** Without a snapshot, replay puts back every KSAR that was ever enqueued. A snapshot keeps only the ones on the agenda when it was taken.
- **Where it stands in the journal.** The snapshot is taken with the root board's lock held: writers of the root wait, and the snapshot is the board at its place in the journal. It reads the events since the last snapshot once, so take one when the tail has grown, not on every write.
- **Compaction.** `:compact t` removes the events before the snapshot from the journal (`task-protocol:delete-task-events-before`, task-protocol 0.10.0) and returns their number as the second value. An event appended while the snapshot was taken is after it and stays. The journal then holds the snapshot and the tail, and a replay reads no more than that. The task's `task-started` event goes with the rest; `enable-blackboard-journal` on the shortened journal appends a new one. A journal backend with no `delete-task-events-before` method signals, and the snapshot stays in the journal.
- **Measured** (in-memory journal, 100 000 writes, SBCL 2.6.11, Windows): replay of the whole history 33 ms; from a snapshot at its end 3.9 ms (the history is still read); after `:compact t` 0.05 ms. Taking the snapshot: 4.9 ms.
- **`task-protocol:compact-journal`.** Its `journal-snapshot` event keeps the board steps; replay applies them, oldest first (0.2.0 gave an empty board). It does not shorten a board's history.
- **Numbering.** `enable-blackboard-journal` continues from the largest number in a board step's key, so a journal that lost its oldest events does not reuse a key.

## License

MIT — see [LICENSE](LICENSE).
