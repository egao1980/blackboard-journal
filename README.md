# blackboard-journal

`task-protocol` journal adapter for [`blackboard-protocol`](https://github.com/egao1980/blackboard-protocol). Section writes, KSAR enqueue, and workspace fork/merge append journal events. `replay-blackboard` rebuilds the board. No snapshot layer.

Protocol core stays dep-free. This is the persistence adapter — same split as `task-backend-sql` / `conversation-backend-sql`.

```lisp
(asdf:load-system "blackboard-journal")

(let* ((journal (stack-task:make-in-memory-journal))
       (bb (stack-blackboard-journal:make-journaled-blackboard
            :journal journal)))
  (stack-blackboard:write-section bb :a 1)
  (stack-blackboard-journal:replay-blackboard journal))
```

SQL durability is `task-backend-sql` under the same journal handle.

## License

MIT — see [LICENSE](LICENSE).
