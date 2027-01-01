(in-package #:blackboard-journal)

;;; Single persistence spine: section updates, KSAR agenda, workspace
;;; fork/merge/discard/cancel are task-protocol journal events. Replay
;;; rebuilds the board.
;;; A snapshot is one more event of the same journal, not a second store.
;;;
;;; Order. A section update is journaled by a section-write interceptor:
;;; inside the lock of the board written, before the commit, one event per
;;; update. So the events of one board are in the order memory applied them,
;;; and an update the journal cannot record is refused. Every append takes the
;;; journal context's lock, which also guards its event count. Lock order is
;;; board, then context: nothing here touches a board while it holds the
;;; context's lock.

(defvar *board-journals* (make-hash-table :test 'eq)
  "Root blackboard → BLACKBOARD-JOURNAL. Guarded by *BOARD-JOURNALS-LOCK*.")

(defvar *board-journals-lock* (conc:make-lock :name "blackboard-journal boards"))

(defvar *replaying-blackboard* nil
  "When T, mutating GFs do not append (replay applies events itself).")

(defvar *replay-apply-agenda* nil
  "When T during replay, ENQUEUE-KSAR is allowed through.")

(defvar *replay-agenda* t
  "Bound by REPLAY-BLACKBOARD: NIL leaves the journaled KSARs out.")

(defvar *replay-discarded* nil
  "Bound by REPLAY-BLACKBOARD to a table name → workspace of the workspaces the
   journal discarded: one that is off the board can still be written, by a
   handler that runs in it or by the merge of a workspace forked from it.")

(defvar *fork-numbers* (conc:make-weak-hash-table :test 'eq :weakness :key)
  "Workspace board → fork step number. Survives reattaching a replayed board.")

(defvar *replay-forks* nil
  "During replay, fork step number → workspace, including displaced workspaces.")

(defvar *incremental-forks* (conc:make-weak-hash-table :test 'eq :weakness :key)
  "Root → fork table for callers applying events one at a time.")

(defun %fork-number (board)
  (conc:with-lock (*board-journals-lock*)
    (gethash board *fork-numbers*)))

(defun %remember-fork (ws number)
  (when number
    (conc:with-lock (*board-journals-lock*)
      (setf (gethash (workspace-blackboard ws) *fork-numbers*) number)))
  ws)

(defun %with-fork-number (board result)
  (let ((id (and board (%fork-number board))))
    (if id (list* :workspace-id id result) result)))

(defvar *section-events* (conc:make-weak-hash-table :test 'eq :weakness :key)
  "Board, a root or a workspace's → hash table from section key to the last
   event of the section on that board: (number kind metadata since). SINCE is the
   number of its first write after it was removed last; NIL for a removal. Made
   from the journaled events alone, as they are appended or replayed. Guarded by
   *SECTION-EVENTS-LOCK*.")

(defvar *section-events-lock* (conc:make-lock :name "section-events"))

(defun %note-section-event (board key kind number metadata
                            &optional (since nil since-p))
  "Note the last event of the section KEY of BOARD. SINCE is given when it is
   known, from a snapshot; else it follows from the event before."
  (conc:with-lock (*section-events-lock*)
    (let* ((events (or (gethash board *section-events*)
                       (setf (gethash board *section-events*)
                             (make-hash-table :test 'equal))))
           (last (gethash key events)))
      (setf (gethash key events)
            (list number kind metadata
                  (cond (since-p since)
                        ((eq kind :remove) nil)
                        ((eq :write (second last)) (fourth last))
                        (t number)))))))

(defun %note-changes (board changes number metadata)
  "Note the event NUMBER for CHANGES, (:write key value) and (:remove key)."
  (loop for (kind key) in changes
        do (%note-section-event board key kind number metadata)))

(defun %section-events (board)
  "The last event of each section of BOARD, as (key number kind metadata since)."
  (conc:with-lock (*section-events-lock*)
    (let ((events (gethash board *section-events*)))
      (when events
        (loop for key being the hash-keys of events using (hash-value event)
              collect (cons key event))))))

(defun section-last-event (bb key)
  "The journal event that wrote or removed the section KEY of BB last. Values:
   its number, the metadata it has now (ENABLE-BLACKBOARD-JOURNAL :METADATA,
   ANNOTATE-SECTION), :WRITE or :REMOVE, and the number of the event since which
   the section is there: its first write after it was removed last. That is NIL
   after a removal, and for a section a snapshot of 0.7.1 or earlier has. All
   NIL when BB has no such event.

   The number is stable: it is the same after a replay, a snapshot and a
   compaction, and a later event of the journal has a larger one. All sections
   of one update have the same event. BB is a root or a workspace's board; a
   workspace has the events of its own writes, not those of its parent. Read it
   inside UPDATE-SECTIONS of BB for the event of the value read there."
  (destructuring-bind (&optional number kind metadata since)
      (conc:with-lock (*section-events-lock*)
        (let ((events (gethash bb *section-events*)))
          (and events (gethash key events))))
    (values number metadata kind since)))

(defun %note-annotation (board key metadata)
  (%note-section-event board key :write (section-last-event board key) metadata))

(defclass blackboard-journal ()
  ((journal :initarg :journal :accessor blackboard-journal-journal)
   (task :initarg :task :accessor blackboard-journal-task)
   (metadata :initform nil :accessor %journal-metadata
             :documentation "Function of a board and its section changes: the
   metadata of their event, or NIL.")
   (lock :initform (conc:make-lock :name "blackboard-journal")
         :reader %journal-lock)
   (event-count :initform 0 :accessor %journal-event-count
                :documentation "Events of the task in the journal: read from
   the journal once, when it is attached to a board, then counted here.")
   (workspace-names :initform (make-hash-table :test 'eq)
                    :reader %journal-workspace-names
                    :documentation "Workspace board → workspace name.")))

(defun blackboard-journal-p (x)
  (typep x 'blackboard-journal))

(defun make-blackboard-journal (&key journal task task-id)
  (let* ((journal (or journal (make-in-memory-journal)))
         (task (or task (make-durable-task
                         :id (or task-id "blackboard")
                         :journal journal))))
    (setf (durable-task-journal task) journal)
    (make-instance 'blackboard-journal :journal journal :task task)))

(defun %step-number (event)
  "The number in the idempotency key of a board step, \"name/N\"; NIL for an
   event without one."
  (let* ((key (and (typep event 'step-completed)
                   (step-idempotency-key event)))
         (slash (and (stringp key) (position #\/ key :from-end t))))
    (and slash (parse-integer key :start (1+ slash) :junk-allowed t))))

(defun %snapshot-step-events (snapshot)
  "The steps a JOURNAL-SNAPSHOT of COMPACT-JOURNAL holds, oldest first."
  (let ((steps (mapcar (lambda (step)
                         (if (listp step) (event-from-plist step) step))
                       (snapshot-steps snapshot))))
    (stable-sort steps #'<
                 :key (lambda (step)
                        (or (event-seq step) (%step-number step) 0)))))

(defun %expand-events (events)
  "EVENTS with each JOURNAL-SNAPSHOT replaced by the steps it holds."
  (loop for event in events
        if (typep event 'journal-snapshot)
          append (%snapshot-step-events event)
        else
          collect event))

(defun %journal-count (journal task)
  "The number the newest event of TASK has: the largest number in a board
   step's key, or the number of events when that is more. A journal that lost
   its oldest events keeps its numbering this way."
  (let ((events (journal-events journal task)))
    (reduce #'max (%expand-events events)
            :key (lambda (event) (or (%step-number event) 0))
            :initial-value (length events))))

(defun enable-blackboard-journal (bb journal &key task task-id metadata)
  "Attach JOURNAL as the persistence spine of BB (keyed by the root board).

   From here on every section update of BB and of its workspaces is journaled
   by a section-write interceptor, inside the lock of the board written and
   before the commit: an update the journal cannot record signals and changes
   nothing. The interceptor is added last; one added after it can still refuse
   an update that is already in the journal, so add gates before this call.

   METADATA is a function of the board written and its list of SECTION-CHANGE,
   called once per update for a plist to keep in its event (who wrote, why), or
   NIL for none; SECTION-LAST-EVENT reads it back. It is called by the
   interceptor, in the writing thread with the board's lock held: it must be
   quick and must not read or write the board.

   One context per journal and task at a time: the count that numbers the
   events is read from JOURNAL here and kept in the context afterwards."
  (let* ((root (find-root-bb bb))
         (ctx (if (blackboard-journal-p journal)
                  journal
                  (make-blackboard-journal :journal journal
                                           :task task
                                           :task-id task-id)))
         (task (blackboard-journal-task ctx))
         (journal (blackboard-journal-journal ctx))
         (workspaces (list-workspaces root)))
    (conc:with-lock ((%journal-lock ctx))
      (let ((*task* task)
            (*journal* journal))
        (ensure-task-running task journal))
      (setf (%journal-metadata ctx) metadata
            (%journal-event-count ctx) (%journal-count journal task))
      (dolist (ws workspaces)
        (setf (gethash (workspace-blackboard ws) (%journal-workspace-names ctx))
              (workspace-name ws))))
    (conc:with-lock (*board-journals-lock*)
      (setf (gethash root *board-journals*) ctx))
    (add-section-write-interceptor
     root 'blackboard-journal
     (lambda (board changes)
       (%journal-section-changes ctx root board changes)))
    ctx))

(defun disable-blackboard-journal (bb)
  "Detach the journal of BB's root board; true when there was one.

   From here on nothing of the board or its workspaces is journaled, and the
   registry no longer holds the board, so a board that is done can be
   collected. The journal keeps its events and is not closed. Call it when the
   writers are done: an update that runs meanwhile may be journaled or not."
  (let ((root (find-root-bb bb)))
    (remove-section-write-interceptor root 'blackboard-journal)
    (conc:with-lock (*board-journals-lock*)
      (remhash root *board-journals*))))

(defun make-journaled-blackboard (&key journal task task-id metadata
                                    (max-concurrency 4))
  (let ((bb (make-blackboard :max-concurrency max-concurrency)))
    (enable-blackboard-journal bb (or journal (make-in-memory-journal))
                               :task task :task-id task-id :metadata metadata)
    bb))

(defun board-journal-ctx (bb)
  (let ((root (find-root-bb bb)))
    (conc:with-lock (*board-journals-lock*)
      (gethash root *board-journals*))))

(defun board-journal (bb)
  (let ((ctx (board-journal-ctx bb)))
    (and ctx (blackboard-journal-journal ctx))))

(defun board-journal-task (bb)
  (let ((ctx (board-journal-ctx bb)))
    (and ctx (blackboard-journal-task ctx))))

(defun %workspace-name-of (ctx root board)
  "The name of the workspace that owns BOARD; NIL for the ROOT board."
  (unless (eq board root)
    (or (conc:with-lock ((%journal-lock ctx))
          (gethash board (%journal-workspace-names ctx)))
        (error 'workspace-error
               :message "a write to a workspace board the journal does not know"))))

(defun %parent-name (parent)
  (cond
    ((null parent) nil)
    ((stringp parent) parent)
    ((typep parent 'workspace) (workspace-name parent))
    (t parent)))

(defun %mixed-step (result number)
  "RESULT, with its NUMBER when it is all symbols: in such a list the redaction
   of the journal hides what follows a sensitive name, :token, and the step
   would lose a key (#18)."
  (if (and result (every #'symbolp result))
      (append result (list :number number))
      result))

(defun %append-step-locked (ctx name result)
  "Append the board step NAME with RESULT as the next event of CTX's task.
   The caller holds the lock of CTX."
  (let* ((task (blackboard-journal-task ctx))
         (journal (blackboard-journal-journal ctx))
         (*task* task)
         (*journal* journal)
         (number (1+ (%journal-event-count ctx)))
         (event (make-instance 'step-completed
                               :task-id (durable-task-id task)
                               :name name
                               :result (%mixed-step result number)
                               :idempotency-key
                               (format nil "~a/~d" name number))))
    (append-event journal event)
    (setf (%journal-event-count ctx) number)
    (apply-event task event)
    event))

(defun %append-step (ctx name result)
  "Append the board step NAME with RESULT as the next event of CTX's task."
  (unless *replaying-blackboard*
    (let ((result (canonicalize-value result)))
      (conc:with-lock ((%journal-lock ctx))
        (%append-step-locked ctx name result)))))

(defun %append-board-step (bb name result &optional workspace)
  (let ((ctx (board-journal-ctx bb)))
    (when ctx
      (%append-step ctx name
                    (%with-fork-number (and workspace (workspace-blackboard workspace))
                                       result)))))

(defun %change-plist (change)
  (ecase (section-change-kind change)
    (:write (list :write (section-change-key change)
                  (section-change-value change)))
    (:remove (list :remove (section-change-key change)))))

(defun %journal-section-changes (ctx root board changes)
  "The section-write interceptor: runs in the lock of BOARD, before the commit.
   One write or one removal keeps the event of 0.1.0; anything else is one
   \"update-sections\" event. The event has :METADATA when there is some."
  (when (and changes (not *replaying-blackboard*))
    (let* ((workspace (%workspace-name-of ctx root board))
           (change (first changes))
           (metadata (and (%journal-metadata ctx)
                          (funcall (%journal-metadata ctx) board changes)))
           (tail (%with-fork-number board (and metadata (list :metadata metadata))))
           (event
             (cond
               ((rest changes)
                (%append-step ctx "update-sections"
                              (list* :workspace workspace
                                     :changes (mapcar #'%change-plist changes)
                                     tail)))
               ((eq (section-change-kind change) :write)
                (%append-step ctx "write-section"
                              (list* :workspace workspace
                                     :key (section-change-key change)
                                     :value (section-change-value change)
                                     tail)))
               (t
                (%append-step ctx "remove-section"
                              (list* :workspace workspace
                                     :key (section-change-key change)
                                     tail))))))
      (%note-changes board (mapcar #'%change-plist changes)
                     (%step-number event) metadata))))

(defun annotate-section (bb key metadata)
  "Give the section KEY of BB the metadata METADATA in place of what it has,
   and return METADATA. The value and the number of its last event stay, and no
   watcher fires: for what is known about a section that did not change, such
   as a new reason for the same value. Journaled as one event and replayed.
   Signals BLACKBOARD-ERROR when BB has no journal or no section KEY."
  (let* ((root (find-root-bb bb))
         (ctx (or (board-journal-ctx root)
                  (error 'blackboard-error
                         :message "an annotation on a board that has no journal"))))
    (update-sections
     bb
     (lambda (update)
       (unless (section-bound-p update key)
         (error 'blackboard-error
                :message (format nil "an annotation of the section ~s, which is not there"
                                 key)))
       (%append-step ctx "annotate-section"
                     (%with-fork-number bb
                                        (list :workspace (%workspace-name-of ctx root bb)
                                              :key key :metadata metadata)))
       (%note-annotation bb key metadata)))
    metadata))

(defmethod enqueue-ksar :around ((bb blackboard) ksar)
  (if (and *replaying-blackboard* (not *replay-apply-agenda*))
      ksar
      (prog1 (call-next-method)
        (%append-board-step (find-root-bb bb) "enqueue-ksar"
                            (list :id (ksar-id ksar)
                                  :watcher-id (ksar-watcher-id ksar)
                                  :workspace (let ((ws (ksar-workspace ksar)))
                                               (and ws (workspace-name ws)))
                                  :triggered-key (ksar-triggered-key ksar)
                                  :priority (ksar-priority ksar)
                                  :status (ksar-status ksar)
                                  :step (ksar-step ksar))
                            (ksar-workspace ksar)))))

(defmethod fork-workspace :around ((bb blackboard) name &key parent max-steps)
  (let* ((ctx (board-journal-ctx bb))
         (board (and ctx (%workspace-name-of ctx (find-root-bb bb) bb)))
         (ws (call-next-method)))
    (when ctx
      (conc:with-lock ((%journal-lock ctx))
        (setf (gethash (workspace-blackboard ws) (%journal-workspace-names ctx))
              (workspace-name ws))
        (unless *replaying-blackboard*
          ;; Allocate the fork identity and the event number under one lock.
          (let* ((id (1+ (%journal-event-count ctx)))
                 (result (list :name name :parent (%parent-name parent)
                               :max-steps max-steps :board board :fork-id id)))
            (%append-step-locked ctx "fork-workspace"
                                 (canonicalize-value (%with-fork-number bb result)))
            (%remember-fork ws id)))))
    ws))

(defmethod merge-workspace :around ((ws workspace) &key (strategy :overwrite))
  ;; The sections the merge changes are journaled as the parent's own update,
  ;; by the interceptor. This event completes the workspace: :COMMITTED says
  ;; that replay must not merge the sections again.
  (let ((root (find-root-bb (workspace-blackboard ws))))
    (prog1 (call-next-method)
      (%append-board-step root "merge-workspace"
                          (list :name (workspace-name ws)
                                :strategy strategy
                                :committed t) ws))))

(defmethod discard-workspace :around ((ws workspace))
  (prog1 (call-next-method)
    (%append-board-step (find-root-bb (workspace-blackboard ws))
                        "discard-workspace"
                        (list :name (workspace-name ws)) ws)))

(defmethod cancel-workspace :around ((ws workspace) &key reason)
  (declare (ignore reason))
  (prog1 (call-next-method)
    (%append-board-step (find-root-bb (workspace-blackboard ws))
                        "cancel-workspace"
                        (list :name (workspace-name ws)) ws)))

(defun %replayed-workspace (root name id)
  "Resolve a numbered fork exactly. Older events only have a name."
  (if id
      (or (gethash id *replay-forks*)
          (error 'workspace-error
                 :message (format nil "unknown fork ~d of ~s during replay" id name)))
      (or (get-workspace root name)
          (and *replay-discarded* (gethash name *replay-discarded*)))))

(defun %target-board (root workspace-name id)
  (if workspace-name
      (let ((ws (%replayed-workspace root workspace-name id)))
        (unless ws
          (error 'workspace-error
                 :message (format nil "unknown workspace ~s during replay"
                                  workspace-name)))
        (workspace-blackboard ws))
      root))

(defun %apply-changes (board changes)
  "Apply the journaled CHANGES, (:write key value) and (:remove key), to BOARD
   as one update."
  (update-sections
   board
   (lambda (update)
     (dolist (change changes)
       (destructuring-bind (kind key &optional value) change
         (ecase kind
           (:write (write-section update key value))
           (:remove (remove-section update key))))))))

(defun %step-changes (name r)
  "The changes of a journaled section update, (:write key value) and
   (:remove key)."
  (cond
    ((equal name "write-section")
     (list (list :write (getf r :key) (getf r :value))))
    ((equal name "remove-section")
     (list (list :remove (getf r :key))))
    (t (getf r :changes))))

(defun %apply-board-step (board name r &optional number)
  "Apply the board step NAME with its journaled result R to the root BOARD.
   A step with another name is ignored."
  (cond
    ((member name '("write-section" "remove-section" "update-sections")
             :test #'equal)
     (let ((target (%target-board board (getf r :workspace) (getf r :workspace-id)))
           (changes (%step-changes name r)))
       (%apply-changes target changes)
       (%note-changes target changes number (getf r :metadata))))
    ((equal name "annotate-section")
     (%note-annotation (%target-board board (getf r :workspace) (getf r :workspace-id))
                       (getf r :key) (getf r :metadata)))
    ((equal name "fork-workspace")
     (let ((id (getf r :fork-id))
           (key (getf r :name)))
       (when (if id (not (gethash id *replay-forks*)) (not (get-workspace board key)))
         (let* ((source (%target-board board (getf r :board) (getf r :workspace-id)))
                (ws (fork-workspace source key :parent (getf r :parent)
                                               :max-steps (getf r :max-steps))))
           ;; A legacy fork also has a step number. Keep it for new
           ;; references written after the journal is reattached.
           (when (or id number)
             (setf (gethash (or id number) *replay-forks*)
                   (%remember-fork ws (or id number))))))))
    ((equal name "merge-workspace")
     (let ((ws (%replayed-workspace board (getf r :name) (getf r :workspace-id))))
       (when (and ws (not (eq (workspace-status ws) :completed)))
         (if (getf r :committed)
             ;; What the merge changed was journaled, and replayed, as an
             ;; update of the board it merged into.
             (setf (workspace-status ws) :completed)
             ;; An event of 0.1.0: the merge is all the journal has.
             (merge-workspace ws :strategy (or (getf r :strategy) :overwrite))))))
    ((equal name "discard-workspace")
     (let ((ws (%replayed-workspace board (getf r :name) (getf r :workspace-id))))
       (when ws
         (when *replay-discarded*
           (setf (gethash (getf r :name) *replay-discarded*) ws))
         (discard-workspace ws))))
    ((equal name "cancel-workspace")
     (let ((ws (%replayed-workspace board (getf r :name) (getf r :workspace-id))))
       (when ws
         (cancel-workspace ws))))
    ((equal name "snapshot-blackboard")
     (%restore-snapshot board r))
    ((and *replay-agenda* (equal name "enqueue-ksar"))
     (let* ((ws-name (getf r :workspace))
            (ws (and ws-name (%replayed-workspace board ws-name (getf r :workspace-id))))
            (target (or (and ws (workspace-blackboard ws)) board))
            (*replay-apply-agenda* t))
       (enqueue-ksar board (make-ksar :id (getf r :id)
                                      :watcher-id (getf r :watcher-id)
                                      :workspace ws
                                      :blackboard target
                                      :triggered-key (getf r :triggered-key)
                                      :priority (or (getf r :priority) 0)
                                      :status (or (getf r :status) :pending)
                                      :step (or (getf r :step) 0)))))))

(defun apply-board-event (board event)
  "Apply one journal EVENT to BOARD and return BOARD.

   A board step is applied as it was journaled. A JOURNAL-SNAPSHOT of
   TASK-PROTOCOL:COMPACT-JOURNAL applies the board steps it holds, oldest
   first. Any other event is ignored."
  (let ((*replay-forks*
          (or *replay-forks*
              (conc:with-lock (*board-journals-lock*)
                (or (gethash board *incremental-forks*)
                    (setf (gethash board *incremental-forks*) (make-hash-table)))))))
    (typecase event
      (journal-snapshot
       (dolist (step (%snapshot-step-events event))
         (apply-board-event board step)))
      (step-completed
       (%apply-board-step board (step-name event) (step-result event)
                          (%step-number event))))
    board))

;;; Snapshots. A snapshot is the board step "snapshot-blackboard": the root's
;;; sections as they are, and what else the board is made of as the steps that
;;; made it (forks, the updates of workspaces, merges, the KSARs still on the
;;; agenda). The steps are taken from the journal, so a workspace comes back
;;; with its own writes and removals and its status, which the board does not
;;; give out.

(defun %snapshot-step-p (event)
  (and (typep event 'step-completed)
       (equal (step-name event) "snapshot-blackboard")))

(defun %retained-steps (events tail-length pending-ids)
  "What a snapshot keeps of EVENTS besides the root's sections, as a list of
   (name result number), oldest first.

   Kept: each fork, each update of a workspace, each merge, discard and
   cancel, and the KSARs that are still to run. A merge is kept as :COMMITTED:
   the root's sections in the snapshot already have what it wrote. A KSAR is
   still to run when its id is in PENDING-IDS (the agenda, read before the last
   TAIL-LENGTH events were appended) or when it is one of those last events."
  (let ((kept nil)               ; (in-tail-p name result number), newest first
        (tail-start (- (length events) tail-length)))
    (loop for event in events
          for position from 0
          for in-tail-p = (>= position tail-start)
          when (typep event 'step-completed)
            do (let ((name (step-name event))
                     (r (step-result event))
                     (number (%step-number event)))
                 (cond
                   ((equal name "snapshot-blackboard")
                    (setf kept (loop for step in (reverse (getf r :steps))
                                     collect (cons in-tail-p step))))
                   ((member name '("write-section" "remove-section"
                                   "update-sections" "annotate-section")
                            :test #'equal)
                    (when (getf r :workspace)
                      (push (list in-tail-p name r number) kept)))
                   ((equal name "merge-workspace")
                    (push (list in-tail-p name
                                (if (getf r :committed) r (list* :committed t r))
                                number)
                          kept))
                   ((member name '("fork-workspace" "discard-workspace"
                                   "cancel-workspace" "enqueue-ksar")
                            :test #'equal)
                    (push (list in-tail-p name r number) kept)))))
    (loop for (in-tail-p . step) in (nreverse kept)
          for (name r) = step
          when (or in-tail-p
                   (not (equal name "enqueue-ksar"))
                   (member (getf r :id) pending-ids :test #'equal))
            collect step)))

(defun snapshot-blackboard (bb &key compact)
  "Append a snapshot of BB's board to its journal, as one event, and return
   the event. REPLAY-BLACKBOARD then starts from it: the events before the
   newest snapshot are not applied.

   The snapshot holds the root's sections, every workspace with its own
   writes, removals and status, and the KSARs on the agenda. It is taken with
   the root board's lock held, so it is the board at its place in the journal;
   writers of the root wait for it, and it reads the events since the last
   snapshot once. A KSAR that left the agenda before the snapshot is not in
   it. Signals BLACKBOARD-ERROR when BB has no journal.

   With COMPACT the events before the snapshot are then removed from the
   journal (TASK-PROTOCOL:DELETE-TASK-EVENTS-BEFORE), and the second value is
   their number; an event appended meanwhile is after the snapshot and stays.
   A journal that cannot remove them signals, and the snapshot stays in it."
  (let* ((root (find-root-bb bb))
         (ctx (or (board-journal-ctx root)
                  (error 'blackboard-error
                         :message "a snapshot of a board that has no journal")))
         (journal (blackboard-journal-journal ctx))
         (task (blackboard-journal-task ctx))
         (count-before (conc:with-lock ((%journal-lock ctx))
                         (%journal-event-count ctx)))
         (pending-ids (mapcar #'ksar-id (agenda-contents root)))
         (event
           (update-sections
            root
            (lambda (update)
              (let ((sections
                      (canonicalize-value
                       (loop for key in (list-sections update)
                             collect (list key (read-section update key))))))
                (conc:with-lock ((%journal-lock ctx))
                  (let* ((events (%expand-events (journal-events journal task)))
                         (tail-length (- (%journal-event-count ctx)
                                         count-before))
                         (steps (%retained-steps events tail-length
                                                 pending-ids)))
                    (%append-step-locked ctx "snapshot-blackboard"
                                         (list :sections sections
                                               :events (canonicalize-value
                                                        ;; a vector holds names: the
                                                        ;; redaction keeps the number
                                                        ;; after :team/secrets
                                                        (loop for (key . event) in (%section-events root)
                                                              collect (cons (vector key) event)))
                                               :steps steps)))))))))
    (values event
            (when compact
              (delete-task-events-before journal task (event-seq event))))))

(defun %snapshot-events (r)
  "The last events of the sections in the snapshot R, as %SECTION-EVENTS gives
   them. The key is in a vector, or bare in a snapshot before 0.8.2."
  (loop for (key . event) in (getf r :events)
        collect (cons (if (simple-vector-p key) (svref key 0) key) event)))

(defun %restore-snapshot (board r)
  "Put the journaled snapshot R on the root BOARD: its sections as one update,
   the last events of them, then the steps it kept."
  (%apply-changes board (loop for (key value) in (getf r :sections)
                              collect (list :write key value)))
  (loop for (key number kind metadata since) in (%snapshot-events r)
        do (%note-section-event board key kind number metadata since))
  (loop for (name result number) in (getf r :steps)
        do (%apply-board-step board name result number)))

(defun replay-blackboard (journal &key blackboard task task-id (agenda t))
  "Rebuild BOARD (sections + agenda + workspace tree) from JOURNAL.
   TASK defaults to id \"blackboard\".

   With a snapshot in JOURNAL (SNAPSHOT-BLACKBOARD) the replay starts from the
   newest one and applies the events after it; the events before it are not
   applied. Without one every event is applied, oldest first.

   AGENDA NIL leaves the agenda empty: the sections and the workspaces come
   back, and no KSAR does, one that ran already included. Replay itself never
   activates a watcher of BLACKBOARD."
  (let* ((*replaying-blackboard* t)
         (*replay-agenda* agenda)
         (*replay-forks* (make-hash-table))
         (*replay-discarded* (make-hash-table :test 'equal))
         (task (or task (make-durable-task :id (or task-id "blackboard"))))
         (bb (or blackboard (make-blackboard)))
         (events (%expand-events (journal-events journal task)))
         (newest (position-if #'%snapshot-step-p events :from-end t)))
    (dolist (event (if newest (nthcdr newest events) events) bb)
      (apply-board-event bb event))))

(defun %snapshot-changes (r seen)
  "The last change of each section in the snapshot R, as SECTION-CHANGES gives
   them, but for those in SEEN, a table from section key to the last event."
  (loop for (key number kind metadata) in (%snapshot-events r)
        unless (eql number (gethash key seen))
          collect (list :event number :time nil :kind kind :key key
                        :value (second (assoc key (getf r :sections) :test #'equal))
                        :metadata metadata)))

(defun section-changes (bb &key (after 0) keys)
  "The changes of the sections of BB's root board that its journal has, oldest
   first, each a plist:

     :EVENT     the number of the event (SECTION-LAST-EVENT); the sections of one
                update share it
     :TIME      the timestamp of the event, or NIL when only a snapshot has it
     :KIND      :WRITE or :REMOVE
     :KEY       the section
     :VALUE     what was written
     :METADATA  the metadata the event was written with

   Only those after the event number AFTER and, with KEYS, of these sections. The
   changes of workspaces are not among them; a merge is a change.

   After SNAPSHOT-BLACKBOARD :COMPACT the journal has of the time before only the
   last change of each section. NIL when BB has no journal. Reads the journal of
   the task once."
  (let* ((ctx (board-journal-ctx (find-root-bb bb)))
         (seen (make-hash-table :test 'equal))
         (found '()))
    (when ctx
      (dolist (event (%expand-events (journal-events (blackboard-journal-journal ctx)
                                                     (blackboard-journal-task ctx))))
        (when (typep event 'step-completed)
          (let ((name (step-name event))
                (r (step-result event)))
            (dolist (change
                     (cond
                       ((equal name "snapshot-blackboard")
                        (sort (%snapshot-changes r seen) #'<
                              :key (lambda (change) (getf change :event))))
                       ((and (member name '("write-section" "remove-section" "update-sections")
                                     :test #'equal)
                             (null (getf r :workspace)))
                        (loop for (kind key value) in (%step-changes name r)
                              collect (list :event (%step-number event)
                                            :time (event-timestamp event)
                                            :kind kind :key key :value value
                                            :metadata (getf r :metadata))))))
              (let ((key (getf change :key)))
                (setf (gethash key seen) (getf change :event))
                (when (and (> (getf change :event) after)
                           (or (null keys) (member key keys :test #'equal)))
                  (push change found)))))))
      (nreverse found))))
