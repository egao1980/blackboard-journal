(in-package #:blackboard-journal)

;;; Single persistence spine: section updates, KSAR agenda, workspace
;;; fork/merge are task-protocol journal events. Replay rebuilds the board.
;;; No parallel snapshot layer.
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

(defvar *replay-merge-changes* nil
  "Bound to a box (a list of one list) while replay redoes a journaled merge;
   the changes that merge commits are pushed into it, to be undone.")

(defclass blackboard-journal ()
  ((journal :initarg :journal :accessor blackboard-journal-journal)
   (task :initarg :task :accessor blackboard-journal-task)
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

(defun enable-blackboard-journal (bb journal &key task task-id)
  "Attach JOURNAL as the persistence spine of BB (keyed by the root board).

   From here on every section update of BB and of its workspaces is journaled
   by a section-write interceptor, inside the lock of the board written and
   before the commit: an update the journal cannot record signals and changes
   nothing. The interceptor is added last; one added after it can still refuse
   an update that is already in the journal, so add gates before this call.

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
      (setf (%journal-event-count ctx) (length (journal-events journal task)))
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

(defun make-journaled-blackboard (&key journal task task-id (max-concurrency 4))
  (let ((bb (make-blackboard :max-concurrency max-concurrency)))
    (enable-blackboard-journal bb (or journal (make-in-memory-journal))
                               :task task :task-id task-id)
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

(defun %append-step (ctx name result)
  "Append the board step NAME with RESULT as the next event of CTX's task."
  (unless *replaying-blackboard*
    (let ((task (blackboard-journal-task ctx))
          (journal (blackboard-journal-journal ctx))
          (result (canonicalize-value result)))
      (conc:with-lock ((%journal-lock ctx))
        (let* ((*task* task)
               (*journal* journal)
               (number (1+ (%journal-event-count ctx)))
               (event (make-instance 'step-completed
                                     :task-id (durable-task-id task)
                                     :name name
                                     :result result
                                     :idempotency-key
                                     (format nil "~a/~d" name number))))
          (append-event journal event)
          (setf (%journal-event-count ctx) number)
          (apply-event task event)
          event)))))

(defun %append-board-step (bb name result)
  (let ((ctx (board-journal-ctx bb)))
    (when ctx
      (%append-step ctx name result))))

(defun %change-plist (change)
  (ecase (section-change-kind change)
    (:write (list :write (section-change-key change)
                  (section-change-value change)))
    (:remove (list :remove (section-change-key change)))))

(defun %journal-section-changes (ctx root board changes)
  "The section-write interceptor: runs in the lock of BOARD, before the commit.
   One write or one removal keeps the event of 0.1.0; anything else is one
   \"update-sections\" event."
  (when (and changes (not *replaying-blackboard*))
    (let ((workspace (%workspace-name-of ctx root board))
          (change (first changes)))
      (cond
        ((rest changes)
         (%append-step ctx "update-sections"
                       (list :workspace workspace
                             :changes (mapcar #'%change-plist changes))))
        ((eq (section-change-kind change) :write)
         (%append-step ctx "write-section"
                       (list :workspace workspace
                             :key (section-change-key change)
                             :value (section-change-value change))))
        (t
         (%append-step ctx "remove-section"
                       (list :workspace workspace
                             :key (section-change-key change))))))))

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
                                  :step (ksar-step ksar))))))

(defmethod fork-workspace :around ((bb blackboard) name &key parent max-steps)
  (let ((ws (call-next-method))
        (ctx (board-journal-ctx bb)))
    (when ctx
      (conc:with-lock ((%journal-lock ctx))
        (setf (gethash (workspace-blackboard ws) (%journal-workspace-names ctx))
              (workspace-name ws)))
      (%append-step ctx "fork-workspace"
                    (list :name name
                          :parent (%parent-name parent)
                          :max-steps max-steps)))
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
                                :committed t)))))

(defun %target-board (root workspace-name)
  (if workspace-name
      (let ((ws (get-workspace root workspace-name)))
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

(defun %undo-change (change)
  (if (section-change-old-bound-p change)
      (list :write (section-change-key change) (section-change-old-value change))
      (list :remove (section-change-key change))))

(defun %complete-merged-workspace (root ws)
  "Complete WS on replay and leave the sections as they are: what its merge
   changed was journaled, and replayed, as an update of its parent. The merge
   is redone and the changes it commits are put back."
  (let ((*replay-merge-changes* (list nil)))
    (add-section-write-interceptor
     root '%replay-merge
     (lambda (board changes)
       (when *replay-merge-changes*
         (push (cons board changes) (first *replay-merge-changes*)))))
    (unwind-protect (merge-workspace ws :strategy :overwrite)
      (remove-section-write-interceptor root '%replay-merge))
    (loop for (board . changes) in (first *replay-merge-changes*)
          do (%apply-changes board (mapcar #'%undo-change changes)))))

(defun apply-board-event (board event)
  "Apply one journal EVENT to BOARD. Unknown events are ignored."
  (cond
    ((not (typep event 'step-completed))
     board)
    ((equal (step-name event) "write-section")
     (let* ((r (step-result event))
            (target (%target-board board (getf r :workspace))))
       (write-section target (getf r :key) (getf r :value))
       board))
    ((equal (step-name event) "remove-section")
     (let* ((r (step-result event))
            (target (%target-board board (getf r :workspace))))
       (remove-section target (getf r :key))
       board))
    ((equal (step-name event) "update-sections")
     (let* ((r (step-result event))
            (target (%target-board board (getf r :workspace))))
       (%apply-changes target (getf r :changes))
       board))
    ((equal (step-name event) "fork-workspace")
     (let ((r (step-result event)))
       (unless (get-workspace board (getf r :name))
         (fork-workspace board (getf r :name)
                         :parent (getf r :parent)
                         :max-steps (getf r :max-steps)))
       board))
    ((equal (step-name event) "merge-workspace")
     (let* ((r (step-result event))
            (ws (get-workspace board (getf r :name))))
       (when (and ws (not (eq (workspace-status ws) :completed)))
         (if (getf r :committed)
             (%complete-merged-workspace board ws)
             ;; An event of 0.1.0: the merge is all the journal has.
             (merge-workspace ws :strategy (or (getf r :strategy) :overwrite))))
       board))
    ((equal (step-name event) "enqueue-ksar")
     (let* ((r (step-result event))
            (ws-name (getf r :workspace))
            (ws (and ws-name (get-workspace board ws-name)))
            (target (or (and ws (workspace-blackboard ws)) board))
            (*replay-apply-agenda* t)
            (ksar (make-ksar :id (getf r :id)
                             :watcher-id (getf r :watcher-id)
                             :workspace ws
                             :blackboard target
                             :triggered-key (getf r :triggered-key)
                             :priority (or (getf r :priority) 0)
                             :status (or (getf r :status) :pending)
                             :step (or (getf r :step) 0))))
       (enqueue-ksar board ksar)
       board))
    (t board)))

(defun replay-blackboard (journal &key blackboard task task-id)
  "Rebuild BOARD (sections + agenda + workspace tree) from JOURNAL.
   TASK defaults to id \"blackboard\"."
  (let* ((*replaying-blackboard* t)
         (task (or task (make-durable-task :id (or task-id "blackboard"))))
         (bb (or blackboard (make-blackboard))))
    (dolist (event (journal-events journal task) bb)
      (apply-board-event bb event))))
