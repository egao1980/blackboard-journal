(in-package #:blackboard-journal/tests)

(defun %section-alist (bb)
  (sort (mapcar (lambda (k) (cons k (read-section bb k)))
                (list-sections bb))
        #'string< :key (lambda (p) (string (car p)))))

(defun %workspace-names (bb)
  (sort (mapcar #'workspace-name (list-workspaces bb)) #'string<))

(deftest journal-write-fork-merge-replay
  (let* ((journal (task:make-in-memory-journal))
         (bb (make-journaled-blackboard :journal journal :task-id "board-1")))
    (write-section bb :a 1)
    (write-section bb :b "keep")
    (let ((ws (fork-workspace bb "child")))
      (write-section (workspace-blackboard ws) :a 9)
      (write-section (workspace-blackboard ws) :c 3)
      (merge-workspace ws :strategy :overwrite))
    (ok (eql 9 (read-section bb :a)))
    (ok (equal "keep" (read-section bb :b)))
    (ok (eql 3 (read-section bb :c)))
    (let* ((fresh (make-blackboard))
           (replayed (replay-blackboard journal :blackboard fresh :task-id "board-1")))
      (ok (equal (%section-alist bb) (%section-alist replayed)))
      (ok (equal (%workspace-names bb) (%workspace-names replayed)))
      (ok (eq :completed
              (workspace-status (get-workspace replayed "child")))))))

(deftest-parametrize journal-merge-strategy-replay
    ((strategy expected-a expected-c)
     (:overwrite 9 3)
     (:union 1 3))
  (let* ((journal (task:make-in-memory-journal))
         (bb (make-journaled-blackboard :journal journal :task-id "board-merge")))
    (write-section bb :a 1)
    (let ((ws (fork-workspace bb "child")))
      (write-section (workspace-blackboard ws) :a 9)
      (write-section (workspace-blackboard ws) :c 3)
      (merge-workspace ws :strategy strategy))
    (ok (eql expected-a (read-section bb :a)))
    (ok (eql expected-c (read-section bb :c)))
    (let ((replayed (replay-blackboard
                     (task:copy-in-memory-journal journal)
                     :task-id "board-merge")))
      (ok (equal (%section-alist bb) (%section-alist replayed))))))

(deftest journal-remove-section-replay
  (let* ((journal (task:make-in-memory-journal))
         (bb (make-journaled-blackboard :journal journal)))
    (write-section bb :keep 1)
    (write-section bb :drop 2)
    (remove-section bb :drop)
    (let ((replayed (replay-blackboard journal)))
      (ok (equal (%section-alist bb) (%section-alist replayed)))
      (ng (section-bound-p replayed :drop)))))

(deftest journal-agenda-enqueue-replay
  (let* ((journal (task:make-in-memory-journal))
         (bb (make-journaled-blackboard :journal journal :task-id "agenda"))
         (ksar (make-ksar :watcher-id 'echo :priority 3 :triggered-key :ping)))
    (write-section bb :ping 1)
    (enqueue-ksar bb ksar)
    (ok (= 1 (agenda-size bb)))
    (let ((replayed (replay-blackboard journal :task-id "agenda")))
      (ok (equal (%section-alist bb) (%section-alist replayed)))
      (ok (= 1 (agenda-size replayed)))
      (ok (eql 3 (ksar-priority (first (agenda-contents replayed))))))))

;;; Issue #3: order, direct updates, the sequence number, refused writes.

(defun %board-steps (bb)
  "The journaled board steps of BB, oldest first, as (name result key)."
  (loop for event in (task:journal-events (board-journal bb)
                                          (board-journal-task bb))
        when (typep event 'task:step-completed)
          collect (list (task:step-name event)
                        (task:step-result event)
                        (task:step-idempotency-key event))))

(defun %count-concurrently (bb key &key (threads 8) (writes 150))
  "Have THREADS threads add 1 to section KEY of BB, WRITES times each."
  (let ((workers
          (loop for n below threads
                collect (conc:make-thread
                         (lambda ()
                           (dotimes (i writes)
                             (write-section bb key 1 :merge-fn #'+)))
                         :name (format nil "writer-~d" n)))))
    (mapc #'conc:join-thread workers)
    (* threads writes)))

(defclass counting-journal (task:in-memory-journal)
  ((reads :initform 0 :accessor journal-reads))
  (:documentation "Counts the reads of its whole history."))

(defmethod task:journal-events :before ((journal counting-journal) task)
  (declare (ignore task))
  (incf (journal-reads journal)))

(deftest journal-order-is-memory-order-under-writers
  (let* ((journal (task:make-in-memory-journal))
         (bb (make-journaled-blackboard :journal journal :task-id "order")))
    (write-section bb :n 0)
    (let* ((total (%count-concurrently bb :n))
           (journaled (loop for (name result) in (%board-steps bb)
                            when (equal name "write-section")
                              collect (getf result :value))))
      (ok (eql total (read-section bb :n)))
      (ok (equal (loop for n from 0 to total collect n) journaled)
          "each write is journaled at the place memory applied it")
      (ok (eql total (read-section (replay-blackboard journal :task-id "order")
                                   :n))))))

(deftest journal-keys-are-unique-under-writers
  (let* ((bb (make-journaled-blackboard :task-id "keys"))
         (child (workspace-blackboard (fork-workspace bb "child"))))
    (write-section bb :n 0)
    (write-section child :n 0)
    (let ((other (conc:make-thread
                  (lambda () (%count-concurrently child :n :threads 4))
                  :name "workspace-writers")))
      (%count-concurrently bb :n :threads 4)
      (conc:join-thread other))
    (let ((keys (mapcar #'third (%board-steps bb))))
      (ok (= (+ 3 (* 2 4 150)) (length keys)))
      (ok (= (length keys)
             (length (remove-duplicates keys :test #'equal)))))))

(deftest journal-append-does-not-read-the-history
  (let* ((journal (make-instance 'counting-journal))
         (bb (make-journaled-blackboard :journal journal :task-id "seq")))
    (setf (journal-reads journal) 0)
    (dotimes (i 10)
      (write-section bb :n i))
    (fork-workspace bb "child")
    (ok (zerop (journal-reads journal)))
    (ok (equal '("write-section/2" "write-section/3")
               (subseq (mapcar #'third (%board-steps bb)) 0 2))
        "keys number the events of the task from its start")))

(deftest journal-sequence-continues-after-replay
  (let* ((journal (task:make-in-memory-journal))
         (bb (make-journaled-blackboard :journal journal :task-id "again")))
    (write-section bb :a 1)
    (write-section bb :b 2)
    (let ((replayed (replay-blackboard journal :task-id "again")))
      (enable-blackboard-journal replayed journal :task-id "again")
      (write-section replayed :c 3)
      (let ((keys (mapcar #'third (%board-steps replayed))))
        (ok (= 3 (length keys)))
        (ok (= 3 (length (remove-duplicates keys :test #'equal))))))))

(deftest journal-direct-update-is-one-event
  (let* ((journal (task:make-in-memory-journal))
         (bb (make-journaled-blackboard :journal journal :task-id "update")))
    (write-section bb :a 1)
    (write-section bb :c 3)
    (let ((before (length (%board-steps bb))))
      (update-sections bb
                       (lambda (update)
                         (write-section update :a (1+ (read-section update :a)))
                         (write-section update :b "new")
                         (remove-section update :c)))
      (let ((steps (%board-steps bb)))
        (ok (= (1+ before) (length steps)))
        (ok (equal "update-sections" (first (first (last steps)))))))
    (ok (eql 2 (read-section bb :a)))
    (let ((replayed (replay-blackboard journal :task-id "update")))
      (ok (equal (%section-alist bb) (%section-alist replayed)))
      (ng (section-bound-p replayed :c)))))

(deftest journal-update-without-changes-is-no-event
  (let ((bb (make-journaled-blackboard :task-id "read-only")))
    (write-section bb :a 1)
    (let ((before (length (%board-steps bb))))
      (ok (eql 1 (update-sections bb (lambda (update)
                                       (read-section update :a)))))
      (ok (= before (length (%board-steps bb)))))))

(deftest journal-refuses-a-write-it-cannot-record
  (let* ((journal (task:make-in-memory-journal))
         (bb (make-journaled-blackboard :journal journal :task-id "refuse")))
    (write-section bb :a 1)
    (ok (signals (write-section bb :a (lambda () 2))
                 'task:task-serialization-error))
    (ok (signals (write-section bb :b (lambda () 2))
                 'task:task-serialization-error))
    (ok (eql 1 (read-section bb :a)) "the board keeps what the journal has")
    (ng (section-bound-p bb :b))
    (ok (equal (%section-alist bb)
               (%section-alist (replay-blackboard journal :task-id "refuse"))))))

(deftest journal-merge-is-one-update-and-replays-its-answer
  (let* ((journal (task:make-in-memory-journal))
         (bb (make-journaled-blackboard :journal journal :task-id "answer")))
    (write-section bb :a 1)
    (let ((ws (fork-workspace bb "child")))
      (write-section (workspace-blackboard ws) :a 9)
      (write-section (workspace-blackboard ws) :c 3)
      (write-section bb :a 2)
      (let ((before (length (%board-steps bb))))
        (with-auto-use-parent
            (merge-workspace ws :strategy :fail-on-conflict))
        ;; :a keeps the parent's value, so the merge writes :c alone.
        (ok (equal '("write-section" "merge-workspace")
                   (mapcar #'first (nthcdr before (%board-steps bb)))))))
    (ok (eql 2 (read-section bb :a)))
    (ok (eql 3 (read-section bb :c)))
    (let ((replayed (replay-blackboard journal :task-id "answer")))
      (ok (equal (%section-alist bb) (%section-alist replayed)))
      (ok (eq :completed (workspace-status (get-workspace replayed "child")))))))

(deftest journal-merge-with-a-removal-replays
  (let* ((journal (task:make-in-memory-journal))
         (bb (make-journaled-blackboard :journal journal :task-id "removal")))
    (write-section bb :base 0)
    (write-section bb :keep 1)
    (let* ((ws (fork-workspace bb "child"))
           (child (workspace-blackboard ws)))
      (write-section child :x 1)
      (remove-section child :base)
      (merge-workspace ws)
      (ok (equal "update-sections"
                 (first (first (last (%board-steps bb) 2))))))
    ;; A write after the merge must survive the replay of the merge.
    (write-section bb :base "again")
    (let ((replayed (replay-blackboard journal :task-id "removal")))
      (ok (equal (%section-alist bb) (%section-alist replayed)))
      (ok (equal "again" (read-section replayed :base))))))

(defun %record-steps (journal task-id steps)
  "Append STEPS, each (name . result), to JOURNAL as board events of TASK-ID."
  (loop for (name . result) in steps
        for number from 1
        do (task:append-event
            journal
            (make-instance 'task:step-completed
                           :task-id task-id :name name :result result
                           :idempotency-key (format nil "~a/~d" name number)))))

(deftest journal-replay-does-not-merge-committed-sections-again
  ;; A section the merge wrote and the parent lost before the merge event was
  ;; journaled: replay follows the journal and does not write it again.
  (let ((journal (task:make-in-memory-journal)))
    (%record-steps
     journal "late"
     '(("fork-workspace" :name "child" :parent nil :max-steps nil)
       ("write-section" :workspace "child" :key :x :value 1)
       ("write-section" :workspace nil :key :x :value 1)
       ("remove-section" :workspace nil :key :x)
       ("merge-workspace" :name "child" :strategy :overwrite :committed t)))
    (let ((replayed (replay-blackboard journal :task-id "late")))
      (ng (section-bound-p replayed :x))
      (ok (eq :completed (workspace-status (get-workspace replayed "child")))))))

(deftest journal-of-0.1.0-replays
  ;; 0.1.0 wrote one event per section and a merge event without :committed.
  (let ((journal (task:make-in-memory-journal)))
    (%record-steps
     journal "old"
     '(("write-section" :workspace nil :key :a :value 1)
       ("fork-workspace" :name "child" :parent nil :max-steps nil)
       ("write-section" :workspace "child" :key :a :value 9)
       ("write-section" :workspace "child" :key :c :value 3)
       ("merge-workspace" :name "child" :strategy :overwrite)))
    (let ((replayed (replay-blackboard journal :task-id "old")))
      (ok (equal '((:a . 9) (:c . 3)) (%section-alist replayed)))
      (ok (eq :completed (workspace-status (get-workspace replayed "child")))))))

(deftest journal-workspace-writes-after-replay
  (let* ((journal (task:make-in-memory-journal))
         (bb (make-journaled-blackboard :journal journal :task-id "ws")))
    (write-section bb :a 1)
    (fork-workspace bb "child")
    (let ((replayed (replay-blackboard journal :task-id "ws")))
      (enable-blackboard-journal replayed journal :task-id "ws")
      (write-section (workspace-blackboard (get-workspace replayed "child"))
                     :b 2)
      (ok (equal '(:workspace "child" :key :b :value 2 :workspace-id 3)
                 (second (first (last (%board-steps replayed))))))
      (let ((again (replay-blackboard journal :task-id "ws")))
        (ok (eql 2 (read-section
                    (workspace-blackboard (get-workspace again "child"))
                    :b)))
        (ng (section-bound-p again :b))))))

;;; Issue #5: a journal compacted by task-protocol, snapshots, compaction.

(deftest journal-compacted-by-task-protocol-replays
  ;; COMPACT-JOURNAL folds the board steps into one JOURNAL-SNAPSHOT event.
  (let* ((journal (task:make-in-memory-journal))
         (bb (make-journaled-blackboard :journal journal :task-id "compact")))
    (write-section bb :a 1)
    (write-section bb :b 2)
    (write-section (workspace-blackboard (fork-workspace bb "child")) :c 3)
    (remove-section bb :b)
    (task:compact-journal journal (board-journal-task bb))
    (ok (= 1 (length (task:journal-events journal (board-journal-task bb)))))
    (write-section bb :d 4)
    (let ((replayed (replay-blackboard journal :task-id "compact")))
      (ok (equal '((:a . 1) (:d . 4)) (%section-alist replayed)))
      (ok (equal '((:a . 1) (:c . 3) (:d . 4))
                 (%section-alist
                  (workspace-blackboard (get-workspace replayed "child"))))
          "the workspace shows the root's sections under its own")
      ;; The numbering goes on after the events the snapshot stands for.
      (enable-blackboard-journal replayed journal :task-id "compact")
      (write-section replayed :e 5)
      (ok (equal "write-section/8"
                 (third (first (last (%board-steps replayed)))))))))

(defun %workspace-state (bb)
  "Each workspace of BB as (name status sections), by name."
  (sort (mapcar (lambda (ws)
                  (list (workspace-name ws) (workspace-status ws)
                        (%section-alist (workspace-blackboard ws))))
                (list-workspaces bb))
        #'string< :key #'first))

(defun %busy-board (journal task-id)
  "A journaled board with root sections, an open workspace that wrote and
   removed, a merged workspace and one pending KSAR."
  (let* ((bb (make-journaled-blackboard :journal journal :task-id task-id))
         (open (workspace-blackboard (fork-workspace bb "open")))
         (done (fork-workspace bb "done")))
    (write-section bb :a 1)
    (write-section bb :b "two")
    (write-section bb :gone 0)
    (write-section open :a 10)
    (write-section open :w '(1 2))
    (remove-section open :b)
    (write-section (workspace-blackboard done) :m 5)
    (merge-workspace done)
    (remove-section bb :gone)
    (enqueue-ksar bb (make-ksar :watcher-id 'echo :priority 3
                                :triggered-key :a))
    bb))

(defun %same-board-p (bb replayed)
  (and (equal (%section-alist bb) (%section-alist replayed))
       (equal (%workspace-state bb) (%workspace-state replayed))
       (= (agenda-size bb) (agenda-size replayed))))

(deftest journal-snapshot-is-one-event-and-replays
  (let* ((journal (task:make-in-memory-journal))
         (bb (%busy-board journal "snap"))
         (before (length (%board-steps bb)))
         (event (snapshot-blackboard bb)))
    (ok (typep event 'task:step-completed))
    (ok (= (1+ before) (length (%board-steps bb))))
    (ok (equal "snapshot-blackboard" (first (first (last (%board-steps bb))))))
    (ok (%same-board-p bb (replay-blackboard journal :task-id "snap")))
    ;; The tail: the root, the open workspace, a new one, the agenda.
    (write-section bb :a 2)
    (remove-section bb :b)
    (write-section (workspace-blackboard (get-workspace bb "open")) :late t)
    (merge-workspace (get-workspace bb "open"))
    (write-section (workspace-blackboard (fork-workspace bb "new")) :n 1)
    (enqueue-ksar bb (make-ksar :watcher-id 'echo :triggered-key :b))
    (let ((replayed (replay-blackboard journal :task-id "snap")))
      (ok (%same-board-p bb replayed))
      (ok (= 2 (agenda-size replayed)))
      (ng (section-bound-p replayed :b))
      ;; A context on the replayed board goes on numbering.
      (enable-blackboard-journal replayed journal :task-id "snap")
      (write-section replayed :z 26)
      (let ((keys (mapcar #'third (%board-steps replayed))))
        (ok (= (length keys)
               (length (remove-duplicates keys :test #'equal))))))))

(deftest journal-replay-starts-at-the-newest-snapshot
  ;; What is before the newest snapshot is not applied: the sections :old and
  ;; :older are in no snapshot that counts.
  (let ((journal (task:make-in-memory-journal)))
    (%record-steps
     journal "newest"
     '(("write-section" :workspace nil :key :older :value 1)
       ("snapshot-blackboard" :sections ((:old 1)) :steps nil)
       ("write-section" :workspace nil :key :old :value 2)
       ("snapshot-blackboard"
        :sections ((:a 1) (:b 2))
        :steps (("fork-workspace" (:name "child" :parent nil :max-steps nil))
                ("write-section" (:workspace "child" :key :c :value 3))))
       ("write-section" :workspace nil :key :b :value 20)
       ("remove-section" :workspace nil :key :a)))
    (let ((replayed (replay-blackboard journal :task-id "newest")))
      (ok (equal '((:b . 20)) (%section-alist replayed)))
      (ok (equal '(("child" :active ((:b . 20) (:c . 3))))
                 (%workspace-state replayed))))))

(deftest journal-second-snapshot-keeps-the-workspaces-of-the-first
  (let* ((journal (task:make-in-memory-journal))
         (bb (%busy-board journal "twice")))
    (snapshot-blackboard bb)
    (write-section bb :a 3)
    (snapshot-blackboard bb)
    (write-section bb :c 4)
    (ok (%same-board-p bb (replay-blackboard journal :task-id "twice")))))

(deftest journal-snapshot-leaves-out-a-ksar-that-is-done
  (let* ((journal (task:make-in-memory-journal))
         (bb (make-journaled-blackboard :journal journal :task-id "ksars"))
         (ws (fork-workspace bb "child")))
    (enqueue-ksar bb (make-ksar :watcher-id 'echo :triggered-key :a))
    (enqueue-ksar bb (make-ksar :watcher-id 'echo :triggered-key :b
                                :workspace ws
                                :blackboard (workspace-blackboard ws)))
    ;; Cancelling the workspace takes its KSAR off the agenda.
    (cancel-workspace ws)
    (ok (= 1 (agenda-size bb)))
    (snapshot-blackboard bb)
    (enqueue-ksar bb (make-ksar :watcher-id 'echo :triggered-key :c))
    (let ((replayed (replay-blackboard journal :task-id "ksars")))
      (ok (equal '(:a :c)
                 (sort (mapcar #'ksar-triggered-key (agenda-contents replayed))
                       #'string<))))))

(deftest journal-snapshot-under-writers-replays-memory
  (let* ((journal (task:make-in-memory-journal))
         (bb (make-journaled-blackboard :journal journal :task-id "racing"))
         (child (workspace-blackboard (fork-workspace bb "child"))))
    (write-section bb :n 0)
    (write-section child :n 0)
    (let ((writers (list (conc:make-thread
                          (lambda () (%count-concurrently bb :n :threads 4))
                          :name "root-writers")
                         (conc:make-thread
                          (lambda () (%count-concurrently child :n :threads 4))
                          :name "workspace-writers"))))
      (dotimes (i 20)
        (snapshot-blackboard bb))
      (mapc #'conc:join-thread writers))
    (let ((replayed (replay-blackboard journal :task-id "racing")))
      (ok (eql 600 (read-section bb :n)))
      (ok (%same-board-p bb replayed)))))

(deftest journal-snapshot-inside-a-compacted-journal-replays
  (let* ((journal (task:make-in-memory-journal))
         (bb (%busy-board journal "both")))
    (snapshot-blackboard bb)
    (write-section bb :a 7)
    (task:compact-journal journal (board-journal-task bb))
    (write-section bb :c 8)
    (ok (%same-board-p bb (replay-blackboard journal :task-id "both")))))

(deftest journal-snapshot-needs-a-journal
  (ok (signals (snapshot-blackboard (make-blackboard)) 'blackboard-error)))

(deftest journal-snapshot-compact-drops-the-events-before-it
  (let* ((journal (task:make-in-memory-journal))
         (bb (%busy-board journal "drop"))
         (task (board-journal-task bb))
         (before (length (task:journal-events journal task))))
    (multiple-value-bind (event removed) (snapshot-blackboard bb :compact t)
      (ok (typep event 'task:step-completed))
      (ok (eql before removed) "every event before the snapshot is removed")
      (ok (equal '("snapshot-blackboard") (mapcar #'first (%board-steps bb)))))
    (ok (%same-board-p bb (replay-blackboard journal :task-id "drop")))
    (write-section bb :a 2)
    (merge-workspace (get-workspace bb "open"))
    (let ((replayed (replay-blackboard journal :task-id "drop")))
      (ok (%same-board-p bb replayed))
      ;; A context on the shortened journal numbers on from the snapshot.
      (enable-blackboard-journal replayed journal :task-id "drop")
      (write-section replayed :z 26)
      (ok (equal (format nil "write-section/~d" (+ before 5))
                 (third (first (last (%board-steps replayed)))))))
    ;; Without :COMPACT the journal keeps its events.
    (let ((count (length (task:journal-events journal task))))
      (ok (null (nth-value 1 (snapshot-blackboard bb))))
      (ok (= (1+ count) (length (task:journal-events journal task)))))))

(deftest journal-snapshot-compact-under-writers-replays-memory
  (let* ((journal (task:make-in-memory-journal))
         (bb (make-journaled-blackboard :journal journal :task-id "dropping"))
         (child (workspace-blackboard (fork-workspace bb "child"))))
    (write-section bb :n 0)
    (write-section child :n 0)
    (let ((writers (list (conc:make-thread
                          (lambda () (%count-concurrently bb :n :threads 4))
                          :name "root-writers")
                         (conc:make-thread
                          (lambda () (%count-concurrently child :n :threads 4))
                          :name "workspace-writers"))))
      (dotimes (i 20)
        (snapshot-blackboard bb :compact t))
      (mapc #'conc:join-thread writers))
    (ok (eql 600 (read-section bb :n)))
    (ok (%same-board-p bb (replay-blackboard journal :task-id "dropping")))
    (ok (< (length (task:journal-events journal (board-journal-task bb)))
           1203)
        "the journal is shorter than its history")))

;;; Issue #9: nested forks, discard-workspace and cancel-workspace.

(defun %nested-board (journal task-id)
  "A journaled board with workspaces forked from workspaces, one merged into
   the workspace it was forked from, one discarded and one cancelled."
  (let* ((bb (make-journaled-blackboard :journal journal :task-id task-id))
         (outer (fork-workspace bb "outer"))
         (outer-board (workspace-blackboard outer))
         (inner (fork-workspace outer-board "inner" :parent outer))
         (merged (fork-workspace outer-board "merged" :parent outer))
         (gone (fork-workspace bb "gone"))
         (stopped (fork-workspace bb "stopped")))
    (write-section bb :base 0)
    (write-section outer-board :x 1)
    (write-section (workspace-blackboard inner) :y 2)
    (write-section (workspace-blackboard merged) :m 3)
    (merge-workspace merged)
    (write-section (workspace-blackboard gone) :g 4)
    (enqueue-ksar bb (make-ksar :watcher-id 'echo :triggered-key :s
                                :workspace stopped
                                :blackboard (workspace-blackboard stopped)))
    (enqueue-ksar bb (make-ksar :watcher-id 'echo :triggered-key :base))
    (discard-workspace gone)
    (cancel-workspace stopped :reason "not needed")
    bb))

(defun %replay-of (journal task-id)
  (replay-blackboard journal :task-id task-id))

(deftest-parametrize journal-nested-fork-replays
    ((snapshot) :ids ("events" "snapshot" "compacted") (nil) (:keep) (:compact))
  (let* ((journal (task:make-in-memory-journal))
         (bb (%nested-board journal "nested")))
    (when snapshot
      (snapshot-blackboard bb :compact (eq snapshot :compact)))
    (let* ((replayed (%replay-of journal "nested"))
           (inner (workspace-blackboard (get-workspace replayed "inner"))))
      (ok (%same-board-p bb replayed))
      (ok (eql 1 (read-section inner :x)))
      ;; The merge went to the outer workspace, not to the root.
      (ok (eql 3 (read-section inner :m)))
      (ng (section-bound-p replayed :m))
      ;; A later write to the outer workspace shows in the inner one.
      (write-section (workspace-blackboard (get-workspace replayed "outer"))
                     :x 10)
      (ok (eql 10 (read-section inner :x)))
      (merge-workspace (get-workspace replayed "inner"))
      (ng (section-bound-p replayed :y)))))

(deftest-parametrize journal-discard-and-cancel-replay
    ((snapshot) :ids ("events" "snapshot" "compacted") (nil) (:keep) (:compact))
  (let* ((journal (task:make-in-memory-journal))
         (bb (%nested-board journal "stopped")))
    (when snapshot
      (snapshot-blackboard bb :compact (eq snapshot :compact)))
    (let ((replayed (%replay-of journal "stopped")))
      (ng (get-workspace replayed "gone"))
      (ok (eq :cancelled
              (workspace-status (get-workspace replayed "stopped"))))
      ;; The KSAR of the cancelled workspace left the agenda.
      (ok (= 1 (agenda-size bb) (agenda-size replayed))))))

(deftest journal-discard-and-cancel-are-one-event-each
  (let* ((journal (task:make-in-memory-journal))
         (bb (make-journaled-blackboard :journal journal :task-id "events")))
    (discard-workspace (fork-workspace bb "gone"))
    (cancel-workspace (fork-workspace bb "stopped"))
    (ok (equal '(("fork-workspace" (:name "gone" :parent nil :max-steps nil
                                    :board nil :fork-id 2))
                 ("discard-workspace" (:workspace-id 2 :name "gone"))
                 ("fork-workspace" (:name "stopped" :parent nil :max-steps nil
                                    :board nil :fork-id 4))
                 ("cancel-workspace" (:workspace-id 4 :name "stopped")))
               (mapcar (lambda (step) (subseq step 0 2))
                       (%board-steps bb))))))

(deftest journal-reused-name-of-a-discarded-workspace-replays
  (let* ((journal (task:make-in-memory-journal))
         (bb (make-journaled-blackboard :journal journal :task-id "reuse"))
         (first (fork-workspace bb "w")))
    (write-section (workspace-blackboard first) :old 1)
    (discard-workspace first)
    (write-section (workspace-blackboard (fork-workspace bb "w")) :new 2)
    (let ((replayed (%replay-of journal "reuse")))
      (ok (%same-board-p bb replayed))
      (ng (section-bound-p (workspace-blackboard (get-workspace replayed "w"))
                           :old)))))

(deftest-parametrize journal-replacement-has-its-own-history
    ((discard snapshot) :ids ("replace" "late" "replace-snapshot" "late-snapshot")
     (nil nil) (t nil) (nil t) (t t))
  (let* ((journal (task:make-in-memory-journal))
         (bb (make-journaled-blackboard :journal journal :task-id "replace"))
         (old (fork-workspace bb "w"))
         (old-board (workspace-blackboard old)))
    (write-section old-board :old 1)
    (fork-workspace old-board "child")
    (when discard (discard-workspace old))
    (let ((new (workspace-blackboard (fork-workspace bb "w"))))
      (write-section new :new 2)
      (write-section old-board :late 3)
      (fork-workspace old-board "later")
      (when snapshot (snapshot-blackboard bb :compact t))
      (let* ((copy (%replay-of journal "replace"))
             (current (workspace-blackboard (get-workspace copy "w"))))
        (ok (%same-board-p bb copy))
        (ok (eql 2 (read-section current :new)))
        (ng (section-bound-p current :old))
        (ng (section-bound-p current :late))
        (dolist (name '("child" "later"))
          (let ((child (workspace-blackboard (get-workspace copy name))))
            (ok (eql 3 (read-section child :late)))
            (ng (section-bound-p child :new))))))))

(deftest journal-replaced-workspace-after-reattaching
  (let* ((journal (task:make-in-memory-journal))
         (bb (make-journaled-blackboard :journal journal :task-id "again")))
    (fork-workspace bb "w")
    (let* ((copy (%replay-of journal "again"))
           (old (get-workspace copy "w")))
      (enable-blackboard-journal copy journal :task-id "again")
      (let ((new (fork-workspace copy "w")))
        (write-section (workspace-blackboard new) :value 2)
        (write-section (workspace-blackboard old) :value 1)
        (annotate-section (workspace-blackboard old) :value '(:source "late"))
        (cancel-workspace old)
        (let ((incremental (make-blackboard)))
          (dolist (event (task:journal-events journal (board-journal-task copy)))
            (apply-board-event incremental event))
          (dolist (result (list incremental (%replay-of journal "again")))
            (let ((current (workspace-blackboard (get-workspace result "w"))))
              (ok (%same-board-p copy result))
              (ok (eql 2 (read-section current :value)))
              (ng (nth-value 1 (section-last-event current :value))))))))))

(deftest-parametrize journal-work-in-a-discarded-workspace-replays
    ((snapshot) :ids ("events" "snapshot") (nil) (:keep))
  ;; A handler may still hold the board of a workspace that was discarded.
  (let* ((journal (task:make-in-memory-journal))
         (bb (make-journaled-blackboard :journal journal :task-id "late"))
         (gone (fork-workspace bb "gone"))
         (inner (fork-workspace (workspace-blackboard gone) "inner")))
    (discard-workspace gone)
    (write-section (workspace-blackboard gone) :late 1)
    (fork-workspace (workspace-blackboard gone) "later")
    (when snapshot (snapshot-blackboard bb))
    (let ((replayed (%replay-of journal "late")))
      (ok (eql 1 (read-section (workspace-blackboard inner) :late)))
      (ok (%same-board-p bb replayed)))))

(deftest journal-merge-of-a-cancelled-workspace-replays
  (let* ((journal (task:make-in-memory-journal))
         (bb (make-journaled-blackboard :journal journal :task-id "anyway"))
         (ws (fork-workspace bb "w")))
    (write-section (workspace-blackboard ws) :a 1)
    (cancel-workspace ws)
    (handler-bind ((workspace-error #'continue))
      (merge-workspace ws))
    (let ((replayed (%replay-of journal "anyway")))
      (ok (eql 1 (read-section replayed :a)))
      (ok (%same-board-p bb replayed)))))

(deftest journal-nested-merge-answer-leaves-the-outer-workspace-alone
  ;; The parent's value was kept: the outer workspace still inherits it.
  (let* ((journal (task:make-in-memory-journal))
         (bb (make-journaled-blackboard :journal journal :task-id "kept"))
         (outer (fork-workspace bb "outer"))
         (inner (fork-workspace (workspace-blackboard outer) "inner")))
    (write-section bb :k 1)
    (write-section (workspace-blackboard inner) :k 2)
    (handler-bind ((workspace-merge-conflict
                     (lambda (c) (declare (ignore c)) (invoke-use-parent))))
      (merge-workspace inner :strategy :fail-on-conflict))
    (write-section bb :k 5)
    (let ((replayed (%replay-of journal "kept")))
      (ok (eql 5 (read-section (workspace-blackboard outer) :k)))
      (ok (%same-board-p bb replayed)))))

(deftest journal-of-0.4.0-with-nested-forks-replays-as-before
  ;; No :board in the fork event: the board of the fork is not known, and the
  ;; workspace is a child of the root.
  (let ((journal (task:make-in-memory-journal)))
    (%record-steps
     journal "old"
     '(("fork-workspace" :name "outer" :parent nil :max-steps nil)
       ("fork-workspace" :name "inner" :parent "outer" :max-steps 3)
       ("write-section" :workspace "outer" :key :x :value 1)
       ("write-section" :workspace "inner" :key :y :value 2)
       ("merge-workspace" :name "inner" :strategy :overwrite :committed t)))
    (let* ((replayed (%replay-of journal "old"))
           (inner (get-workspace replayed "inner")))
      (ng (section-bound-p (workspace-blackboard inner) :x))
      (ok (eq :completed (workspace-status inner)))
      (ok (eql 3 (workspace-max-steps inner)))
      (ng (section-bound-p replayed :y)))))

;;; Issue #10: replay without the agenda; detach a journal.

(deftest-parametrize journal-replay-without-the-agenda
    ((how)
     :ids ("events" "snapshot" "compacted" "compacted by task-protocol")
     (:events) (:snapshot) (:compact) (:task-protocol))
  (let* ((journal (task:make-in-memory-journal))
         (bb (%busy-board journal "sections")))
    (ecase how
      (:events)
      (:snapshot (snapshot-blackboard bb))
      (:compact (snapshot-blackboard bb :compact t))
      (:task-protocol (task:compact-journal journal (board-journal-task bb))))
    (update-sections bb (lambda (update)
                          (write-section update :p 1)
                          (remove-section update :b)))
    (enqueue-ksar bb (make-ksar :watcher-id 'late))
    (let ((replayed (replay-blackboard journal :task-id "sections" :agenda nil)))
      (ok (equal (%section-alist bb) (%section-alist replayed)))
      (ok (equal (%workspace-state bb) (%workspace-state replayed)))
      (ok (= 2 (agenda-size bb)))
      (ok (zerop (agenda-size replayed)))
      (ok (= 2 (agenda-size (replay-blackboard journal :task-id "sections")))
          "the agenda comes back unless it is left out"))))

(deftest journal-replay-without-the-agenda-onto-a-board-with-a-watcher
  (let* ((journal (task:make-in-memory-journal))
         (bb (%busy-board journal "watched"))
         (board (make-blackboard))
         (calls 0))
    (watch board :requires '(:a)
                 :handler (lambda (&rest arguments)
                            (declare (ignore arguments))
                            (incf calls)))
    (ok (eq board (replay-blackboard journal :blackboard board
                                             :task-id "watched" :agenda nil)))
    (ok (equal (%section-alist bb) (%section-alist board)))
    (ok (zerop (agenda-size board)) "replay activates nobody")
    (ok (zerop calls))))

(deftest journal-disable-detaches-the-board
  (let* ((journal (task:make-in-memory-journal))
         (bb (%busy-board journal "detach"))
         (task (board-journal-task bb))
         (count (length (task:journal-events journal task))))
    (ok (disable-blackboard-journal bb) "true when there was a journal")
    (ok (null (board-journal bb)))
    (write-section bb :after 1)
    (fork-workspace bb "late")
    (ok (eql 1 (read-section bb :after)) "the board works on")
    (ok (= count (length (task:journal-events journal task)))
        "and is no longer journaled")
    (ng (disable-blackboard-journal bb) "false when there was none")
    (testing "and can be journaled again"
      (enable-blackboard-journal bb journal :task-id "detach")
      (write-section bb :again 2)
      (ok (equal "write-section" (first (first (last (%board-steps bb)))))))))

(deftest journal-disable-takes-a-workspace-board
  (let* ((bb (make-journaled-blackboard :journal (task:make-in-memory-journal)))
         (ws (fork-workspace bb "w")))
    (ok (disable-blackboard-journal (workspace-blackboard ws)))
    (ok (null (board-journal bb)))))

(deftest-parametrize journal-symbol-sections-with-a-sensitive-name-replay
    ((key value)
     :ids ("t" "nil" "keyword" "sensitive-value")
     (:token t) (:token nil) (:secrets :done) (:plan :secret))
  ;; #18: (:workspace nil :key :token :value t) is all symbols
  (let* ((journal (task:make-in-memory-journal))
         (bb (make-journaled-blackboard :journal journal :task-id "t"))
         (ws (progn (write-section bb key value)
               (fork-workspace bb :secret-work))))
    (write-section (workspace-blackboard ws) key value)
    (let* ((replayed (%replay-of journal "t"))
           (fork (get-workspace replayed :secret-work)))
      (ok (equal (list value t) (multiple-value-list (read-section replayed key))))
      (ok fork)
      (ok (eq value (read-section (workspace-blackboard fork) key))))))
