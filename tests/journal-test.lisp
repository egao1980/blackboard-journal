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
      (ok (equal '(:workspace "child" :key :b :value 2)
                 (second (first (last (%board-steps replayed))))))
      (let ((again (replay-blackboard journal :task-id "ws")))
        (ok (eql 2 (read-section
                    (workspace-blackboard (get-workspace again "child"))
                    :b)))
        (ng (section-bound-p again :b))))))
