(in-package #:blackboard-journal/tests)

;;; Issue #4: metadata on the event of a section write, and the last event of
;;; a section, read from the live board and from a replayed one.

(defvar *who* nil "The metadata of the writes of this thread.")

(defun %who (board changes)
  (declare (ignore board changes))
  *who*)

(defun %event-of (bb key)
  "The last event of the section KEY of BB as (number metadata kind)."
  (multiple-value-list (section-last-event bb key)))

(defun %attributed-board (journal task-id)
  "A journaled board: :A written twice, :B and :C in one update, :GONE removed,
a workspace that wrote :W."
  (let* ((bb (make-journaled-blackboard :journal journal :task-id task-id
                                        :metadata #'%who))
         (ws (workspace-blackboard (fork-workspace bb "draft"))))
    (let ((*who* '(:author "ann")))
      (write-section bb :a 1)
      (write-section bb :gone 0))
    (let ((*who* '(:author "bob" :from ((:a 1)))))
      (write-section bb :a 2)
      (update-sections bb (lambda (update)
                            (write-section update :b "b")
                            (write-section update :c "c")))
      (remove-section bb :gone)
      (write-section ws :w "w"))
    (write-section bb :plain t)
    (values bb ws)))

(defun %attributed-state (bb)
  (append (loop for key in '(:a :b :c :gone :plain :never)
                collect (cons key (%event-of bb key)))
          (list (cons :w (%event-of (workspace-blackboard (get-workspace bb "draft"))
                                    :w)))))

(deftest metadata-is-in-the-event-of-the-write
  (let* ((bb (%attributed-board (task:make-in-memory-journal) "meta"))
         (steps (remove "fork-workspace" (%board-steps bb)
                        :key #'first :test #'equal)))
    (ok (equal '("write-section" (:workspace nil :key :a :value 1
                                  :metadata (:author "ann")))
               (subseq (first steps) 0 2)))
    (ok (equal '(:author "bob" :from ((:a 1)))
               (getf (second (find "update-sections" steps
                                   :key #'first :test #'equal))
                     :metadata)))
    (testing "a write with none has the event it had"
      (ok (equal '(:workspace nil :key :plain :value t)
                 (second (first (last steps))))))))

(deftest last-event-of-a-section
  (multiple-value-bind (bb ws) (%attributed-board (task:make-in-memory-journal) "meta")
    (destructuring-bind (number metadata kind) (%event-of bb :a)
      (ok (integerp number))
      (ok (equal '(:author "bob" :from ((:a 1))) metadata))
      (ok (eq :write kind)))
    (testing "the sections of one update have one event"
      (ok (equal (%event-of bb :b) (%event-of bb :c)))
      (ok (< (first (%event-of bb :a)) (first (%event-of bb :b)))))
    (testing "a removal is the last event of its section"
      (ok (eq :remove (third (%event-of bb :gone))))
      (ok (equal "bob" (getf (second (%event-of bb :gone)) :author))))
    (testing "a write without metadata takes the old ones away"
      (ok (null (second (%event-of bb :plain))))
      (write-section bb :a 3)
      (ok (null (second (%event-of bb :a)))))
    (testing "each board has its own"
      (ok (equal '(nil nil nil) (%event-of bb :w)))
      (ok (equal '(nil nil nil) (%event-of ws :a)))
      (ok (equal "bob" (getf (second (%event-of ws :w)) :author))))))

(deftest-parametrize last-events-replay
    ((how) :ids ("events" "snapshot" "compacted" "two-snapshots" "task-protocol")
     (:events)
     (:snapshot)
     (:compacted)
     (:two-snapshots)
     (:task-protocol))
  (let* ((journal (task:make-in-memory-journal))
         (bb (%attributed-board journal "meta"))
         (state (%attributed-state bb)))
    (ecase how
      (:events)
      (:snapshot (snapshot-blackboard bb))
      (:compacted (snapshot-blackboard bb :compact t))
      (:two-snapshots (snapshot-blackboard bb) (snapshot-blackboard bb :compact t))
      (:task-protocol (task:compact-journal journal (board-journal-task bb))))
    (ok (equal state (%attributed-state (%replay-of journal "meta"))))))

(deftest metadata-that-cannot-be-recorded-refuses-the-write
  (let ((bb (make-journaled-blackboard :journal (task:make-in-memory-journal)
                                       :metadata #'%who)))
    (write-section bb :a 1)
    (let ((*who* (list :author (lambda ()))))
      (ok (signals (write-section bb :a 2) 'task:task-serialization-error)))
    (ok (eql 1 (read-section bb :a)))
    (ok (null (second (%event-of bb :a))))))

(deftest-parametrize annotation-gives-new-metadata-to-a-section-as-it-is
    ((snapshot-p) :ids ("events" "snapshot")
     (nil)
     (t))
  (let* ((journal (task:make-in-memory-journal)))
    (multiple-value-bind (bb ws) (%attributed-board journal "meta")
      (let ((number (first (%event-of bb :a))))
        (watch bb :id 'note :requires '(:a)
                  :handler (lambda (board ksar) (declare (ignore board ksar))))
        (let ((waiting (length (agenda-contents bb))))
          (annotate-section bb :a '(:author "eve"))
          (annotate-section ws :w '(:author "eve"))
          (testing "the value and the event stay, no watcher fires"
            (ok (eql 2 (read-section bb :a)))
            (ok (equal (list number '(:author "eve") :write) (%event-of bb :a)))
            (ok (= waiting (length (agenda-contents bb))))))
        (when snapshot-p
          (snapshot-blackboard bb :compact t))
        (testing "it replays"
          (let ((again (%replay-of journal "meta")))
            (ok (equal (%attributed-state bb) (%attributed-state again)))
            (ok (eql 2 (read-section again :a)))))))))

(deftest annotation-needs-a-journal-and-a-section
  (let ((bb (make-journaled-blackboard :journal (task:make-in-memory-journal))))
    (ok (signals (annotate-section bb :none '(:author "eve")) 'blackboard-error)))
  (let ((bb (make-blackboard)))
    (write-section bb :a 1)
    (ok (signals (annotate-section bb :a '(:author "eve")) 'blackboard-error))))
