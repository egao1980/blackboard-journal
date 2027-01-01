(in-package #:blackboard-journal/tests)

;;; Issue #4: metadata on the event of a section write, and the last event of
;;; a section, read from the live board and from a replayed one.

(defvar *who* nil "The metadata of the writes of this thread.")

(defun %who (board changes)
  (declare (ignore board changes))
  *who*)

(defun %event-of (bb key)
  "The last event of the section KEY of BB as (number metadata kind)."
  (multiple-value-bind (number metadata kind) (section-last-event bb key)
    (list number metadata kind)))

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
      (ok (equal '(:workspace nil :key :plain :value t :number 9)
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

(deftest-parametrize last-event-of-a-sensitive-name-after-a-snapshot
    ((compact) :ids ("snapshot" "compacted") (nil) (t))
  ;; #20: the number after :team/secrets was hidden in the snapshot
  (let* ((journal (task:make-in-memory-journal))
         (bb (make-journaled-blackboard :journal journal :task-id "t" :metadata #'%who)))
    (let ((*who* '(:author "ann" :password "p1")))
      (write-section bb :team/secrets 1)
      (write-section bb :plan 2))
    (snapshot-blackboard bb :compact compact)
    (let ((replayed (%replay-of journal "t")))
      (ok (equal '(2 (:author "ann" :password (:secret-ref "password")) :write 2)
                 (multiple-value-list (section-last-event replayed :team/secrets))))
      (ok (eql 3 (section-last-event replayed :plan))))))

(deftest last-events-of-a-snapshot-before-0.8.2
  (let ((journal (task:make-in-memory-journal)))
    (%record-steps journal "t"
                   '(("snapshot-blackboard"
                      . (:sections ((:plan 2)) :events ((:plan 7 :write (:author "ann") 7))
                         :steps nil))))
    (ok (equal '(7 (:author "ann") :write 7)
               (multiple-value-list
                (section-last-event (%replay-of journal "t") :plan))))))

;;; Issue #15: the changes of the sections, without the format of the events

(defun %short-changes (bb &rest arguments)
  (loop for change in (apply #'section-changes bb arguments)
        collect (list (getf change :kind) (getf change :key) (getf change :value)
                      (getf (getf change :metadata) :author))))

(deftest the-changes-of-the-sections
  (let ((bb (%attributed-board (task:make-in-memory-journal) "changes")))
    (ok (equal '((:write :a 1 "ann") (:write :gone 0 "ann") (:write :a 2 "bob")
                 (:write :b "b" "bob") (:write :c "c" "bob") (:remove :gone nil "bob")
                 (:write :plain t nil))
               (%short-changes bb)))
    (testing "the number is that of SECTION-LAST-EVENT"
      (let ((changes (section-changes bb :keys '(:a))))
        (ok (equal '(1 2) (mapcar (lambda (change) (getf change :value)) changes)))
        (ok (eql (section-last-event bb :a) (getf (second changes) :event)))
        (ok (every (lambda (change) (getf change :time)) changes))
        (ok (equal '((:write :a 2 "bob"))
                   (%short-changes bb :keys '(:a) :after (getf (first changes) :event))))
        (ok (null (section-changes bb :keys '(:a) :after (getf (second changes) :event))))))
    (ok (null (section-changes (make-blackboard))) "no journal, no changes")))

(deftest-parametrize the-changes-after-a-snapshot
    ((compact) :ids ("kept" "compacted")
     (nil)
     (t))
  (let* ((journal (task:make-in-memory-journal))
         (bb (%attributed-board journal "changes"))
         (before (section-changes bb)))
    (snapshot-blackboard bb :compact compact)
    (write-section bb :a 3)
    (let ((changes (section-changes bb)))
      (if compact
          ;; what the snapshot knows: the last change of each section
          (ok (null (set-exclusive-or
                     '((:write :a 2 "bob") (:write :b "b" "bob") (:write :c "c" "bob")
                       (:remove :gone nil "bob") (:write :plain t nil) (:write :a 3 nil))
                     (%short-changes bb) :test #'equal)))
          (ok (equal before (butlast changes))))
      (ok (apply #'<= (mapcar (lambda (change) (getf change :event)) changes)))
      (let ((replayed (%replay-of journal "changes")))
        (enable-blackboard-journal replayed journal :task-id "changes")
        (ok (equal changes (section-changes replayed)))))))

(defun %since (bb key)
  (nth-value 3 (section-last-event bb key)))

(deftest-parametrize since-when-a-section-is-there
    ((how) :ids ("events" "compacted")
     (:events)
     (:compacted))
  (let* ((journal (task:make-in-memory-journal))
         (bb (make-journaled-blackboard :journal journal :task-id "since")))
    (flet ((reopened ()
             (when (eq how :compacted)
               (snapshot-blackboard bb :compact t))
             (setf bb (%replay-of journal "since"))
             (enable-blackboard-journal bb journal :task-id "since")))
      (write-section bb :a 1)
      (let ((first (section-last-event bb :a)))
        (ok (eql first (%since bb :a)))
        (write-section bb :a 2)
        (annotate-section bb :a '(:author "ann"))
        (ok (eql first (%since bb :a)) "another value, and a note, are no new section")
        (reopened)
        (ok (eql first (%since bb :a)))
        (remove-section bb :a)
        (ok (null (%since bb :a)))
        (reopened)
        (write-section bb :a 3)
        (write-section bb :a 4)
        (reopened)
        (ok (< first (%since bb :a) (section-last-event bb :a)))))))
