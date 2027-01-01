(defpackage #:blackboard-journal
  (:use #:cl #:blackboard-protocol #:task-protocol)
  (:nicknames #:stack-blackboard-journal)
  (:local-nicknames (#:conc #:concurrency-protocol))
  (:export #:blackboard-journal
           #:make-blackboard-journal
           #:blackboard-journal-p
           #:blackboard-journal-journal
           #:blackboard-journal-task
           #:enable-blackboard-journal
           #:journaled-blackboard
           #:make-journaled-blackboard
           #:board-journal
           #:board-journal-task
           #:replay-blackboard
           #:apply-board-event
           #:*replaying-blackboard*
           #:snapshot-blackboard
           #:disable-blackboard-journal
           #:section-last-event
           #:annotate-section
           #:section-changes))

(in-package #:blackboard-journal)
