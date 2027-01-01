(defpackage #:blackboard-journal/tests
  (:use #:cl #:rove #:blackboard-protocol #:blackboard-journal)
  (:local-nicknames (#:task #:task-protocol)
                    (#:conc #:concurrency-protocol)))

(in-package #:blackboard-journal/tests)
