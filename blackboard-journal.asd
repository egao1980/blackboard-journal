(defsystem "blackboard-journal"
  :version "0.7.1"
  :description "task-protocol journal adapter for blackboard-protocol"
  :author "Nikolai Matiushev"
  :license "MIT"
  :depends-on ((:version "blackboard-protocol" "0.6.0")
               (:version "task-protocol" "0.10.0")
               (:version "concurrency-protocol" "0.5.0"))
  :serial t
  :pathname "src"
  :components ((:file "package")
               (:file "protocol"))
  :in-order-to ((test-op (test-op "blackboard-journal/tests"))))

(defsystem "blackboard-journal/tests"
  :depends-on ("blackboard-journal" (:version "rove" "0.15.1") (:version "rove-fixtures" "0.1.2"))
  :pathname "tests"
  :serial t
  :components ((:file "package")
               (:file "journal-test")
               (:file "metadata-test"))
  :perform (test-op (o c)
             (unless (symbol-call :rove :run c)
               (error "tests failed for ~A" (component-name c)))))
