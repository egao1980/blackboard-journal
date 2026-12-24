(defsystem "blackboard-journal"
  :version "0.1.0"
  :description "task-protocol journal adapter for blackboard-protocol"
  :author "Nikolai Matiushev"
  :license "MIT"
  :depends-on ("blackboard-protocol" "task-protocol")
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
               (:file "journal-test"))
  :perform (test-op (o c)
             (unless (symbol-call :rove :run c)
               (error "tests failed for ~A" (component-name c)))))
