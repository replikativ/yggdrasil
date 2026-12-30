(ns ^:ansatz/lean yggdrasil.handover
  "A single immutable version during one handover between two roots."
  (:require [ansatz.core :as a]))

(a/load-init!)

;; Each bit describing a root means that the root protects this version,
;; possibly through its ancestry. Before the first scan retain conservatively.
(a/defn mark-roots [source :- Bool, dest :- Bool] Bool
  (Bool.or dest source))

(a/defn sweep-mark [marked :- Bool, present :- Bool] Bool
  (Bool.and marked present))

(a/inductive Handover [sourceFirst Bool] :in Prop
  :indices [source Bool dest Bool cached Bool marked Bool present Bool]
  (start :where [true false true true true])
  (acquire [c Bool] [m Bool] [p Bool] [r (Handover sourceFirst true false c m p)]
           :where [true true c m p])
  (release [c Bool] [m Bool] [p Bool] [r (Handover sourceFirst true true c m p)]
           :where [false true c m p])
  ;; One consistent observation of both roots.
  (snapshot [s Bool] [d Bool] [c Bool] [m Bool] [p Bool] [r (Handover sourceFirst s d c m p)]
            :where [s d c (mark-roots s d) p])
  ;; A scanner can also read the roots separately in either order.
  (begin [s Bool] [d Bool] [c Bool] [m Bool] [p Bool] [r (Handover sourceFirst s d c m p)]
         :where [s d (if sourceFirst s d) m p])
  (finish [s Bool] [d Bool] [c Bool] [m Bool] [p Bool] [r (Handover sourceFirst s d c m p)]
          :where [s d c (Bool.or (if sourceFirst d s) c) p])
  ;; Delaying a sweep cannot restore an object once it has been removed.
  (sweep [s Bool] [d Bool] [c Bool] [m Bool] [p Bool] [r (Handover sourceFirst s d c m p)]
         :where [s d c m (sweep-mark m p)]))

(a/theorem handover-invariant [s :- Bool, d :- Bool, c :- Bool, m :- Bool, p :- Bool]
  (=> (Handover true s d c m p)
      (And (= (Bool.or d s) true)
           (And (= (Bool.or d c) true)
                (And (= m true) (= p true)))))
  (intro history)
  (induction history)
  (case [start] (exact (And.intro rfl (And.intro rfl (And.intro rfl rfl)))))
  (case [acquire c m p r ih]
    (exact (And.intro rfl (And.intro rfl (And.right (And.right ih))))))
  (case [release c m p r ih]
    (exact (And.intro rfl (And.intro rfl (And.right (And.right ih))))))
  (case [snapshot s d c m p r ih]
    (have live := (And.left ih))
    (have cached := (And.left (And.right ih)))
    (have present := (And.right (And.right (And.right ih))))
    (exact (And.intro live (And.intro cached (And.intro live present)))))
  (case [begin s d c m p r ih]
    (exact (And.intro (And.left ih) (And.intro (And.left ih) (And.right (And.right ih))))))
  (case [finish s d c m p r ih]
    (have live := (And.left ih))
    (have cached := (And.left (And.right ih)))
    (have present := (And.right (And.right (And.right ih))))
    (exact (And.intro live (And.intro cached (And.intro cached present)))))
  (case [sweep s d c m p r ih]
    (have kept := (And.right (And.right ih)))
    (rw [(And.left kept) (And.right kept)])
    (exact (And.intro (And.left ih) (And.intro (And.left (And.right ih)) (And.intro rfl rfl))))))

;; An actual transfer, including collection during it and after it.
(a/theorem handover-completes []
  (Handover true false true true true true)
  (have both := (Handover.acquire true true true true (Handover.start true)))
  (have marked := (Handover.snapshot true true true true true true both))
  (have swept := (Handover.sweep true true true true true true marked))
  (have moved := (Handover.release true true true true swept))
  (exact (Handover.sweep true false true true true true moved)))

;; Reading the destination first observes neither root despite their overlap.
(a/theorem mixed-scan-loses-version []
  (Handover false false true false false false)
  (have readDest := (Handover.begin false true false true true true (Handover.start false)))
  (have both := (Handover.acquire false false true true readDest))
  (have moved := (Handover.release false false true true both))
  (have readSource := (Handover.finish false false true false true true moved))
  (exact (Handover.sweep false false true false false true readSource)))
