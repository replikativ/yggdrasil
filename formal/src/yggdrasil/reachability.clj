(ns ^:ansatz/lean yggdrasil.reachability
  "One commit in a single-parent history. Incoming references are names
   plus distinct live children. Each live commit contributes one parent edge."
  (:require [ansatz.core :as a]))

(a/load-init!)

(a/defn edge-live [refs :- Nat] Bool
  (Bool.not (Nat.beq refs 0)))

(a/defn release-edge [others :- Nat] Bool
  (Bool.not (edge-live others)))

(a/theorem first-reference-activates []
           (And (= (edge-live 0) false) (= (edge-live 1) true))
           (exact (And.intro rfl rfl)))

(a/theorem alias-preserves-parent [n :- Nat]
           (= (release-edge (Nat.succ n)) false)
           (rfl))

(a/theorem last-reference-retires []
           (= (release-edge 0) true)
           (rfl))

;; Replacing a name by a child must install the incoming edge first.
(a/theorem move-to-child-keeps-parent [n :- Nat]
           (= (edge-live (Nat.pred (Nat.succ (Nat.succ n)))) true)
           (rfl))

;; Cached evidence is valid only in the same revision and lease, before
;; any invalidation. A cold scan is required in every other case.
(a/defn may-reuse [current :- Nat, checked :- Nat, stable :- Bool] Bool
  (Bool.and stable (Nat.beq current checked)))

(a/theorem reuse-needs-current-revision [r :- Nat, c :- Nat, stable :- Bool]
           (=> (= (may-reuse r c stable) true)
               (And (= stable true) (= r c)))
           (intro h)
           (simp only [may-reuse Bool.and_eq_true] at h)
           (exact (And.intro (And.left h) (Nat.eq_of_beq_eq_true (And.right h)))))

(a/theorem invalidation-forces-scan [r :- Nat, c :- Nat]
           (= (may-reuse r c false) false)
           (rfl))

;; Other incoming edges at the parent are unaffected. Compare each local
;; update with a fresh count, including a sibling or independent parent pin.
(a/defn recount [other :- Nat, refs :- Nat] Nat
  (if (edge-live refs) (Nat.succ other) other))

(a/defn add-link [parent :- Nat, refs :- Nat] Nat
  (if (edge-live refs) parent (Nat.succ parent)))

(a/defn drop-link [parent :- Nat, remaining :- Nat] Nat
  (if (release-edge remaining) (Nat.pred parent) parent))

(a/theorem acquire-agrees-with-recount [other :- Nat, n :- Nat]
           (= (add-link (recount other n) n) (recount other (Nat.succ n)))
           (cases n)
           (all_goals (rfl)))

(a/theorem release-agrees-with-recount [other :- Nat, n :- Nat]
           (= (drop-link (recount other (Nat.succ n)) n) (recount other n))
           (cases n)
           (all_goals (rfl)))
