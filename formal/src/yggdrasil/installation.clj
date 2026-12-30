(ns ^:ansatz/lean yggdrasil.installation
  "One atomic decision at a protected result."
  (:require [ansatz.core :as a]
            [yggdrasil.handover]))

(a/load-init!)

;; Entry IDs include the incarnation, even if a write leaves the payload
;; unchanged. 'current' is sampled at the atomic installation point.
(a/defn installable [expected :- Nat, current :- Nat, complete :- Bool, held :- Bool] Bool
  (Bool.and (Nat.beq expected current) (Bool.and complete held)))

(a/defn install-entry [expected :- Nat, current :- Nat, result :- Nat, complete :- Bool, held :- Bool] Nat
  (if (installable expected current complete held) result current))

(a/theorem install-requires-exact-base [e :- Nat, c :- Nat, done :- Bool, held :- Bool]
  (=> (= (installable e c done held) true)
      (And (= e c) (And (= done true) (= held true))))
  (intro guard)
  (simp only [installable Bool.and_eq_true] at guard)
  (exact (And.intro (Nat.eq_of_beq_eq_true (And.left guard)) (And.right guard))))

(a/theorem refused-install-preserves-current [e :- Nat, c :- Nat, r :- Nat, done :- Bool, held :- Bool]
  (=> (= (installable e c done held) false) (= (install-entry e c r done held) c))
  (intro guard)
  (simp [install-entry guard]))

(a/theorem install-completes [e :- Nat, r :- Nat]
  (= (install-entry e e r true true) r)
  (simp [install-entry installable Nat.beq_refl]))

;; In the linear history A=0, B=1, C=2 the current head B is an ancestor
;; of C. A fast-forward would install C even though approval named A.
(a/theorem intervening-ancestor []
  (And (= (if (Nat.ble 1 2) 2 1) 2) (= (install-entry 0 1 2 true true) 1))
  (exact (And.intro rfl rfl)))

;; Compose the two models at the point where the target owns its hold.
(a/defn install-held [e :- Nat, c :- Nat, r :- Nat, done :- Bool, held :- Bool, present :- Bool] Nat
  (install-entry e c r done (Bool.and held present)))

(a/theorem install-after-transfer [e :- Nat, r :- Nat, s :- Bool, cache :- Bool, mark :- Bool, present :- Bool]
  (=> (Handover true s true cache mark present)
      (= (install-held e e r true true present) r))
  (intro h)
  (have live := (And.right (And.right (And.right (handover-invariant s true cache mark present h)))))
  (rw [live])
  (exact (install-completes e r)))
