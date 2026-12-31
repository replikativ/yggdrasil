(ns ^:ansatz/lean yggdrasil.private-landing
  "One private landing of two reviewed entries in a derived world."
  (:require [ansatz.core :as a]
            [yggdrasil.installation]))

(a/load-init!)

;; For each entry compare the expected and current incarnations. The result
;; must be complete, held by the destination and physically present.
(a/defn pair-ready [e1 :- Nat, c1 :- Nat, done1 :- Bool, held1 :- Bool, p1 :- Bool,
                    e2 :- Nat, c2 :- Nat, done2 :- Bool, held2 :- Bool, p2 :- Bool] Bool
  (Bool.and (installable e1 c1 done1 (Bool.and held1 p1))
            (installable e2 c2 done2 (Bool.and held2 p2))))

(a/defn land-pair [e1 :- Nat, c1 :- Nat, done1 :- Bool, held1 :- Bool, p1 :- Bool,
                   e2 :- Nat, c2 :- Nat, done2 :- Bool, held2 :- Bool, p2 :- Bool,
                   r1 :- Nat, r2 :- Nat] (Prod Nat Nat)
  (if (pair-ready e1 c1 done1 held1 p1 e2 c2 done2 held2 p2)
    (Prod.mk r1 r2)
    (Prod.mk c1 c2)))

(a/theorem pair-needs-both [e1 :- Nat, c1 :- Nat, done1 :- Bool, held1 :- Bool, p1 :- Bool,
                            e2 :- Nat, c2 :- Nat, done2 :- Bool, held2 :- Bool, p2 :- Bool]
           (=> (= (pair-ready e1 c1 done1 held1 p1 e2 c2 done2 held2 p2) true)
               (And (And (= e1 c1) (And (= done1 true) (And (= held1 true) (= p1 true))))
                    (And (= e2 c2) (And (= done2 true) (And (= held2 true) (= p2 true))))))
           (intro guard)
           (simp only [pair-ready Bool.and_eq_true] at guard)
           (have left := (install-requires-exact-base e1 c1 done1 (Bool.and held1 p1) (And.left guard)))
           (have right := (install-requires-exact-base e2 c2 done2 (Bool.and held2 p2) (And.right guard)))
           (simp only [Bool.and_eq_true] at left)
           (simp only [Bool.and_eq_true] at right)
           (exact (And.intro left right)))

(a/theorem pair-refusal-preserves-both [e1 :- Nat, c1 :- Nat, done1 :- Bool, held1 :- Bool, p1 :- Bool,
                                        e2 :- Nat, c2 :- Nat, done2 :- Bool, held2 :- Bool, p2 :- Bool,
                                        r1 :- Nat, r2 :- Nat]
           (=> (= (pair-ready e1 c1 done1 held1 p1 e2 c2 done2 held2 p2) false)
               (= (land-pair e1 c1 done1 held1 p1 e2 c2 done2 held2 p2 r1 r2) (Prod.mk c1 c2)))
           (intro guard)
           (simp [land-pair guard]))

(a/theorem pair-after-transfers [e1 :- Nat, e2 :- Nat, r1 :- Nat, r2 :- Nat,
                                 src1 :- Bool, cache1 :- Bool, mark1 :- Bool, p1 :- Bool,
                                 src2 :- Bool, cache2 :- Bool, mark2 :- Bool, p2 :- Bool]
           (=> (Handover true src1 true cache1 mark1 p1)
               (Handover true src2 true cache2 mark2 p2)
               (And (= (pair-ready e1 e1 true true p1 e2 e2 true true p2) true)
                    (= (land-pair e1 e1 true true p1 e2 e2 true true p2 r1 r2) (Prod.mk r1 r2))))
           (intro h1 h2)
           (have a1 := (And.right (And.right (And.right (handover-invariant src1 true cache1 mark1 p1 h1)))))
           (have a2 := (And.right (And.right (And.right (handover-invariant src2 true cache2 mark2 p2 h2)))))
           (rw [a1 a2])
           (simp [land-pair pair-ready installable Nat.beq_refl]))

;; Reviewed [0 1] -> [3 4]. A human moves only the second entry to 2.
;; Installing the first entry independently could expose [3 2].
(a/theorem one-stale-entry []
           (And (= (install-entry 0 0 3 true true) 3)
                (= (land-pair 0 0 true true true 1 2 true true true 3 4) (Prod.mk 0 2)))
           (exact (And.intro rfl rfl)))
