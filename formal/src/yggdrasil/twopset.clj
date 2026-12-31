(ns ^:ansatz/lean yggdrasil.twopset
  "One element through preparation and installation of a TwoPSet."
  (:require [ansatz.core :as a]
            [yggdrasil.installation]))

(a/load-init!)

;; Each field is one independent grow-only set. A removal can precede
;; the first addition. Its bit must survive every later reviewed union.
(a/defn union-half [x :- Bool, y :- Bool] Bool
  (Bool.or x y))

(a/defn visible [added :- Bool, removed :- Bool] Bool
  (if removed false added))

(a/defn joined-visible [a :- Bool, r :- Bool, b :- Bool, s :- Bool] Bool
  (visible (union-half a b) (union-half r s)))

(a/theorem removal-wins [a :- Bool, b :- Bool, s :- Bool]
           (= (joined-visible a true b s) false)
           (simp [joined-visible visible union-half]))

;; The current and prepared states both preserve this tombstone. A failed
;; guard leaves the current state, and a successful guard installs the join.
(a/defn reviewed-visible [e :- Nat, c :- Nat, done :- Bool, held :- Bool,
                          a :- Bool, r :- Bool, b :- Bool, s :- Bool] Bool
  (if (installable e c done held)
    (joined-visible a r b s)
    (visible a r)))

(a/theorem reviewed-removal-persists [e :- Nat, c :- Nat, done :- Bool, held :- Bool,
                                      a :- Bool, b :- Bool, s :- Bool]
           (= (reviewed-visible e c done held a true b s) false)
           (simp [reviewed-visible removal-wins visible]))
