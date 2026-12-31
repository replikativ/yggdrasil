(ns ^:ansatz/lean yggdrasil.observed
  "Project the two-half law independently for each physical tag."
  (:require [ansatz.core :as a]
            [yggdrasil.twopset]))

(a/load-init!)

;; Both replicas saw the first tag. Only the peer observed the new tag.
;; The first tag and its tombstone remain present after a removal.
(a/defn after-join [removed :- Bool, peerRemoved :- Bool,
                    added :- Bool, retired :- Bool] Bool
  (Bool.or (joined-visible true removed true peerRemoved)
           (joined-visible false false added retired)))

(a/theorem fresh-tag-survives [peerRemoved :- Bool]
           (= (after-join true peerRemoved true false) true)
           (simp [after-join joined-visible union-half visible]))

(a/theorem both-tags-retired [peerRemoved :- Bool]
           (= (after-join true peerRemoved true true) false)
           (simp [after-join joined-visible union-half visible]))
