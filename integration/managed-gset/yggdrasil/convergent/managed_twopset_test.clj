(ns yggdrasil.convergent.managed-twopset-test
  (:require [clojure.java.io :as io]
            [clojure.set :as set]
            [clojure.test :refer [deftest is testing]]
            [konserve.core :as k]
            [yggdrasil.compliance :as compliance]
            [yggdrasil.convergent :as c]
            [yggdrasil.convergent.durable :as d]
            [yggdrasil.convergent.managed-gset :as mg]
            [yggdrasil.convergent.managed-twopset :as mt]
            [yggdrasil.convergent.twopset :as t]
            [yggdrasil.protocols :as p]
            [yggdrasil.twopset :as model])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(defn- trial [f]
  (let [tmp (.toFile (Files/createTempDirectory "managed-two" (make-array FileAttribute 0)))
        path (str (io/file tmp "data"))
        epoch (random-uuid)]
    (try
      (with-open [h (mt/create! path epoch)]
        (f (p/with-checkpoints h {:exclusive? true}) path epoch))
      (finally (run! io/delete-file (reverse (file-seq tmp)))))))

(defn- attempt [f]
  (try (f) (catch clojure.lang.ExceptionInfo e (:type (ex-data e)))))

(defn- edit [s name base op]
  (first (p/write-at! s name base #(do (swap! % op) nil))))

(defn- halves [v]
  {:adds (into #{} (:adds v)) :removals (into #{} (:removals v))})

(defn- join [s name target incoming]
  (p/with-checkpoint s incoming
    (fn [v] (edit s name target #(c/-join % v)))))

(deftest private-contract
  (trial
   (fn [s _ _]
     (let [a (p/checkpoint-id s)
           base (edit s "seed" a #(t/conj % [0 "base"]))]
       (is (= :managed-twopset (p/system-type s)))
       (is (p/supports-conditional-publication? s))
       (is (false? (p/supports-conditional-publication?
                    (p/with-checkpoints (t/twopset "ordinary") {:exclusive? true}))))
       (p/publish! s a base)
       (p/release! s ["seed"])
       (compliance/test-checkpoint-contract
        s #(second (last (sort (t/elements %))))
        (fn [w text] (swap! w #(t/conj % [(count (t/elements %)) text]))))))))

(deftest permanent-removal-is-native-and-survives-recovery
  (doseq [observed? [true false]]
    (testing (if observed? "observed remove" "remove before add")
      (trial
       (fn [s path epoch]
         (let [a (p/checkpoint-id s)
               seed (edit s "seed" a #(cond-> (t/conj % :kept) observed? (t/conj :x)))
               removed (edit s "remove" seed #(t/disj % :x))
               peer (edit s "peer" seed #(-> % (t/conj :x) (t/conj :other)))
               forward (join s "forward" removed peer)
               reverse (join s "reverse" peer removed)
               retry (edit s "retry" forward #(t/conj % :x))
               source (cond-> (t/conj (t/twopset "native") :kept) observed? (t/conj :x))
               native (c/-join (t/disj source :x) (-> source (t/conj :x) (t/conj :other)))
               expected {:adds #{:kept :x :other} :removals #{:x}}]
           (is (= expected (halves native)))
           (is (= #{:kept :other} (t/elements native)))
           (is (not= forward reverse))
           (is (not= seed removed))
           (doseq [id [forward reverse retry]]
             (is (= expected (p/with-checkpoint s id halves)))
             (is (= (t/elements native) (p/as-of s id))))
           (is (= removed (p/publish! s a removed)))
           (is (= ::p/stale-head (attempt #(p/publish! s a forward))))
           (is (= (model/reviewed-visible 0 1 true true observed? true true false)
                  (contains? (p/as-of s (p/checkpoint-id s)) :x)))
           (is (= retry (p/publish! s removed retry)))
           (is (= (model/reviewed-visible 1 1 true true observed? true true false)
                  (contains? (p/as-of s (p/checkpoint-id s)) :x)))
           (is (p/includes-checkpoint? s retry removed))
           (is (false? (p/includes-checkpoint? s retry peer)))
           (p/release! s (p/root-names s))
           (.close s)
           (is (thrown? clojure.lang.ExceptionInfo (mg/reopen! path epoch)))
           (with-open [h (mt/reopen! path epoch)]
             (let [r (p/with-checkpoints h {:exclusive? true})]
               (mt/collect! r)
               (is (= retry (p/checkpoint-id r)))
               (is (= (p/checkpoint-key s) (p/checkpoint-key r)))
               (is (= expected (p/with-checkpoint r retry halves)))
               (is (= #{:kept} (p/as-of r removed)))
               (is (= #{:x} (:removals (p/with-checkpoint r removed halves))))
               (let [id (edit r "new" retry #(t/conj % :x))]
                 (is (= #{:kept :other} (p/as-of r id))))))))))))

(deftest neither-half-may-shrink-even-if-live-elements-are-unchanged
  (trial
   (fn [s _ _]
     (let [a (p/checkpoint-id s)
           b (edit s "hidden" a #(-> % (t/conj :x) (t/disj :x)))
           c (edit s "unseen" a #(t/disj % :x))]
       (is (= #{} (p/as-of s a) (p/as-of s b) (p/as-of s c)))
       (doseq [[field base] [[:adds b] [:removals c]]]
         (p/with-checkpoint
           s a (fn [empty]
                 (is (= ::p/incomplete
                        (attempt #(edit s (name field) base
                                        (fn [v] (assoc v field (field empty) :dirty true)))))))))
       (is (= a (p/checkpoint-id s)))))))

(deftest missing-child-on-either-half-blocks-mutation-and-restart
  (doseq [field [:adds :removals]]
    (testing (name field)
      (trial
       (fn [s path epoch]
         (let [base (p/checkpoint-id s)
               op (if (= field :adds) t/conj t/disj)
               tip (edit s "history" base
                         #(reduce (fn [v n] (op v n {:flush? false :sync? true})) % (range 0 620 2)))
               later (edit s "later" tip #(reduce (fn [v n] (op v n {:flush? false :sync? true})) % (range 1 620 2)))
               store (:store s)
               root #(parse-uuid (get-in (d/read-commit store %) [:root field]))
               keys-at #(d/reachable-addresses store (root %))
               child (first (set/difference (disj (keys-at tip) (root tip)) (keys-at later)))]
           (p/release! s ["history"])
           (is (uuid? child))
           (k/dissoc store child {:sync? true})
           (is (= ::p/version-gone (attempt #(p/publish! s base later))))
           (is (= ::p/version-gone (attempt #(mt/collect! s))))
           (is (= base (p/checkpoint-id s)))
           (.close s)
           (is (= ::p/version-gone (attempt #(mt/reopen! path epoch))))))))))

(deftest all-physical-one-element-joins
  (trial
   (fn [s _ _]
     (let [empty (p/checkpoint-id s)
           states (for [a [false true] r [false true]] [a r])
           ids (into {} (for [[a r :as bits] states]
                          [bits (edit s (str "state-" a "-" r) empty
                                      #(cond-> % a (t/conj :x) r (t/disj :x)))]))]
       (doseq [[a r :as left] states
               [b u :as right] states]
         (testing (str [left right])
           (let [name (str "join-" a "-" r "-" b "-" u)
                 prepared (join s name (ids left) (ids right))
                 physical (p/with-checkpoint s prepared halves)]
             (is (= (model/union-half a b) (contains? (:adds physical) :x)))
             (is (= (model/union-half r u) (contains? (:removals physical) :x)))
             (is (= (model/joined-visible a r b u) (contains? (p/as-of s prepared) :x)))
             (is (= empty (p/checkpoint-id s))))))))))

(deftest formats-stay-distinct-even-at-the-empty-base
  (trial
   (fn [s path epoch]
     (let [tip (p/checkpoint-id s)]
       (.close s)
       (is (thrown? clojure.lang.ExceptionInfo (mg/reopen! path epoch)))
       (with-open [owner (mt/reopen! path epoch)]
         (is (= tip (p/snapshot-id owner))))
       (let [peer-path (str path "-gset") other (random-uuid)]
         (with-open [peer (mg/create! peer-path other)]
           (is (= tip (p/snapshot-id peer)))
           (is (not= (first (p/checkpoint-key s))
                     (first (p/checkpoint-key (p/with-checkpoints peer {:exclusive? true}))))))
         (is (thrown? clojure.lang.ExceptionInfo (mt/reopen! peer-path other))))))))
