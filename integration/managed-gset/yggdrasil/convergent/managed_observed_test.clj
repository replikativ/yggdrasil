(ns yggdrasil.convergent.managed-observed-test
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [konserve.core :as k]
            [yggdrasil.compliance :as compliance]
            [yggdrasil.convergent :as c]
            [yggdrasil.convergent.durable :as d]
            [yggdrasil.convergent.managed :as managed]
            [yggdrasil.convergent.managed-ormap :as mm]
            [yggdrasil.convergent.managed-orset :as ms]
            [yggdrasil.convergent.ormap :as m]
            [yggdrasil.convergent.orset :as o]
            [yggdrasil.observed :as model]
            [yggdrasil.protocols :as p])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(def key-data {:street 1})
(def value-data {:speed 3})

(def catalog
  [{:kind :orset :create ms/create! :open ms/reopen! :wrong mm/reopen! :collect ms/collect!
    :add #(o/conj % :item) :remove #(o/disj % :item)
    :other #(o/conj % :other) :read o/elements
    :visible #{:item} :empty #{} :retag #(assoc %1 1 (second %2))
    :wrong-behavior #(assoc % :tag-fn identity)}
   {:kind :ormap :create mm/create! :open mm/reopen! :wrong ms/reopen! :collect mm/collect!
    :add #(m/assoc % key-data value-data) :remove #(m/dissoc % key-data)
    :other #(m/assoc % :other :value)
    :read (fn [v] (into {} (map (fn [k] [k (m/get v k)])) (m/keys v)))
    :visible {key-data #{value-data}} :empty {} :retag #(assoc %1 1 (second %2))
    :wrong-behavior #(assoc % :merge-fn max)}])

(defn- scope [s] (p/with-checkpoints s {:exclusive? true}))

(defn- trial
  ([f] (trial catalog f))
  ([cases f]
   (doseq [{:keys [kind create] :as spec} cases]
     (testing (name kind)
       (let [tmp (.toFile (Files/createTempDirectory "observed" (make-array FileAttribute 0)))
             path (str (io/file tmp "data"))
             epoch (random-uuid)]
         (try
           (with-open [h (create path epoch)]
             (is (false? (p/supports-conditional-publication? h)))
             (is (p/supports-conditional-publication? (scope h)))
             (f spec (scope h) path epoch))
           (finally (run! io/delete-file (reverse (file-seq tmp))))))))))

(defn- attempt [op]
  (try (op) (catch clojure.lang.ExceptionInfo e (:type (ex-data e)))))

(defn- edit [s slot base f]
  (first (p/write-at! s slot base #(do (swap! % f) nil))))

(defn- join [s slot base peer]
  (p/with-checkpoint s peer
    (fn [v] (edit s slot base #(c/-join % v)))))

(defn- physical [v]
  [(into #{} (:adds v)) (into #{} (:removals v))])

(deftest compare-observed-tags-with-the-model
  (trial
   (fn [{:keys [add remove visible empty read]} s _ _]
     (let [a (p/checkpoint-id s)
           seed (edit s "seed" a add)]
       (doseq [removed [true false]
               [peer-removed fresh retired] [[false false false] [true false false]
                                             [false true false] [true true false] [true true true]]]
         (let [suffix (str removed "-" peer-removed "-" fresh "-" retired)
               left (edit s (str "left" suffix) seed (if removed remove identity))
               peer (edit s (str "peer" suffix) seed
                          #(cond-> % peer-removed remove fresh add retired remove))
               result (join s (str "result" suffix) left peer)
               reversed (join s (str "reverse" suffix) peer left)
               expected (if (model/after-join removed peer-removed fresh retired) visible empty)]
           (is (= expected (p/as-of s result) (p/with-checkpoint s result read)))
           (is (= (p/with-checkpoint s result physical) (p/with-checkpoint s reversed physical)))
           (is (= a (p/checkpoint-id s)))))
       (is (= visible (p/as-of s seed)))))))

(deftest a-concurrent-add-survives-a-cold-reviewed-union
  (trial
   (fn [{:keys [add remove visible empty open wrong collect]} s path epoch]
     (let [a (p/checkpoint-id s)
           seed (edit s "seed" a add)
           removed (edit s "remove" seed remove)
           peer (edit s "peer" seed add)]
       (p/publish! s a removed)
       (p/release! s ["seed" "remove"])
       (.close s)
       (is (= ::managed/invalid-layout (attempt #(wrong path epoch))))
       (with-open [h (open path epoch)]
         (let [r (scope h)
               result (join r "reviewed" removed peer)]
           (is (= [2 1] (mapv count (p/with-checkpoint r result physical))))
           (is (= empty (p/as-of r removed)))
           (is (= visible (p/as-of r result)))
           (is (= ::p/stale-head (attempt #(p/publish! r a result))))
           (is (= result (p/publish! r removed result)))
           (is (false? (p/includes-checkpoint? r result peer)))
           (p/release! r (p/root-names r))
           (collect r)))
       (with-open [h (open path epoch)]
         (let [r (scope h)
               tip (p/checkpoint-id r)
               removed-again (edit r "retire" tip remove)
               fresh (edit r "readd" removed-again add)]
           (is (= visible (p/as-of r tip) (p/as-of r fresh)))
           (is (= empty (p/as-of r removed) (p/as-of r removed-again)))
           (is (= [3 2] (mapv count (p/with-checkpoint r fresh physical))))))))))

(deftest reject-unobserved-removals-duplicate-tags-and-behavior-changes
  (trial
   (fn [{:keys [add other wrong-behavior retag open]} s path epoch]
     (let [base (p/checkpoint-id s)
           seed (edit s "seed" base add)
           peer (edit s "peer" base other)
           entry #(first (first (p/with-checkpoint s % physical)))
           a (entry seed)
           duplicate (retag (entry peer) a)
           change (fn [v delta] (c/-apply-delta v delta))]
       (is (= ::p/incomplete (attempt #(edit s "missing" base
                                             (fn [v] (change v {:removals #{a}}))))))
       (is (= ::p/incomplete (attempt #(edit s "duplicate" seed
                                             (fn [v] (change v {:adds #{duplicate}}))))))
       (is (= ::p/incomplete (attempt #(edit s "wrong" seed wrong-behavior))))
       (is (= base (p/checkpoint-id s)))
       (let [store (:store s)
             dir (k/get store d/directory-key nil {:sync? true})
             drift (update-in dir [(:cell s) :schema] #(assoc % (dec (count %)) [:unknown]))]
         (k/assoc store d/directory-key drift {:sync? true})
         (is (= ::managed/invalid-authority (attempt #(p/publish! s base seed))))
         (.close s)
         (is (= ::managed/invalid-authority (attempt #(open path epoch)))))))))

(deftest private-writer-contract
  (trial
   (fn [{:keys [kind]} s _ _]
     (let [set? (= kind :orset)
           put (if set?
                 (fn [v text] (o/conj v [(count (o/elements v)) text]))
                 (fn [v text] (m/assoc (m/dissoc v :k) :k text)))
           read (if set? #(second (last (sort (o/elements %)))) #(first (m/get % :k)))
           a (p/checkpoint-id s)
           seed (edit s "base" a #(put % "base"))]
       (p/publish! s a seed)
       (p/release! s ["base"])
       (compliance/test-checkpoint-contract s read (fn [w text] (swap! w put text)))))))

(deftest plain-map-keeps-concurrent-values-on-the-same-key
  (trial
   (filter #(= :ormap (:kind %)) catalog)
   (fn [{:keys [read add remove]} s _ _]
     (let [base (p/checkpoint-id s)
           second-value {:speed 9}
           a (edit s "a" base add)
           b (edit s "b" base #(m/assoc % key-data second-value))
           both (join s "both" a b)
           retired (edit s "retired" a remove)
           remaining (join s "remaining" both retired)]
       (is (= {key-data #{value-data second-value}}
              (p/as-of s both) (p/with-checkpoint s both read)))
       (is (= {key-data #{second-value}}
              (p/as-of s remaining) (p/with-checkpoint s remaining read)))
       (is (= remaining (p/publish! s base remaining)))
       (is (= {key-data #{value-data}} (p/as-of s a)))))))

(deftest warmed-versions-still-check-tombstones-and-tags
  (trial
   (fn [{:keys [add remove other retag]} s _ _]
     (let [a (p/checkpoint-id s)
           b (edit s "retired" a #(remove (add %)))
           c (edit s "peer" a other)
           entry #(first (first (p/with-checkpoint s % physical)))
           forged (retag (entry c) (entry b))]
       (is (= ::p/incomplete
              (attempt #(edit s "reuse" b (fn [v] (c/-apply-delta v {:adds #{forged}}))))))
       (is (= ::p/incomplete
              (attempt #(edit s "forged" b (fn [v] (c/-apply-delta v {:removals #{forged}}))))))
       (is (= a (p/checkpoint-id s)))))))
