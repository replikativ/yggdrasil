(ns yggdrasil.convergent.branch-source-test
  "Branching distinguishes a named source (value and tip) from a content
   import (value only). These tests also exercise cold file-store reads."
  (:require [clojure.test :refer [is]]
            [yggdrasil.test-async :refer [deftest-async <? sync? file-cfg]]
            [yggdrasil.protocols :as p]
            [yggdrasil.convergent.durable :as d]
            [yggdrasil.convergent.gset :as g]
            [yggdrasil.convergent.twopset :as t]
            [yggdrasil.convergent.orset :as o]
            [yggdrasil.convergent.ormap :as m]
            #?(:cljs [is.simm.partial-cps.async])
            #?(:cljs [is.simm.partial-cps.runtime]))
  #?(:cljs (:require-macros [yggdrasil.test-async :refer [deftest-async <?]]
                            [is.simm.partial-cps.async :refer [async]])))

(def ^:private opts {:sync? sync?})
(def ^:private cases
  [[g/gset g/conj nil g/elements]
   [t/twopset t/conj t/disj t/elements]
   [o/orset o/conj o/disj o/elements]
   [m/ormap #(m/assoc %1 %2 %2 %3) m/dissoc m/keys]
   [#(m/merging-ormap %1 max %2 %3) #(m/assoc %1 %2 %2 %3) m/dissoc m/keys]])

(deftest-async branch-sources-survive-reopen
  (loop [remaining (seq cases)]
    (when remaining
      (let [[open add drop-value elements] (first remaining)
            cfg {:store-config (file-cfg)}
            fresh (<? (open "s" cfg opts))
            _ (<? (p/branch! fresh :empty))
            written (<? (add fresh :x opts))
            _ (<? (p/branch! written :prior))
            removed (if drop-value (<? (drop-value written :x)) written)
            marked (<? (p/commit! removed))
            live (<? (add marked :kept opts))
            snapshot (<? (p/snapshot-id live))
            _ (<? (p/branch! live :named))
            advanced (<? (p/commit! (<? (add live :later opts))))
            _ (<? (p/branch! advanced :imported snapshot))
            _ (<? (p/branch! live :explicit :main))
            cold (<? (open "s" cfg opts))
            explicit (<? (p/checkout cold :explicit))
            named (<? (p/checkout cold :named))
            imported (<? (p/checkout cold :imported))
            expected (if drop-value #{:kept} #{:x :kept})]
        (is (empty? (<? (elements (<? (p/checkout cold :empty))))))
        (is (= (:commit marked) (:commit named)) "uncommitted payload keeps the observed tip")
        (is (= (:id (d/base-commit)) (:commit imported)) "content imports inherit no later history")
        (is (= expected (<? (elements named)) (<? (elements imported))))
        (is (= (:commit advanced) (:commit explicit)) "an explicit source resolves the named head")
        (is (= (conj expected :later) (<? (elements cold)) (<? (elements explicit))))
        (when drop-value
          (is (= expected (<? (elements (<? (p/merge! imported :prior)))))
              "joining the old addition cannot resurrect a tombstoned value"))
        (recur (next remaining))))))

(deftest-async invalid-sources-cannot-flush-or-create
  (loop [remaining (seq cases)]
    (when remaining
      (let [[open add _ elements] (first remaining)
            cfg {:store-config (file-cfg)}
            fresh (<? (open "s" cfg opts))
            dirty (<? (add fresh :local (assoc opts :flush? false)))
            kv (:kv-store fresh)
            config (:config fresh)
            head (<? (d/load-head kv :main config opts))
            partial (dissoc head (if (contains? head :root) :root :removals))]
        (<? (d/register-branch! kv :no-head config opts))
        (<? (d/save-head! kv :unregistered head config opts))
        (<? (d/save-head! kv :partial partial config opts))
        (<? (d/register-branch! kv :partial config opts))
        (<? (d/save-head! kv :no-tip (assoc head :commit (random-uuid)) config opts))
        (<? (d/register-branch! kv :no-tip config opts))
        (loop [sources (seq [:absent :no-head :unregistered :partial :no-tip
                             "main" (str (random-uuid)) (str (:commit fresh))])]
          (when sources
            (let [source (first sources)
                  branch-error (try (<? (p/branch! dirty :dest source)) nil
                                    (catch #?(:clj Exception :cljs :default) e e))
                  checkout-error (try (<? (p/checkout dirty source)) nil
                                      (catch #?(:clj Exception :cljs :default) e e))]
              (is (= ::d/invalid-source (:type (ex-data branch-error))) (str source))
              (is (= ::d/invalid-source (:type (ex-data checkout-error))) (str source))
              (recur (next sources)))))
        (let [error (try (<? (open "s" (assoc cfg :branch :absent) opts)) nil
                         (catch #?(:clj Exception :cljs :default) e e))]
          (is (= ::d/invalid-source (:type (ex-data error))) "explicit reopen must not select main"))
        (is (nil? (<? (d/load-head kv :dest config opts))))
        (is (not (contains? (<? (p/branches fresh)) :dest)))
        (is (empty? (<? (elements (<? (open "s" cfg opts))))) "a rejected checkout never flushes")
        (is (= #{:local} (<? (elements (<? (p/checkout dirty :main))))) "same-branch checkout flushes the working value")
        (recur (next remaining))))))

(deftest-async dirty-fork-persists-its-own-children
  (let [cfg {:store-config (file-cfg)}
        fresh (<? (t/twopset "set" cfg opts))
        dirty (<? (t/into fresh (range 512) (assoc opts :flush? false)))
        _ (<? (p/branch! dirty :copy))
        cold (<? (t/twopset "set" cfg opts))]
    (is (empty? (<? (t/elements cold))))
    (is (= (set (range 512)) (<? (t/elements (<? (p/checkout cold :copy))))))))
