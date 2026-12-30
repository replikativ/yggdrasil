(ns yggdrasil.convergent.overlay-isolation-test
  "What an overlay does stays out of its parent's STORE until `merge-down!`.

   An overlay works over its parent's konserve store. Nodes and commits there are
   content-addressed, so sharing them is harmless; a branch's head cell is not. It
   used to be shared too: an overlay's write, `flush!` or `commit!` became what a
   reopened parent held, also after `discard!`, and in `:following` mode the
   overlay's bare delta REPLACED the parent's elements. So every check here reopens
   the store and never trusts the parent value in memory.

   PORTABLE — one `.cljc` body per concern (JVM sync / cljs async via `<?`)."
  (:require [clojure.test :refer [is testing]]
            [yggdrasil.test-async :refer [deftest-async <? <gc sync? file-cfg]]
            [yggdrasil.types :as ytypes]
            [yggdrasil.protocols :as p]
            [yggdrasil.convergent.durable :as d]
            [yggdrasil.convergent.gset :as g]
            [yggdrasil.convergent.orset :as o]
            [yggdrasil.convergent.twopset :as t]
            [yggdrasil.convergent.ormap :as m]
            [yggdrasil.convergent.overlay :as ovl]
            [yggdrasil.kbridge :as kb]
            #?(:cljs [is.simm.partial-cps.async])
            #?(:cljs [is.simm.partial-cps.runtime]))
  #?(:cljs (:require-macros [yggdrasil.test-async :refer [deftest-async <? <gc]]
                            [is.simm.partial-cps.async :refer [async]])))

(def ^:private opts {:sync? sync?})

(def ^:private crdts
  "Every overlayable type: how to open it on a store config, write an element, read
   the elements, flush, sync from another store, and find a merge base; and how to
   remove an element, where the type can."
  [{:type :gset          :open #(g/gset "s" {:store-config %} opts)
    :write g/conj        :read g/elements :flush g/flush! :gc g/gc!
    :peer g/merge-peer!  :base g/merge-base}
   {:type :orset         :open #(o/orset "s" {:store-config %} opts)
    :write o/conj        :remove o/disj   :read o/elements :flush o/flush! :gc o/gc!
    :peer o/merge-peer!  :base o/merge-base}
   {:type :2p-set        :open #(t/twopset "s" {:store-config %} opts)
    :write t/conj        :remove t/disj   :read t/elements :flush t/flush! :gc t/gc!
    :peer t/merge-peer!  :base t/merge-base}
   {:type :ormap         :open #(m/ormap "s" {:store-config %} opts)
    :write (fn ([s x] (m/assoc s x x)) ([s x opts] (m/assoc s x x opts)))
    :remove m/dissoc     :read m/keys     :flush m/flush! :gc m/gc!
    :peer m/merge-peer!  :base m/merge-base}
   {:type :merging-ormap :open #(m/merging-ormap "s" (fn [a b] (max-key hash a b)) {:store-config %} opts)
    :write (fn ([s x] (m/assoc s x x)) ([s x opts] (m/assoc s x x opts)))
    :remove m/dissoc     :read m/keys     :flush m/flush! :gc m/gc!
    :peer m/merge-peer!  :base m/merge-base}])

(def ^:private cases
  (for [crdt crdts mode [:frozen :following]] [crdt mode]))

(defn- stored
  "What a fresh handle on `cfg` finds: elements, branches and the branch tip."
  [{:keys [open read]} cfg]
  #?(:clj  (let [s (open cfg)]
             {:elements (read s) :branches (p/branches s) :tip (:commit s)})
     :cljs (async (let [s (<? (open cfg))]
                    {:elements (<? (read s)) :branches (<? (p/branches s)) :tip (:commit s)}))))

(defn- add-all [{:keys [write]} s xs]
  #?(:clj  (reduce write s xs)
     :cljs (async (loop [s s xs (seq xs)]
                    (if xs (recur (<? (write s (first xs))) (next xs)) s)))))

(defn- fill
  "`xs` written to `s` with one flush."
  [{:keys [write flush]} s xs]
  (let [unflushed (assoc opts :flush? false)]
    #?(:clj  (flush (reduce #(write %1 %2 unflushed) s xs))
       :cljs (async (loop [s s xs (seq xs)]
                      (if xs (recur (<? (write s (first xs) unflushed)) (next xs)) (<? (flush s))))))))

(defn- swap-commit! [write x]
  #?(:clj  (fn [s] (p/commit! (write s x) "in the overlay" opts))
     :cljs (fn [s] (async (<? (p/commit! (<? (write s x)) "in the overlay" opts))))))

(defn- on-a-branch
  "Branch off, write there, come back."
  [write branch x]
  #?(:clj  (fn [s] (-> s
                       (p/branch! branch (p/current-branch s) opts)
                       (p/checkout branch opts)
                       (write x)
                       (p/checkout :main opts)))
     :cljs (fn [s] (async (let [s (<? (p/branch! s branch (p/current-branch s) opts))
                                s (<? (p/checkout s branch opts))
                                s (<? (write s x))]
                            (<? (p/checkout s :main opts)))))))

(deftest-async an-overlay-leaves-the-parent-s-store-alone
  (testing "no operation in or through an overlay changes what reopening the store gives"
    (loop [cs (seq cases)]
      (when cs
        (let [[{:keys [open write read flush] :as crdt} mode] (first cs)
              cfg    (file-cfg)
              parent (<? (open cfg))
              parent (<? (write parent :parent))
              parent (<? (p/commit! parent "parent" opts))
              before (<? (stored crdt cfg))
              ov     (p/overlay parent {:mode mode})
              same?  (fn [after what] (is (= before after) (str (:type crdt) " " mode ": " what)))]
          (is (= #{:parent} (:elements before)))

          (<? (ovl/overlay-swap! ov #(write % :o1)))
          (same? (<? (stored crdt cfg)) "a write")
          (<? (ovl/overlay-swap! ov flush))
          (same? (<? (stored crdt cfg)) "flush!")
          (<? (ovl/overlay-swap! ov (swap-commit! write :o2)))
          (same? (<? (stored crdt cfg)) "commit!")

          (let [effective (<? (ovl/overlay-value ov))
                els       (<? (read effective))]
            (is (= #{:parent :o1 :o2} els) (str (:type crdt) " " mode ": the effective value"))
            (same? (<? (stored crdt cfg)) "overlay-value")
            (<? (write effective :on-the-value))
            (same? (<? (stored crdt cfg)) "a write on the effective value"))

          (<? (ovl/overlay-swap! ov (on-a-branch write :side :o3)))
          (same? (<? (stored crdt cfg)) "branch! and checkout")
          (<? (ovl/overlay-swap! ov #(p/delete-branch! % :side opts)))
          (<? (ovl/overlay-swap! ov #(p/delete-branch! % :main opts)))
          (same? (<? (stored crdt cfg)) "delete-branch!")

          (<? (p/snapshot-id (ovl/overlay-system ov)))
          (<? (p/advance! ov))
          (same? (<? (stored crdt cfg)) "snapshot-id and advance!")

          (p/discard! ov)
          (same? (<? (stored crdt cfg)) "discard!")
          (recur (next cs)))))))

(deftest-async merge-down-is-durable
  (testing "merge-down! makes the union durable, in both modes, also when repeated"
    (loop [cs (seq cases)]
      (when cs
        (let [[{:keys [open write read] :as crdt} mode] (first cs)
              label  (str (:type crdt) " " mode)
              cfg    (file-cfg)
              parent (<? (write (<? (open cfg)) :parent))
              ov     (p/overlay parent {:mode mode})]
          (<? (ovl/overlay-swap! ov #(write % :o1)))
          (let [merged (<? (p/merge-down! ov))
                els    (<? (read merged))
                disk   (<? (stored crdt cfg))]
            (is (= #{:parent :o1} els (:elements disk)) label)
            (<? (ovl/overlay-swap! ov #(write % :o2)))
            (<? (p/merge-down! ov))
            (let [disk (<? (stored crdt cfg))]
              (is (= #{:parent :o1 :o2} (:elements disk)) (str label ": merged again")))
            (testing "and the merged parent keeps writing to its own store"
              (<? (write (<? (p/merge-down! ov)) :later))
              (let [disk (<? (stored crdt cfg))]
                (is (= #{:parent :o1 :o2 :later} (:elements disk)) label))))
          (recur (next cs)))))))

(deftest-async an-overlay-has-branches-of-its-own
  (testing "inside an overlay the branch operations work on the overlay's own heads"
    (loop [cs (seq crdts)]
      (when cs
        (let [{:keys [open write read base] :as crdt} (first cs)
              label  (str (:type crdt))
              cfg    (file-cfg)
              parent (<? (write (<? (open cfg)) :parent))
              ov     (p/overlay parent {:mode :frozen})]
          (testing "an overlay without writes is on its fork point, whatever the parent does"
            (<? (write parent :parent-later))
            (<? (ovl/overlay-swap! ov #(p/checkout % :main opts)))
            (let [els (<? (read (ovl/overlay-system ov)))]
              (is (= #{:parent} els) label)))
          (<? (ovl/overlay-swap! ov #(write % :o1)))
          (<? (ovl/overlay-swap! ov (on-a-branch write :side :o2)))
          (let [sys  (ovl/overlay-system ov)
                els  (<? (read sys))
                bs   (<? (p/branches sys opts))
                mb   (<? (base sys :main :side opts))]
            (is (= #{:parent :o1} els) (str label ": checkout brings the overlay's writes back"))
            (is (= #{:main :side} bs) label)
            (is (= (:commit sys) mb) (str label ": the branch starts at the overlay's tip")))
          (<? (ovl/overlay-swap! ov #(p/merge! % :side opts)))
          (let [els (<? (read (ovl/overlay-system ov)))]
            (is (= #{:parent :o1 :o2} els) (str label ": merge! of the overlay's branch")))
          (testing "merge! of the branch both are on takes in the parent's durable state"
            (<? (ovl/overlay-swap! ov #(p/merge! % :main opts)))
            (let [els (<? (read (ovl/overlay-system ov)))]
              (is (= #{:parent :o1 :o2 :parent-later} els) label)))
          (let [disk (<? (stored crdt cfg))]
            (is (= #{:parent :parent-later} (:elements disk)) label)
            (is (= #{:main} (:branches disk)) label))
          (recur (next cs)))))))

(deftest-async nested-overlays-merge-one-level-at-a-time
  (testing "an overlay of an overlay merges into that overlay, not into the store"
    (loop [cs (seq cases)]
      (when cs
        (let [[{:keys [open write read] :as crdt} mode] (first cs)
              label  (str (:type crdt) " " mode)
              cfg    (file-cfg)
              parent (<? (write (<? (open cfg)) :parent))
              outer  (p/overlay parent {:mode mode})
              _      (<? (ovl/overlay-swap! outer #(write % :outer)))
              inner  (p/overlay (ovl/overlay-system outer) {:mode mode})]
          (<? (ovl/overlay-swap! inner #(write % :inner)))
          (<? (ovl/overlay-swap! outer #(p/checkout % :main opts)))
          (let [els (<? (read (<? (ovl/overlay-value outer))))]
            (is (= #{:parent :outer} els) (str label ": the inner write is not in the outer overlay")))
          (ovl/reseat-overlay! outer (<? (p/merge-down! inner)))
          (let [disk (<? (stored crdt cfg))]
            (is (= #{:parent} (:elements disk)) label))
          (<? (p/merge-down! outer))
          (let [disk (<? (stored crdt cfg))]
            (is (= #{:parent :outer :inner} (:elements disk)) label))
          (recur (next cs)))))))

(deftest-async merge-down-keeps-what-the-parent-wrote-since-the-fork
  (testing "merge-down! joins the parent branch's durable head, not only the value forked from"
    (loop [cs (seq cases)]
      (when cs
        (let [[{:keys [open write remove read] :as crdt} mode] (first cs)
              label  (str (:type crdt) " " mode)
              ;; more than one node, read cold; -1 is removed later, -2 added, -3 and -4 are overlays'
              many   (set (range 300))
              cfg    (file-cfg)
              _      (<? (fill crdt (<? (open cfg)) (conj many -1)))
              parent (<? (open cfg))
              ov1    (p/overlay parent {:mode mode})
              ov2    (p/overlay parent {:mode mode})
              _      (<? (ovl/overlay-swap! ov1 #(write % -3)))
              _      (<? (ovl/overlay-swap! ov2 #(write % -4)))
              later  (<? (write parent -2))
              _      (when remove (<? (remove later -1)))
              kept   (if remove (conj many -2) (conj many -2 -1))
              merged (<? (p/merge-down! ov1))
              els    (<? (read merged))
              disk   (<? (stored crdt cfg))]
          (is (= (conj kept -3) els) (str label ": the merged value"))
          (is (= (conj kept -3) (:elements disk)) (str label ": the store"))
          (let [merged (<? (p/merge-down! ov2))
                els    (<? (read merged))
                disk   (<? (stored crdt cfg))]
            (is (= (conj kept -3 -4) els (:elements disk)) (str label ": a second overlay")))
          (recur (next cs)))))))

(deftest-async merge-down-of-nothing-new
  (testing "what the parent's store and value hold is joined also when the overlay adds nothing"
    (loop [cs (seq cases)]
      (when cs
        (let [[{:keys [open write read] :as crdt} mode] (first cs)
              label  (str (:type crdt) " " mode)
              cfg    (file-cfg)
              parent (<? (write (<? (open cfg)) :parent))
              ov     (p/overlay parent {:mode mode})]
          (is (identical? parent (<? (p/merge-down! ov))) (str label ": nothing at all"))
          (<? (write parent :later))
          (let [els  (<? (read (<? (p/merge-down! ov))))
                disk (<? (stored crdt cfg))]
            (is (= #{:parent :later} els (:elements disk)) (str label ": the parent moved")))
          (let [unflushed (<? (write parent :unflushed (assoc opts :flush? false)))
                els       (<? (read (<? (p/merge-down! (p/overlay unflushed {:mode mode})))))
                disk      (<? (stored crdt cfg))]
            (is (= #{:parent :later :unflushed} els (:elements disk))
                (str label ": the value forked from was not flushed")))
          (recur (next cs)))))))

(deftest-async merge-down-without-a-flush
  (testing "`:flush? false` gives the whole merged value and leaves the store to a later flush"
    (loop [cs (seq cases)]
      (when cs
        (let [[{:keys [open write read flush] :as crdt} mode] (first cs)
              label  (str (:type crdt) " " mode)
              cfg    (file-cfg)
              parent (<? (write (<? (open cfg)) :parent))
              ov     (p/overlay parent {:mode mode})
              _      (<? (ovl/overlay-swap! ov #(write % :o1)))
              _      (<? (write parent :later))
              before (<? (stored crdt cfg))
              merged (<? (p/merge-down! ov (assoc opts :flush? false)))
              els    (<? (read merged))
              after  (<? (stored crdt cfg))]
          (is (= #{:parent :later :o1} els) label)
          (is (= before after) (str label ": nothing written"))
          (<? (flush merged))
          (let [disk (<? (stored crdt cfg))]
            (is (= #{:parent :later :o1} (:elements disk)) label))
          (recur (next cs)))))))

(deftest-async merge-down-keeps-the-parent-branch-s-commits
  (testing "the branch tip never leaves a commit of the parent's behind"
    (loop [cs (seq cases)]
      (when cs
        (let [[{:keys [open write] :as crdt} mode] (first cs)
              label  (str (:type crdt) " " mode)
              cfg    (file-cfg)
              parent (<? (p/commit! (<? (write (<? (open cfg)) :parent)) "one" opts))
              ov     (p/overlay parent {:mode mode})
              _      (<? (ovl/overlay-swap! ov #(write % :o1)))
              later  (<? (p/commit! (<? (write parent :later)) "two" opts))
              merged (<? (p/merge-down! ov))
              disk   (<? (stored crdt cfg))]
          (is (= (:commit later) (:commit merged) (:tip disk))
              (str label ": a commit made since the fork stays the tip"))
          (testing "two handles that committed side by side: a merge commit of both"
            (let [a       (<? (p/commit! (<? (write merged :a)) "a" opts))
                  ov      (p/overlay a {:mode mode})
                  _       (<? (ovl/overlay-swap! ov #(write % :o2)))
                  b       (<? (p/commit! (<? (write merged :b)) "b" opts))
                  merged  (<? (p/merge-down! ov))
                  disk    (<? (stored crdt cfg))
                  graph   (<? (p/commit-graph merged opts))
                  parents (get-in graph [(:commit merged) :parent-ids])
                  history (<? (p/history merged opts))]
              (is (= #{(:commit a) (:commit b)} (set parents)) label)
              (is (= (:commit merged) (:tip disk)) label)
              (is (= #{:parent :later :o1 :a :b :o2} (:elements disk)) label)
              (is (every? (set history) (map :commit [parent later a b])) label)
              (<? (p/merge-down! ov))
              (let [again (<? (stored crdt cfg))]
                (is (= disk again) (str label ": merged again, no further commit")))))
          (recur (next cs)))))))

(deftest-async nested-merge-down-keeps-what-the-outer-overlay-wrote
  (testing "the durable head of a parent that is an overlay's system is that overlay's own"
    (loop [cs (seq cases)]
      (when cs
        (let [[{:keys [open write remove read] :as crdt} mode] (first cs)
              label  (str (:type crdt) " " mode)
              cfg    (file-cfg)
              parent (<? (write (<? (open cfg)) :parent))
              outer  (p/overlay parent {:mode mode})
              _      (<? (ovl/overlay-swap! outer #(add-all crdt % [:outer :gone])))
              inner  (p/overlay (ovl/overlay-system outer) {:mode mode})
              _      (<? (ovl/overlay-swap! inner #(write % :inner)))
              _      (<? (ovl/overlay-swap! outer #(write % :outer-later)))
              _      (when remove (<? (ovl/overlay-swap! outer #(remove % :gone))))
              _      (<? (write parent :parent-later))
              kept   (cond-> #{:parent :outer :outer-later :inner} (not remove) (conj :gone))]
          (ovl/reseat-overlay! outer (<? (p/merge-down! inner)))
          (let [els  (<? (read (<? (ovl/overlay-value outer))))
                disk (<? (stored crdt cfg))]
            (is (= kept els) (str label ": the outer overlay"))
            (is (= #{:parent :parent-later} (:elements disk)) (str label ": the store")))
          (<? (p/merge-down! outer))
          (let [disk (<? (stored crdt cfg))]
            (is (= (conj kept :parent-later) (:elements disk)) (str label ": the store, merged")))
          (recur (next cs)))))))

(deftest-async a-system-seated-from-outside-is-isolated-too
  (testing "reseat-overlay!, or a mutator that answers with the parent's own system"
    (loop [cs (seq cases)]
      (when cs
        (let [[{:keys [open write] :as crdt} mode] (first cs)
              label  (str (:type crdt) " " mode)
              cfg    (file-cfg)
              parent (<? (write (<? (open cfg)) :parent))
              ov     (p/overlay parent {:mode mode})]
          (ovl/reseat-overlay! ov parent)
          (<? (ovl/overlay-swap! ov #(write % :reseated)))
          (<? (ovl/overlay-swap! ov (fn [_] #?(:clj parent :cljs (async parent)))))
          (<? (ovl/overlay-swap! ov #(write % :swapped)))
          (let [disk (<? (stored crdt cfg))]
            (is (= #{:parent} (:elements disk)) label))
          (<? (p/merge-down! ov))
          (let [disk (<? (stored crdt cfg))]
            (is (= #{:parent :swapped} (:elements disk)) label))
          (recur (next cs)))))))

(deftest-async peers-and-overlays
  (testing "a peer merged into an overlay stays there; a peer can merge an overlay's state"
    (loop [cs (seq crdts)]
      (when cs
        (let [{:keys [open write read peer] :as crdt} (first cs)
              label  (str (:type crdt))
              cfg    (file-cfg)
              parent (<? (write (<? (open cfg)) :parent))
              ov     (p/overlay parent {:mode :frozen})
              remote (<? (write (<? (open (file-cfg))) :remote))
              _      (<? (p/branch! remote :other :main opts))]
          (testing "an overlay nothing was written to"
            (let [els (<? (read (<? (peer remote (ovl/overlay-system ov)))))]
              (is (= #{:remote :parent} els) label)))
          (<? (ovl/overlay-swap! ov #(write % :o1)))
          (<? (ovl/overlay-swap! ov #(peer % remote)))
          (let [els  (<? (read (ovl/overlay-system ov)))
                disk (<? (stored crdt cfg))]
            (is (= #{:parent :o1 :remote} els) label)
            (is (= #{:parent} (:elements disk)) label)
            (is (= #{:main} (:branches disk)) label))
          (let [cfg2  (file-cfg)
                third (<? (open cfg2))
                _     (<? (peer third (ovl/overlay-system ov)))
                disk  (<? (stored crdt cfg2))]
            (is (= #{:parent :o1 :remote} (:elements disk))
                (str label ": the overlay's writes reach a store that merges it")))
          (recur (next cs)))))))

(deftest-async snapshots-taken-in-an-overlay-resolve
  (testing "a snapshot id is content-addressed: overlay and parent both read it, before and
            after the merge, and a reopened store does too"
    (loop [cs (seq crdts)]
      (when cs
        (let [{:keys [open write] :as crdt} (first cs)
              label  (str (:type crdt))
              cfg    (file-cfg)
              parent (<? (write (<? (open cfg)) :parent))
              p-snap (<? (p/snapshot-id parent))
              ov     (p/overlay parent {:mode :frozen})
              o-snap (<? (p/snapshot-id (ovl/overlay-system ov)))]
          (is (= p-snap o-snap) (str label ": the same content has the same id"))
          (<? (ovl/overlay-swap! ov #(write % :o1)))
          (let [snap     (<? (p/snapshot-id (ovl/overlay-system ov)))
                ks       #(set (if (map? %) (keys %) %))
                in-ov    (<? (p/as-of (ovl/overlay-system ov) snap))
                in-par   (<? (p/as-of parent snap))
                merged   (<? (p/merge-down! ov))
                m-snap   (<? (p/snapshot-id merged))
                reopened (<? (open cfg))
                in-re    (<? (p/as-of reopened snap))
                old      (<? (p/as-of reopened p-snap))]
            (is (= #{:parent :o1} (ks in-ov) (ks in-par) (ks in-re)) label)
            (is (= #{:parent} (ks old)) label)
            (is (= snap m-snap) (str label ": the merged parent has the overlay's content and id")))
          (recur (next cs)))))))

;; ---- GC ---------------------------------------------------------------------

(defn- now []
  (#?(:clj java.util.Date. :cljs js/Date.) (+ (ytypes/now-ms) 1000)))

(defn- forget-nodes!
  "Drop the decoded nodes `sys`'s storage holds, as its bounded cache does in a store
   large enough, so that reads go to the store."
  [sys]
  (swap! (:cache (:storage sys)) assoc :kv {} :gen->key (sorted-map) :key->gen {}))

(defn- missing-nodes
  "Addresses that branch `branch` of `sys` refers to and the store does not have."
  [sys branch]
  #?(:clj  (let [head (d/load-head (:kv-store sys) branch (:config sys) opts)]
             (into [] (comp (mapcat #(d/reachable-of (:kv-store sys) % opts))
                            (remove #(kb/k-get (:kv-store sys) % opts)))
                   (d/head-roots head)))
     :cljs (async (let [head (<? (d/load-head (:kv-store sys) branch (:config sys) opts))]
                    (loop [roots (seq (d/head-roots head)) addrs [] missing []]
                      (cond
                        (seq addrs) (let [node (<? (kb/k-get (:kv-store sys) (first addrs) opts))]
                                      (recur roots (rest addrs)
                                             (if node missing (conj missing (first addrs)))))
                        roots       (let [addrs (<? (d/reachable-of (:kv-store sys) (first roots) opts))]
                                      (recur (next roots) addrs missing))
                        :else       missing))))))

(defn- on-a-branch-all [crdt branch xs]
  #?(:clj  (fn [s] (-> (fill crdt (-> s (p/branch! branch :main opts) (p/checkout branch opts)) xs)
                       (p/checkout :main opts)))
     :cljs (fn [s] (async (let [_ (<? (p/branch! s branch :main opts))
                                s (<? (p/checkout s branch opts))
                                s (<? (fill crdt s xs))]
                            (<? (p/checkout s :main opts)))))))

(deftest-async gc-spares-what-a-live-overlay-holds
  (testing "a sweep through the parent keeps the nodes only a live overlay refers to: its own
            and those of its fork point, which the parent has since left behind"
    (loop [cs (seq cases)]
      (when cs
        (let [[{:keys [open gc] :as crdt} mode] (first cs)
              label   (str (:type crdt) " " mode)
              cfg     (file-cfg)
              parent  (<? (fill crdt (<? (open cfg)) (range 300)))
              ov      (p/overlay parent {:mode mode})
              _       (<? (ovl/overlay-swap! ov #(fill crdt % (range 300 600))))
              _       (<? (ovl/overlay-swap! ov (on-a-branch-all crdt :side (range 600 900))))
              snap    (<? (p/snapshot-id (ovl/overlay-system ov)))
              advance (<? (fill crdt parent (range 1000 1150)))
              ;; A flush can inline the root and share every stored child with
              ;; the next tree. Export the intermediate snapshot so the sweep
              ;; has a specific, unheld object to reclaim in every tree shape.
              orphan  (<? (p/snapshot-id advance))
              advance (<? (fill crdt advance (range 1150 1300)))
              swept   (<gc (gc advance {:remove-before (now)}))]
          (is (contains? (set (map str swept)) orphan)
              (str label ": the sweep reclaimed the superseded snapshot"))
          (let [missing (<? (missing-nodes (ovl/overlay-system ov) :side))]
            (is (empty? missing) (str label ": the overlay's other branch is whole")))
          (forget-nodes! parent)
          ;; open the overlay's state cold, from the store alone
          (let [cold (<? (p/as-of (<? (open cfg)) snap))]
            (is (= (if (= :frozen mode) 600 300) (count cold)) label))
          (<? (p/merge-down! ov))
          (let [disk (<? (stored crdt cfg))]
            (is (every? (:elements disk) (range 600)) (str label ": the overlay still merges")))
          (recur (next cs)))))))

(deftest-async gc-reclaims-a-discarded-overlay
  (testing "discard! leaves nothing behind that a sweep keeps"
    (loop [cs (seq crdts)]
      (when cs
        (let [{:keys [open write gc] :as crdt} (first cs)
              label  (str (:type crdt))
              cfg    (file-cfg)
              parent (<? (write (<? (open cfg)) -1))
              ov     (p/overlay parent {:mode :frozen})
              _      (<? (ovl/overlay-swap! ov #(fill crdt % (range 300))))
              snap   (<? (p/snapshot-id (ovl/overlay-system ov)))
              kept   (<gc (gc parent {:remove-before (now)}))
              _      (p/discard! ov)
              swept  (<gc (gc parent {:remove-before (now)}))]
          (is (not (contains? (set (map str kept)) snap)) (str label ": spared while it lives"))
          (is (contains? (set (map str swept)) snap) (str label ": swept once discarded"))
          (recur (next cs)))))))

(deftest-async gc-through-an-overlay-is-refused
  (testing "an overlay's system does not know its parent's heads, so it must not sweep them"
    (loop [cs (seq crdts)]
      (when cs
        (let [{:keys [open write gc] :as crdt} (first cs)
              cfg    (file-cfg)
              parent (<? (write (<? (open cfg)) :parent))
              ov     (p/overlay parent {:mode :frozen})
              _      (<? (ovl/overlay-swap! ov #(write % :o1)))
              error  (try (<gc (gc (ovl/overlay-system ov) {:remove-before (now)})) nil
                          (catch #?(:clj Exception :cljs :default) e e))]
          (is (= :yggdrasil.convergent.durable/gc-in-overlay (:type (ex-data error)))
              (str (:type crdt)))
          (let [disk (<? (stored crdt cfg))]
            (is (= #{:parent} (:elements disk)) (str (:type crdt))))
          (recur (next cs)))))))

(deftest-async an-overlay-of-a-reopened-store
  (testing "a store just opened reads lazily; its overlay branches, returns and merges alike"
    (loop [cs (seq cases)]
      (when cs
        (let [[{:keys [open write read] :as crdt} mode] (first cs)
              label  (str (:type crdt) " " mode)
              cfg    (file-cfg)
              _      (<? (write (<? (open cfg)) :parent))
              ov     (p/overlay (<? (open cfg)) {:mode mode})]
          (<? (ovl/overlay-swap! ov #(write % :o1)))
          (<? (ovl/overlay-swap! ov (on-a-branch write :side :o2)))
          (let [els (<? (read (<? (ovl/overlay-value ov))))]
            (is (= #{:parent :o1} els) label))
          (<? (p/merge-down! ov))
          (let [disk (<? (stored crdt cfg))]
            (is (= #{:parent :o1} (:elements disk)) label))
          (recur (next cs)))))))

(deftest-async concurrent-overlays-do-not-see-each-other
  (testing "two overlays of one parent share its store and nothing else"
    (loop [cs (seq cases)]
      (when cs
        (let [[{:keys [open write read] :as crdt} mode] (first cs)
              label  (str (:type crdt) " " mode)
              cfg    (file-cfg)
              parent (<? (write (<? (open cfg)) :parent))
              a      (p/overlay parent {:mode mode})
              b      (p/overlay parent {:mode mode})]
          (<? (ovl/overlay-swap! a #(write % :a)))
          (<? (ovl/overlay-swap! b #(write % :b)))
          (<? (ovl/overlay-swap! a #(p/checkout % :main opts)))
          (let [ea (<? (read (<? (ovl/overlay-value a))))
                eb (<? (read (<? (ovl/overlay-value b))))]
            (is (= #{:parent :a} ea) label)
            (is (= #{:parent :b} eb) label))
          (p/discard! a)
          (<? (p/merge-down! b))
          (let [disk (<? (stored crdt cfg))]
            (is (= #{:parent :b} (:elements disk)) label))
          (recur (next cs)))))))

#?(:clj
   (clojure.test/deftest an-overlay-flushing-during-its-parent-s-flush
     (testing "a flush buffers nodes in the storage; the overlay's must not take the parent's"
       (doseq [[{:keys [open write flush] :as crdt} mode] cases]
         (let [label     (str (:type crdt) " " mode)
               cfg       (file-cfg)
               parent    (fill crdt (open cfg) (range 200))
               ov        (p/overlay parent {:mode mode})
               store-set d/store-set!
               between   (atom #(ovl/overlay-swap! ov (fn [s] (write s 2000))))
               parent    (reduce #(write %1 %2 {:sync? true :flush? false}) parent (range 1000 1400))
               parent    (with-redefs [d/store-set! (fn [s storage opts]
                                                      (let [root (store-set s storage opts)]
                                                        ;; the parent's nodes are buffered now
                                                        (when-let [f (first (reset-vals! between nil))]
                                                          (f))
                                                        root))]
                           (flush parent))]
           (is (= [] (missing-nodes parent :main)) label)
           (is (= (into (set (range 200)) (range 1000 1400)) (:elements (stored crdt cfg))) label)
           (is (contains? ((:read crdt) (ovl/overlay-system ov)) 2000) label))))))
