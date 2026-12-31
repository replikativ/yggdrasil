(ns yggdrasil.convergent.checkpoints-test
  (:require [clojure.test :refer [deftest is]]
            [konserve.gc :as kgc]
            [org.replikativ.persistent-sorted-set :as pss]
            [yggdrasil.convergent :as c]
            [yggdrasil.composite :as composite]
            [yggdrasil.convergent.durable :as d]
            [yggdrasil.convergent.fence :as fence]
            [yggdrasil.convergent.gset :as g]
            [yggdrasil.convergent.ormap :as m]
            [yggdrasil.convergent.orset :as o]
            [yggdrasil.convergent.twopset :as two]
            [yggdrasil.fn-registry :as fr]
            [yggdrasil.kbridge :as kb]
            [yggdrasil.protocols :as p]
            [yggdrasil.storage :as storage]
            [yggdrasil.test-async :refer [file-cfg]]))

(defn- scope [s] (p/with-checkpoints s {:exclusive? true}))

(defn- collect [s]
  (let [result (promise)]
    ((p/gc-sweep! s #{} {:grace-period-ms 0}) #(deliver result %) #(deliver result %))
    (let [v (deref result 10000 ::timeout)]
      (is (not= ::timeout v))
      (if (instance? Throwable v) (throw v) v))))

(defn- error [f] (try (f) nil (catch Exception e (:type (ex-data e)))))

(deftest exact-canonical-head
  (let [s (g/gset "canonical")
        c (scope s)
        a (p/checkpoint-id c)
        flushed (g/conj s :a)]
    (is (= ::p/unsupported (error #(p/with-checkpoints s))))
    (is (= ::p/incomplete (error #(p/checkpoint-id c))))
    (is (= ::p/incomplete (error #(scope (g/conj s :b {:sync? true :flush? false})))))
    (is (= #{} (p/with-checkpoint c a g/elements)))
    (let [first-head (p/commit! flushed)
          b (p/checkpoint-id c)
          latest (p/commit! (g/conj first-head :b))
          tip (p/checkpoint-id c)]
      (is (= (:commit latest) tip))
      (is (set? (collect latest)))
      (is (= #{:a} (p/with-checkpoint c b g/elements)))
      (is (= #{:a :b} (p/with-checkpoint c tip g/elements)))
      (is (= ::p/incomplete (error #(p/write-at! c "foreign" b (fn [w] (reset! w latest))))))
      (p/release! c ["foreign"])
      (p/commit! (g/conj s :reset))
      (is (= ::p/incomplete (error #(p/checkpoint-id c)))))))

(deftest scope-and-missing-payload
  (is (= ::p/unsupported (error #(scope (o/orset "custom" {:tag-fn identity})))))
  (is (= ::p/unsupported (error #(scope (m/merging-ormap "custom" max)))))
  (let [s (scope (p/commit! (o/conj (o/orset "x") :one)))
        id (p/checkpoint-id s)
        kv (:kv-store s)
        removed (-> (d/read-commit kv id) :root :removals parse-uuid)]
    (kb/k-dissoc kv removed {:sync? true})
    (is (= ::p/version-gone (error #(p/with-checkpoint s id o/elements))))
    (is (= ::p/version-gone (error #(p/retain! s "missing" id))))
    (is (empty? (p/root-names s)))))

(deftest aliases-cannot-reinterpret-a-head
  (let [s (scope (o/orset "one"))
        kv (:kv-store s)]
    (is (= (p/checkpoint-key s)
           (p/checkpoint-key (scope (o/orset "alias" {:kv-store kv})))))
    (is (= ::p/unsupported (error #(scope (two/twopset "other" {:kv-store kv})))))))

(deftest collection-before-canonical-refresh
  ;; A is the last checkpoint. Native writes advance the same cell to B
  ;; and C. A crash can leave the first sweep ahead of the next capture.
  (doseq [[open put drop read-value]
          [[g/gset g/conj (fn [s _] s) g/elements]
           [two/twopset two/conj two/disj two/elements]
           [o/orset o/conj o/disj o/elements]
           [m/ormap #(m/assoc %1 %2 :value) m/dissoc m/keys]]]
    (let [cfg (file-cfg)
          reopen #(open "canonical" {:store-config cfg})
          ;; A surviving member keeps B's adds distinct from C's tombstones.
          a (p/commit! (-> (reopen) (put :always) (put :a)))
          anchor (p/checkpoint-id (scope a))
          b (p/commit! (-> a (drop :a) (put :b)))
          c (p/commit! (-> b (drop :b) (put :c)))
          expected (mapv read-value [a b c])]
      (Thread/sleep 5)
      (is (set? (collect (reopen))))
      (let [r (scope (reopen))]
        (is (= (:commit c) (p/checkpoint-id r)))
        (is (= expected
               (mapv #(p/with-checkpoint r % read-value) [anchor (:commit b) (:commit c)])))))))

(deftest only-registered-heads-keep-history-in-a-shared-store
  (let [parent (composite/composite
                [(fn [kv opts] (g/gset "protected" {:kv-store kv :cell-ns "p"} opts))
                 (fn [kv opts] (g/gset "ordinary" {:kv-store kv :cell-ns "o"} opts))]
                {:store-config (file-cfg)})
        s (composite/get-subsystem parent "protected")
        t (composite/get-subsystem parent "ordinary")
        registered (scope s)
        _ (p/checkpoint-id registered)
        advance (fn [system x]
                  (let [b (p/commit! (g/conj system x))]
                    (p/commit! (g/conj b :later))
                    (:commit b)))
        kept (advance s :kept)
        ;; Use disjoint, single-leaf roots. A larger tree may share B as a subtree.
        expired (advance t :other)
        address #(parse-uuid (:root (d/read-commit (:kv-store s) %)))]
    (Thread/sleep 5)
    (is (map? (collect parent)))
    (is (some? (kb/k-get (:kv-store s) (address kept) {:sync? true})))
    (is (nil? (kb/k-get (:kv-store s) (address expired) {:sync? true})))
    (is (= #{:kept} (p/with-checkpoint registered kept g/elements)))))

(deftest missing-canonical-head-prevents-collection
  (let [s (scope (g/gset "missing-head"))
        kv (:kv-store s)
        anchor (p/checkpoint-id s)
        cell (d/head-key (:config s) :main)
        head (kb/k-get kv cell {:sync? true})
        orphan (random-uuid)]
    (kb/k-assoc kv orphan :orphan {:sync? true})
    (kb/k-dissoc kv cell {:sync? true})
    (Thread/sleep 5)
    (is (= ::d/invalid-history (error #(collect s))))
    (is (= :orphan (kb/k-get kv orphan {:sync? true})))
    (kb/k-assoc kv cell head {:sync? true})
    (is (= anchor (p/checkpoint-id s)))
    (is (contains? (collect s) orphan))))

(deftest cold-file-history
  (let [cfg (file-cfg)
        open #(m/ormap "files" {:store-config cfg})
        s (scope (p/commit! (m/assoc (open) :k :initial)))
        a (p/checkpoint-id s)
        [b] (p/write-at! s "source" a #(swap! % m/dissoc :k))
        [c] (p/write-at! s "child" b #(swap! % m/assoc :k :new))]
    (p/release! s ["source"])
    (is (set? (collect s)))
    (let [reopened (scope (open))]
      (is (= (p/checkpoint-key s) (p/checkpoint-key reopened)))
      (is (= #{"child"} (p/root-names reopened)))
      (is (p/ancestor? reopened b c))
      (is (= [#{:initial} #{} #{:new}]
             (mapv #(p/with-checkpoint reopened % (fn [v] (set (m/get v :k)))) [a b c])))
      (p/release! reopened ["child"])
      (Thread/sleep 5)
      (is (contains? (collect reopened) c))
      (is (= ::p/version-gone (error #(p/with-checkpoint reopened c m/keys)))))))

(deftest shared-store
  (let [parent (composite/composite
                [(fn [kv opts] (g/gset "g" {:kv-store kv :cell-ns "g"} opts))
                 (fn [kv opts] (o/orset "o" {:kv-store kv :cell-ns "o"} opts))]
                {:store-config (file-cfg)})
        g (scope (composite/get-subsystem parent "g"))
        o (scope (composite/get-subsystem parent "o"))
        [a] (p/write-at! g "same" (p/checkpoint-id g) #(swap! % g/conj :left))
        [b] (p/write-at! o "same" (p/checkpoint-id o) #(swap! % o/conj :right))]
    (is (map? (collect parent)))
    (is (= #{:left} (p/with-checkpoint g a g/elements)))
    (p/release! g ["same"])
    (is (map? (collect parent)))
    (is (= #{"same"} (p/root-names o)))
    (is (= #{:right} (p/with-checkpoint o b o/elements)))
    (p/release! o ["same"])))

(defn exercise-sweep [observe]
  (let [s (scope (g/gset "transfer"))
        a (p/checkpoint-id s)
        [b] (p/write-at! s "source" a
                         (fn [w]
                           (is (= ::fence/busy (error #(collect s))))
                           (swap! w g/conj :one)))
        sweep kgc/sweep!
        transfer (fn [] (p/retain! s "destination" b) (p/release! s ["source"]))]
    (doseq [phase [:source :destination :released]]
      (let [mark (promise)]
        (with-redefs [kgc/sweep! (fn ([kv live cutoff]
                                      (deliver mark (contains? live b))
                                      (when (= phase :source)
                                        (transfer)
                                        (is (= ::fence/busy (error #(p/write-at! s "busy" a identity))))
                                        (p/release! s ["busy"]))
                                      (sweep kv live cutoff))
                                   ([kv live cutoff a b] (sweep kv live cutoff a b)))]
          (when (= phase :released) (p/release! s ["destination"]))
          (Thread/sleep 5)
          (is (set? (collect s)))
          (observe phase (deref mark 1000 ::timeout)
                   (boolean (d/read-commit (:kv-store s) b))))))))

(deftest handover-during-sweep
  (exercise-sweep (fn [phase mark present] (is (= (not= :released phase) mark present)))))

(deftest interrupted-at-directory-write
  ;; Lose the acknowledgment either just after reservation or just after
  ;; the protected result replaced the base. Reopen without the first cache.
  (doseq [boundary [1 2]]
    (let [cfg (file-cfg)
          open #(scope (g/gset "restart" {:store-config cfg}))
          s (open)
          a (p/checkpoint-id s)
          count-writes (atom 0)
          entered (atom false)
          put kb/k-assoc]
      (with-redefs [kb/k-assoc
                    (fn [kv key & args]
                      (let [result (apply put kv key args)]
                        (when (and (= 2 (count args)) (= key d/directory-key) (= boundary (swap! count-writes inc)))
                          (throw (ex-info "Lost reply" {:type ::lost})))
                        result))]
        (is (= ::lost (error #(p/write-at! s "attempt" a
                                           (fn [w] (reset! entered true) (swap! w g/conj :private)))))))
      (let [reopened (open)
            kv (:kv-store reopened)
            slot (d/head-key (:config reopened) :main)
            held (get-in (kb/k-get kv d/directory-key {:sync? true}) [slot :roots "attempt"])]
        (is (= (= boundary 2) @entered))
        (is (= #{"attempt"} (p/root-names reopened)))
        (is (= a (p/checkpoint-id reopened)))
        (is (set? (collect reopened)))
        (is (= (if (= boundary 1) #{} #{:private})
               (p/with-checkpoint reopened held g/elements)))
        (dotimes [_ 2] (p/release! reopened ["attempt"]))
        (is (empty? (p/root-names reopened)))))))

(deftest failed-mark-releases-sweep-fence
  (let [s (scope (g/gset "missing-parent"))
        a (p/checkpoint-id s)
        [b] (p/write-at! s "parent" a #(swap! % g/conj 1))
        [c] (p/write-at! s "child" b #(swap! % g/conj 2))
        kv (:kv-store s)
        parent (d/read-commit kv b)]
    (p/release! s ["parent"])
    (kb/k-dissoc kv b {:sync? true})
    (is (= ::d/invalid-history (error #(collect s))))
    (is (= b (d/store-commit! kv parent)))
    (is (= a (p/checkpoint-id s)))
    (is (set? (collect s)))
    (is (= #{1 2} (p/with-checkpoint s c g/elements)))
    (p/release! s ["child"])))

(deftest registered-merge-behavior-survives-reopen
  (let [cfg (file-cfg)
        id (fr/register-fn! ::maximum max)
        open #(scope (m/merging-ormap "temperature" id {:store-config cfg}))
        s (open)
        a (p/checkpoint-id s)
        [b] (p/write-at! s "forecast" a #(swap! % (fn [v] (-> v (m/assoc :c 4) (m/assoc :c 2)))))
        reopened (open)]
    (is (= 4 (p/with-checkpoint reopened b #(m/get % :c))))
    (is (= ::p/unsupported (error #(scope (m/ormap "alias" {:store-config cfg})))))
    (p/release! reopened ["forecast"])))

(deftest reloaded-ormap-entries-can-be-joined-and-diffed
  (doseq [[key value] [[:config {:speed 3}] [{:id 4} :value]]]
    (let [cfg (file-cfg)
          ;; Write with the old vector order, then open with defaults.
          legacy (fn [a b] (compare a b))
          old (p/commit! (m/assoc (m/ormap "map" {:store-config cfg :comparator legacy}) key value))
          _ (is (identical? legacy (:comparator old)))
          _ (is (= ::p/unsupported (error #(scope old))))
          _ (storage/close! (:kv-store old) cfg)
          open #(scope (m/ormap "map" {:store-config cfg}))
          s (open)
          a (p/checkpoint-id s)
          [b] (p/write-at! s "revision" a #(do (swap! % m/assoc :extra 42) nil))]
      (storage/close! (:kv-store s) cfg)
      (let [r (open)]
        (try
          (is (= a (p/checkpoint-id r)))
          (p/with-checkpoint
            r a
            (fn [before]
              (p/with-checkpoint
                r b
                (fn [after]
                  (let [x (first (:adds before))
                        y (first (filter #{x} (:adds after)))
                        delta (pss/diff (:adds before) (:adds after))
                        joined (c/-join before after {:sync? true :flush? false})]
                    (is (= x y))
                    (is (not (identical? x y)))
                    (is (= 0 ((:comparator before) x y)))
                    (is (= [[:extra 42]] (mapv #(subvec % 2) (:added delta))))
                    (is (empty? (:removed delta)))
                    (is (= #{value} (m/get joined key)))
                    (is (= #{42} (m/get joined :extra))))))))
          (finally (storage/close! (:kv-store r) cfg)))))))

(deftest ormap-preserves-comparable-numeric-order
  (let [cmp (:comparator (m/ormap "numeric" {:comparator compare}))
        numbers [(byte -2) (int 1) 1N 1.0M (float 1.0) -0.0 0.0 1/2 2.5]
        entries (mapv (fn [n] ["key" "id" :k n]) numbers)]
    (doseq [x entries y entries]
      (is (= (compare x y) (cmp x y))))))
