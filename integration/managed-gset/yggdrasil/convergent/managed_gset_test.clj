(ns yggdrasil.convergent.managed-gset-test
  (:require [clojure.core.async :as ca]
            [clojure.main :as main]
            [clojure.java.io :as io]
            [clojure.set :as set]
            [clojure.test :refer [deftest is testing]]
            [konserve.core :as k]
            [konserve.gc :as kgc]
            [yggdrasil.compliance :as compliance]
            [yggdrasil.convergent.managed.file :as file]
            [yggdrasil.installation :as model]
            [yggdrasil.convergent.managed-gset :as mg]
            [yggdrasil.convergent.managed :as managed]
            [yggdrasil.convergent.durable :as d]
            [yggdrasil.convergent.gset :as g]
            [yggdrasil.protocols :as p]
            [yggdrasil.storage :as storage])
  (:import [java.nio.file Files FileAlreadyExistsException NoSuchFileException]
           [java.nio.file.attribute FileAttribute]
           [java.util.concurrent RejectedExecutionException]))

(def opts {:sync? true})

(defn attempt [f]
  (try (f) (catch clojure.lang.ExceptionInfo e (:type (ex-data e)))))

(defn configure [owner] (p/with-checkpoints owner {:exclusive? true}))

(defn trial [f]
  (let [tmp (.toFile (Files/createTempDirectory "gset-publish" (make-array FileAttribute 0)))
        h (configure (mg/create! (str (io/file tmp "data")) (random-uuid)))]
    (try (f h)
         (finally
           (when (.isValid (get-in h [:backend :lease])) (.close h))
           (doseq [file (reverse (file-seq tmp))] (io/delete-file file))))))

(defn add! [h slot id x]
  (first (p/write-at! h slot id #(do (swap! % g/conj x) :done))))

(deftest monotone-with-an-exact-expected-head
  (trial
   (fn [h]
     (let [a (p/checkpoint-id h)
           b (add! h "b" a :one)
           c (add! h "c" b :two)
           sibling (add! h "sibling" a :other)]
       (is (= a (p/checkpoint-id h)))
       (is (= b (p/publish! h a b)))
       (is (= ::p/stale-head (attempt #(p/publish! h a c))))
       (is (= ::managed/diverged (attempt #(p/publish! h b sibling))))
       (is (= b (p/checkpoint-id h)))
       (is (= c (p/publish! h b c)))
       (is (p/includes-checkpoint? h c b))
       (is (p/includes-checkpoint? h c c))
       (is (false? (p/includes-checkpoint? h c sibling)))
       (let [same (add! h "same" c :two)]
         (is (not= c same))
         (is (= same (p/publish! h c same)))
         (is (= ::p/stale-head (attempt #(p/publish! h c same))))
         (is (= #{:one :two} (p/with-checkpoint h same g/elements))))
       (p/release! h ["b" "c" "sibling" "same"])
       (is (= ::p/version-gone (attempt #(p/publish! h (p/checkpoint-id h) sibling))))
       (Thread/sleep 10)
       (is (contains? (mg/collect! h) sibling))
       (is (= #{:one} (p/with-checkpoint h b g/elements)))))))

(deftest stale-incarnation-and-legacy-refusal
  (trial
   (fn [{:keys [path epoch store system] :as h}]
     (let [a (p/checkpoint-id h)
           b (add! h "review" a :private)
           stamp #(k/get store d/directory-key nil (assoc opts :with-revision? true))
           before (stamp)]
       (is (= ::file/busy (attempt #(configure (mg/reopen! path epoch)))))
       (is (thrown? FileAlreadyExistsException (mg/create! path (random-uuid))))
       (is (= ::d/invalid-source
              (attempt #(g/gset "ordinary" {:store-config (:store-config system)}))))
       (is (= ::p/unsupported (attempt #(p/with-checkpoints system {:exclusive? true}))))
       (is (false? (p/supports-conditional-publication? system)))
       (is (false? (p/supports-conditional-publication? (dissoc h ::p/scope))))
       (is (true? (p/supports-conditional-publication? h)))
       (let [result (promise)]
         ((d/gc! store [] {} {:grace-period-ms 0}) #(deliver result %) #(deliver result %))
         (is (= ::d/invalid-directory (:type (ex-data (deref result 5000 nil))))))
       ;; Even an escaped private writer carries only isolated mutable cells.
       (p/commit! (g/conj system :ignored))
       (is (= before (stamp)))
       (.close h)
       (is (= ::file/closed (attempt #(p/publish! h a b))))
       (is (= ::file/closed (attempt #(add! h "stale" a :late))))
       (is (= ::managed/invalid-authority (attempt #(mg/reopen! path (random-uuid)))))
       (let [r (configure (mg/reopen! path epoch))]
         (try
           (is (= (p/checkpoint-key h) (p/checkpoint-key r)))
           (is (= a (p/checkpoint-id r)))
           (is (= #{"review"} (p/root-names r)))
           (is (= #{:private} (p/with-checkpoint r b g/elements)))
           (finally (.close r))))))))

(deftest no-in-place-adoption
  (trial
   (fn [h]
     (let [path (.getPath (io/file (.getParentFile (io/file (:path h))) "ordinary"))
           cfg {:path path :id (random-uuid) :backend :file}
           s (p/commit! (g/conj (g/gset "ordinary" {:store-config cfg}) :preserved))]
       (try
         (is (thrown? FileAlreadyExistsException (mg/create! path (random-uuid))))
         (is (thrown? NoSuchFileException (mg/reopen! path (:id cfg))))
         (is (= #{:preserved} (g/elements (p/checkout s :main))))
         (finally (storage/close! (:kv-store s) cfg)))))))

(deftest missing-physical-root-blocks-publication
  (trial
   (fn [{:keys [store] :as h}]
     (let [a (p/checkpoint-id h)
           b (add! h "b" a :first)
           c (add! h "c" b :second)
           address (parse-uuid (:root (d/read-commit store b)))]
       (p/release! h ["b"])
       (k/dissoc store address opts)
       (is (= ::p/version-gone (attempt #(p/publish! h a c))))
       (is (= a (p/checkpoint-id h)))
       (is (= ::p/version-gone (attempt #(mg/collect! h))))
       (is (= #{"c"} (p/root-names h)))))))

(deftest one-winner
  (trial
   (fn [h]
     (let [a (p/checkpoint-id h)
           b (add! h "b" a :one)
           c (add! h "c" a :two)
           ready (promise)
           start (fn [id] (future @ready (attempt #(p/publish! h a id))))
           p1 (start b) p2 (start c)]
       (deliver ready true)
       (let [results [(deref p1 5000 ::timeout) (deref p2 5000 ::timeout)]]
         (is (= #{::p/stale-head (p/checkpoint-id h)} (set results)))
         (is (contains? #{b c} (p/checkpoint-id h)))
         (is (= #{"b" "c"} (p/root-names h))))))))

(deftest actual-storage-precondition
  ;; Inject a metadata-only intervening revision after the comparison. The
  ;; storage write itself must refuse, independently of the owner monitor.
  (trial
   (fn [h]
     (let [a (p/checkpoint-id h)
           b (add! h "b" a :one)
           put @#'managed/store-authority!]
       (with-redefs-fn {#'managed/store-authority!
                        (fn [kv rev dir]
                          (k/assoc kv d/directory-key
                                   (assoc-in (k/get kv d/directory-key nil opts)
                                             [(:cell h) :roots "concurrent"] a)
                                   (assoc opts :expected-revision rev))
                          (put kv rev dir))}
         #(is (= :konserve/revision-mismatch (attempt (fn [] (p/publish! h a b))))))
       (is (= a (p/checkpoint-id h)))
       (is (= #{"b" "concurrent"} (p/root-names h)))))))

(deftest incomplete-ancestry-and-collection-exclusion
  (trial
   (fn [h]
     (let [a (p/checkpoint-id h)
           b (add! h "b" a :one)
           c (first (p/write-at! h "c" b
                                 (fn [writer]
                                   (is (= ::file/busy (attempt #(mg/collect! h))))
                                   (is (= ::file/busy (attempt #(.close h))))
                                   (swap! writer g/conj :two) nil)))
           store (:store h)
           saved (d/read-commit store b)]
       (p/release! h ["b"])
       (k/dissoc store b opts)
       (is (= ::p/version-gone (attempt #(p/publish! h a c))))
       (is (= ::p/version-gone (attempt #(p/includes-checkpoint? h c a))))
       (is (= ::p/version-gone (attempt #(mg/collect! h))))
       (is (= a (p/checkpoint-id h)))
       (is (= b (d/store-commit! store saved)))
       (is (= c (p/publish! h a c)))))))

(defn many! [h slot base xs]
  (first (p/write-at! h slot base
                      (fn [w] (swap! w #(reduce (fn [s x] (g/conj s x {:sync? true :flush? false})) % xs)) nil))))

(defn root [h id] (parse-uuid (:root (d/read-commit (:store h) id))))
(defn tree [h id] (d/reachable-addresses (:store h) (root h id)))

(defn- unique-child [h target versions]
  (let [children (disj (tree h target) (root h target))
        exclusive (apply set/difference children (map (partial tree h) (disj versions target)))]
    (assert (seq exclusive) "Fixture needs at least one unshared child")
    (first exclusive)))

(deftest missing-node-blocks-every-transition
  (doseq [position [:prepared :before-expected :unrelated]]
    (testing (name position)
      (trial
       (fn [{:keys [store path epoch] :as h}]
         (let [base (p/checkpoint-id h)
               a (many! h "a" base (range 0 620 2))
               b (many! h "b" a (range 1 620 2))
               c (many! h "c" b (range 620 1100))
               other (many! h "other" base (range -400 0))
               target (case position :prepared c :before-expected a :unrelated other)
               child (unique-child h target #{a b c other})
               stamp #(k/get store d/directory-key nil (assoc opts :with-revision? true))]
           (p/publish! h base b)
           (p/release! h ["a"])
           (k/dissoc store child opts)
           (is (k/exists? store (root h target) opts))
           (is (not (k/exists? store child opts)))
           (let [before (stamp)]
             (is (= ::p/version-gone (attempt #(p/publish! h b c))))
             (is (= ::p/version-gone (attempt #(p/with-checkpoint h target g/elements))))
             (is (= ::p/version-gone (attempt #(p/retain! h "extra" b))))
             (is (= ::p/version-gone (attempt #(p/release! h ["other"]))))
             (is (= ::p/version-gone (attempt #(add! h "attempt" b 9000))))
             (is (= ::p/version-gone (attempt #(mg/collect! h))))
             (is (= before (stamp))))
           (is (= b (p/checkpoint-id h)))
           (is (= (if (= position :unrelated) true ::p/version-gone)
                  (attempt #(p/includes-checkpoint? h c b))))
           (.close h)
           (is (= ::p/version-gone (attempt #(configure (mg/reopen! path epoch)))))))))))

(deftest incomplete-inclusion-is-not-divergence
  (trial
   (fn [h]
     (let [base (p/checkpoint-id h)
           a (add! h "a" base :a)
           b (add! h "b" base :b)
           absent (random-uuid)]
       (is (= ::p/version-gone (attempt #(p/includes-checkpoint? h a absent))))
       (is (= ::p/version-gone (attempt #(p/includes-checkpoint? h absent a))))
       (is (= ::p/version-gone (attempt #(p/includes-checkpoint? h absent absent))))
       (is (false? (p/includes-checkpoint? h a b)))))))

(deftest missing-layout-fence-blocks-writes-and-collection
  (doseq [marker [:crdt/branches (d/head-key {} :main)]]
    (trial
     (fn [{:keys [store path epoch] :as h}]
       (let [a (p/checkpoint-id h)
             b (add! h "b" a :one)
             stamp #(k/get store d/directory-key nil (assoc opts :with-revision? true))
             before (stamp)]
         (k/dissoc store marker opts)
         (is (= ::managed/invalid-layout (attempt #(p/publish! h a b))))
         (is (= ::managed/invalid-layout (attempt #(mg/collect! h))))
         (is (= before (stamp)))
         (.close h)
         (is (= ::managed/invalid-layout (attempt #(configure (mg/reopen! path epoch))))))))))

(deftest changed-authority-is-never-overwritten
  (doseq [phase [:before :during :missing]]
    (testing (name phase)
      (trial
       (fn [{:keys [store] :as h}]
         (let [slot d/directory-key
               id (p/checkpoint-id h)
               put @#'managed/store-authority!
               keypath [(:cell h) :schema 1]
               new-epoch (random-uuid)
               read-dir #(k/get store slot nil opts)
               intervene #(k/assoc store slot (assoc-in (read-dir) keypath new-epoch) opts)
               writes (atom 0)]
           (when (= phase :before) (intervene))
           (when (= phase :missing) (k/dissoc store slot opts))
           (let [result (with-redefs-fn
                          {#'managed/store-authority!
                           (fn [kv rev dir]
                             (swap! writes inc)
                             (when (= phase :during) (intervene))
                             (put kv rev dir))}
                          #(attempt (fn [] (p/retain! h "late" id))))]
             (is (= (if (= phase :during) :konserve/revision-mismatch ::managed/invalid-authority)
                    result))
             (is (= (if (= phase :during) 1 0) @writes))
             (if (= phase :missing)
               (is (nil? (read-dir)))
               (is (= new-epoch (get-in (read-dir) keypath))))
             (is (= ::managed/invalid-authority (attempt #(p/checkpoint-id h)))))))))))

(deftest private-world-contract
  (trial
   (fn [system]
     (let [a (p/checkpoint-id system)
           base (add! system "seed" a [0 "base"])]
       (p/publish! system a base)
       (p/release! system ["seed"])
       (compliance/test-checkpoint-contract
        system #(second (last (sort (g/elements %))))
        (fn [writer value] (swap! writer #(g/conj % [(count (g/elements %)) value]))))))))

(deftest installation-oracle
  (trial
   (fn [system]
     (let [a (p/checkpoint-id system)
           b (add! system "b" a :one)
           c (add! system "c" b :two)
           d (add! system "d" c :three)
           ids [a b c d]]
       (p/release! system ["d"])
       (doseq [[expected result] [[0 1] [0 2] [1 2] [1 2] [2 3] [2 2]]]
         (let [current (.indexOf ids (p/checkpoint-id system))
               held (contains? (p/root-names system) (["a" "b" "c" "d"] result))
               installed (model/install-held expected current result true held true)
               answer (attempt #(p/publish! system (ids expected) (ids result)))]
           (is (= (cond (not= current expected) ::p/stale-head
                        (not held) ::p/version-gone
                        :else (ids result)) answer))
           (is (= (ids installed) (p/checkpoint-id system)))))
       (is (= #{:one :two} (p/as-of system c)))
       (is (= #{b} (p/parent-ids system)))
       (is (= c (p/snapshot-id system)))
       (is (= ::p/version-gone (attempt #(p/retain! system "orphan" d))))
       (is (= ::p/version-gone (attempt #(p/with-checkpoint system d g/elements))))))))

(deftest preserve-private-reservation-and-monotonicity
  (trial
   (fn [s]
     (let [a (p/checkpoint-id s)
           b (add! s "b" a :one)
           empty-root (p/with-checkpoint s a :root)]
       (is (= ::p/incomplete
              (attempt #(p/write-at! s "bad" b
                                     (fn [w] (swap! w assoc :root empty-root :dirty? true))))))
       (is (= ::managed/busy
              (attempt #(p/write-at! s "active" b (fn [_] (p/release! s ["active"]))))))
       (is (= #{"b" "bad" "active"} (p/root-names s)))
       (is (= a (p/checkpoint-id s)))
       (is (= #{:one} (p/with-checkpoint s b g/elements)))))))

(deftest full-scan-visits-shared-history-once-per-publication
  (trial
   (fn [owner]
     (let [h (p/with-checkpoints owner {:exclusive? true :verification :full})
           a (p/checkpoint-id h)
           b (many! h "b" a (range 550))
           c (add! h "c" b 550)
           payload (set/union (tree h b) (tree h c))
           commits (atom [])
           visited (atom 0)
           read-commit @#'managed/read-commit!
           edges d/follow-addresses]
       (doseq [n (range 6)] (p/retain! h (str "hold" n) c))
       (with-redefs-fn
         {#'managed/read-commit! (fn [store id] (swap! commits conj id) (read-commit store id))
          #'d/follow-addresses (fn [node] (swap! visited inc) (edges node))}
         #(is (= c (p/publish! h a c))))
       (is (= {a 1 b 1 c 1} (frequencies @commits)))
       (is (= (count payload) @visited))))))

(deftest interrupted-sweep-drains-before-owner-reuse
  (trial
   (fn [h]
     (let [started (promise)
           completion (ca/promise-chan)]
       (with-redefs [kgc/sweep! (fn [& _] (deliver started (Thread/currentThread)) completion)]
         (let [sweep (future (try [(mg/collect! h) (Thread/interrupted)]
                                  (catch Throwable e e)))]
           (try
             (.interrupt ^Thread (deref started 5000 nil))
             (is (= ::running (deref sweep 100 ::running)))
             (is (= ::file/busy (attempt #(p/checkpoint-id h))))
             (is (= ::file/busy (attempt #(.close h))))
             (finally (ca/put! completion #{})))
           (is (= [#{} true] (deref sweep 5000 nil)))))
       (is (uuid? (p/checkpoint-id h)))))))

(deftest recover-staging-only-after-authenticating-the-directory
  (trial
   (fn [{:keys [path epoch] :as s}]
     (let [staging (io/file path "data" (str "00000000-0000-5000-8000-000000000000.ksv." (random-uuid) ".new"))]
       (.close s)
       (spit staging "interrupted")
       (is (= ::managed/invalid-authority (attempt #(mg/reopen! path (random-uuid)))))
       (is (.exists staging))
       (with-open [owner (mg/reopen! path epoch)]
         (is (not (.exists staging)))
         (is (uuid? (p/snapshot-id owner))))))))

(defn- verification-reads [op]
  (let [commits (atom 0)
        nodes (atom 0)
        read-commit @#'managed/read-commit!
        edges d/follow-addresses]
    (with-redefs-fn
      {#'managed/read-commit! (fn [store id] (swap! commits inc) (read-commit store id))
       #'d/follow-addresses (fn [node] (swap! nodes inc) (edges node))}
      (fn [] (let [result (op)] [result [@commits @nodes]])))))

(deftest full-scan-cost-for-single-leaf-versions
  ;; Count graph verification separately from metadata, writer I/O and GC.
  (trial
   (fn [owner]
     (loop [s (p/with-checkpoints owner {:exclusive? true :verification :full})
            n 0 tip (p/checkpoint-id s)]
       (when (< n 33)
         (let [[next-id write] (verification-reads #(add! s (str "next" n) tip n))]
           (when (#{1 8 32} n)
             (is (= [(+ 3 (* 2 n)) (inc (* 2 n))] write)))
           (let [counted (fn [op] (second (verification-reads op)))
                 name (str "extra" n)
                 publish (counted #(p/publish! s tip next-id))
                 retain (counted #(p/retain! s name next-id))
                 release (counted #(p/release! s [name (str "next" n)]))]
             (when (#{1 8 32} (inc n))
               (is (= [(+ 2 n) (inc n)] publish retain release))))
           (recur s (inc n) next-id)))))))

(deftest rejected-sweep-dispatch-cannot-outlive-exclusion
  ;; Rewriting the same value reuses its commit and payload keys. Either
  ;; delayed delete could make an acknowledged publication unreadable.
  (trial
   (fn [s]
     (let [base (p/checkpoint-id s)
           old (add! s "old" base :same)
           _ (p/release! s ["old"])
           _ (Thread/sleep 10)
           first-started (promise)
           first-done (promise)
           resume (promise)
           dispatches (atom 0)
           delete k/dissoc]
       (with-redefs [k/dissoc
                     (fn [store key opts]
                       (if (= 1 (swap! dispatches inc))
                         (ca/thread
                           (deliver first-started key)
                           @resume
                           (let [result (ca/<!! (delete store key opts))]
                             (deliver first-done true)
                             result))
                         (throw (RejectedExecutionException. "second dispatch rejected"))))]
         (let [sweep (future (try (mg/collect! s) (catch Throwable e (main/root-cause e))))]
           (try
             (is (uuid? (deref first-started 5000 nil)))
             (is (= ::running (deref sweep 150 ::running)))
             (is (= 1 @dispatches))
             (is (= ::file/busy (attempt #(p/checkpoint-id s))))
             (finally (deliver resume true)))
           (is (instance? RejectedExecutionException (deref sweep 5000 nil)))
           (is (realized? first-done))
           (is (= true (deref first-done 5000 false)))))
       (let [replacement (add! s "new" base :same)]
         (is (= old replacement (p/publish! s base replacement)))
         (is (= #{:same} (p/as-of s replacement))))))))

(deftest shared-prefix-and-aliases
  (trial
   (fn [s]
     (let [a (p/checkpoint-id s)
           b (add! s "b" a 1)
           c (add! s "c" b 2)
           d (add! s "d" b 3)]
       (p/retain! s "alias" c)
       (p/release! s ["b" "c"])
       (is (= {a 2 b 2 c 1 d 1} (:refs @(:verified s))))
       (p/release! s ["alias" "alias"])
       (is (= {a 2 b 1 d 1} (:refs @(:verified s))))
       (is (= ::p/version-gone (attempt #(p/retain! s "rescue" c))))
       (p/retain! s "review" b)
       (p/release! s ["d"])
       (is (= #{1} (p/as-of s b)))
       (p/release! s ["review"])
       (is (= {a 1} (:refs @(:verified s))))
       (is (= ::p/version-gone (attempt #(p/retain! s "lost" b))))
       (mg/collect! s)
       (is (not (k/exists? (:store s) b opts)))
       (is (= b (add! s "again" a 1)))
       (is (= #{1} (p/as-of s b)))))))

(deftest lost-directory-reply-requires-a-new-scan
  (trial
   (fn [s]
     (let [a (p/checkpoint-id s)
           b (add! s "b" a 1)
           put @#'managed/store-authority!]
       (with-redefs-fn
         {#'managed/store-authority!
          (fn [& args] (apply put args) (throw (ex-info "lost reply" {:type ::lost})))}
         #(is (= ::lost (attempt (fn [] (p/publish! s a b))))))
       (is (nil? (:revision @(:verified s))))
       (is (= b (p/checkpoint-id s)))
       (is (= [2 1] (second (verification-reads #(p/release! s ["b"])))))
       (is (= [0 0] (second (verification-reads #(p/retain! s "new" b)))))))))

(deftest different-directory-revision-discards-prior-claims
  (trial
   (fn [{:keys [store] :as s}]
     (let [a (p/checkpoint-id s)
           b (add! s "b" a 1)
           key d/directory-key]
       ;; Simulate an intervening revision, even without a hook for the directory.
       (k/assoc store key (update-in (k/get store key nil opts) [(:cell s) :roots] dissoc "b") opts)
       (is (= ::p/version-gone (attempt #(p/retain! s "rescue" b))))
       (is (= [1 0] (second (verification-reads #(p/retain! s "anchor" a)))))
       (is (= {a 2} (:refs @(:verified s))))))))

(deftest recheck-after-sweep-failure
  (trial
   (fn [s]
     (let [a (p/checkpoint-id s)
           b (add! s "b" a 1)]
       (with-redefs [kgc/sweep! (fn [& _] (throw (ex-info "sweep" {:type ::failed})))]
         (is (= ::failed (attempt #(mg/collect! s)))))
       (is (nil? (:revision @(:verified s))))
       (is (= [2 1] (second (verification-reads #(p/retain! s "alias" b)))))
       (is (= [0 0] (second (verification-reads #(p/release! s ["alias"])))))))))

(deftest retained-large-trees-share-verification
  (trial
   (fn [s]
     (let [base (p/checkpoint-id s)
           tip (many! s "bulk" base (range 10000))
           size (count (tree s tip))
           [next-id [records nodes]] (verification-reads #(add! s "next" tip 10000))]
       (is (= 1 records))
       (is (< 0 nodes (quot size 2)))
       (is (= [0 0] (second (verification-reads #(p/publish! s base next-id)))))
       (is (= 10001 (count (p/as-of s next-id))))))))

(deftest failed-observation-invalidates-evidence
  (trial
   (fn [s]
     (let [a (p/checkpoint-id s)
           b (add! s "b" a 1)
           address (root s b)
           read* k/get]
       ;; A disappearing key can be observed without a write hook firing.
       (with-redefs [k/get (fn [kv key & args]
                             (when-not (= key address) (apply read* kv key args)))]
         (is (= ::p/version-gone (attempt #(p/includes-checkpoint? s b a))))
         (is (= ::p/version-gone (attempt #(p/release! s ["b"])))))
       (is (= #{"b"} (p/root-names s)))
       (is (= [2 1] (second (verification-reads #(p/release! s ["b"])))))))))

(deftest invalidation-during-cold-rebuild-wins
  (trial
   (fn [s]
     (let [a (p/checkpoint-id s)
           put @#'managed/store-authority!]
       (mg/collect! s)
       ;; The next transition starts with an invalid index. A second
       ;; invalidation after CAS must prevent installing its draft.
       (with-redefs-fn
         {#'managed/store-authority!
          (fn [& args]
            (let [revision (apply put args)]
              (#'managed/invalidate! (:verified s))
              revision))}
         #(p/retain! s "first" a))
       (is (= #{"first"} (p/root-names s)))
       (is (nil? (:revision @(:verified s))))
       (is (= [1 0] (second (verification-reads #(p/retain! s "again" a)))))))))
