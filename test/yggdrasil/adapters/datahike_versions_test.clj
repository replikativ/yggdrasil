(ns yggdrasil.adapters.datahike-versions-test
  (:require [clojure.core.async :as async]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is]]
            [datahike.api :as d]
            [datahike.connections :as connections]
            [datahike.gc :as gc]
            [datahike.versioning :as dv]
            [geschichte.query :as query]
            [geschichte.repo :as repo]
            [yggdrasil.adapters.datahike :as dh]
            [yggdrasil.adapters.datahike.versions :as cp]
            [yggdrasil.adapters.geschichte :as gs]
            [yggdrasil.protocols :as p]
            [yggdrasil.versions :as v])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]
           [java.util.concurrent.locks ReentrantLock]))

(defn- failure [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e (:type (ex-data e)))))

(defn- with-db [f]
  (let [dir (.toFile (Files/createTempDirectory "ygg-versions" (make-array FileAttribute 0)))
        cfg {:store {:backend :file :path (str dir "/db") :id (random-uuid)}
             :schema-flexibility :read :keep-history? false}]
    (try
      (d/create-database cfg)
      (let [conn (d/connect cfg)]
        (try
          (if (ns-resolve 'datahike.api 'fast-forward!)
            (f conn (v/for-system (dh/create conn)))
            (is (= ::v/unsupported (failure #(v/for-system (dh/create conn))))
                "Datahike releases without the writer barrier must refuse"))
          (finally (d/release conn true))))
      (finally (run! io/delete-file (reverse (file-seq dir)))))))

(defn- numbers [db] (set (d/q '[:find [?n ...] :where [_ :n ?n]] db)))

(deftest exact-base-and-independent-roots
  (with-db
    (fn [conn store]
      (d/transact conn [{:n 0}])
      (let [base (v/head store)]
        (d/transact conn [{:n 1}])
        (let [current (v/head store)
              [version result] (v/write! store "source" base
                                         (fn [own]
                                           (dotimes [i 8] (d/transact! own [{:n (+ 10 i)}]))
                                           :done))
              expected (into #{0} (range 10 18))]
          (is (= :done result))
          (is (= expected (v/view store version numbers)))
          (is (= #{0 1} (v/view store current numbers)))
          (is (= current (v/head store)))
          (is (= [base :no-op] (v/write! store "unchanged" base (constantly :no-op))))
          (v/retain! store "target" version)
          (is (= #{"source" "target" "unchanged"} (v/root-names store)))
          (v/release! store ["source" "unchanged"])
          (let [collected (async/<!! (gc/gc-storage! @conn (java.util.Date. 0) {:min-age-ms 0}))]
            (when (instance? Throwable collected) (throw collected)))
          (is (= expected (v/view store version numbers)))
          (v/release! store ["target" "source"])
          (v/release! store ["target"])
          (is (= #{:db} (dv/branches conn))))))))

(deftest allocation-refusals-and-callback-failure
  (with-db
    (fn [conn store]
      (let [base (v/head store)
            called (atom 0)
            record! (fn [_] (swap! called inc))]
        (is (= ::v/version-gone (failure #(v/write! store "gone" (random-uuid) record!))))
        (is (= ::v/version-gone (failure #(v/view store :db record!))))
        (is (= ::v/invalid-root (failure #(v/retain! store "other/alias" base))))
        (is (empty? (v/root-names store)))
        (v/retain! store "kept" base)
        (is (= ::v/root-exists (failure #(v/write! store "kept" base record!))))
        (is (zero? @called))
        (is (= ::v/invalid-root (failure #(v/release! store ["kept" "other/alias"]))))
        (is (= #{"kept"} (v/root-names store)))
        (is (= ::failed
               (failure #(v/write! store "failed" base
                                   (fn [own]
                                     (d/transact! own [{:n 2}])
                                     (throw (ex-info "callback failed" {:type ::failed})))))))
        (is (= base (v/head store)))
        (is (= :yggdrasil.adapters.datahike.versions/callback-failed
               (failure #(v/write! store "nested" base
                                   (fn [_] (throw (ex-info "nested" {:type ::v/root-exists})))))))
        (is (contains? (v/root-names store) "nested"))
        (v/release! store ["failed" "kept" "nested"])
        (is (= #{:db} (dv/branches conn)))))))

(deftest roots-are-scoped-to-the-canonical-branch
  (with-db
    (fn [conn store]
      (let [base (v/head store)]
        (dv/branch! conn base :other/db)
        (dv/branch! conn base :foreign/shared)
        (let [other (d/connect (assoc (:config @conn) :branch :other/db))]
          (try
            (let [second-store (v/for-system (dh/create other))]
              (is (not= (v/store-key store) (v/store-key second-store)))
              (v/retain! store "shared" base)
              (v/retain! second-store "shared" base)
              (v/release! store ["shared"])
              (is (empty? (v/root-names store)))
              (is (= #{"shared"} (v/root-names second-store)))
              (v/release! second-store ["shared"])
              (is (= #{:db :other/db :foreign/shared} (dv/branches conn))))
            (finally (d/release other true))))
        (dv/delete-branch! conn :other/db)
        ;; Native deletion leaves a physical branch head until the next GC.
        (let [stale (d/connect (assoc (:config @conn) :branch :other/db))]
          (try (is (nil? (v/head (v/for-system (dh/create stale)))))
               (finally (d/release stale true))))))))

(deftest physical-geschichte-workspace
  (with-db
    (fn [conn store]
      (repo/init! conn)
      (repo/write! conn "a" (.getBytes "committed"))
      (repo/stage-all! conn)
      (repo/commit! conn {:message "first" :author "t"})
      (repo/write! conn "a" (.getBytes "staged"))
      (repo/stage! conn ["a"])
      (repo/write! conn "a" (.getBytes "dirty"))
      (let [workspace (v/for-system (gs/create conn))
            base (v/head workspace)
            index (query/stage @conn)
            read-file (fn [db] (String. ^bytes (repo/read (atom db) "a")))
            [child inherited] (v/write! workspace "experiment" base
                                        (fn [own]
                                          (let [before (read-file @own)]
                                            (repo/write! own "a" (.getBytes "private"))
                                            before)))]
        (is (= (v/store-key store) (v/store-key workspace)))
        (is (= "dirty" inherited (v/view workspace base read-file)))
        (is (= "private" (v/view workspace child read-file)))
        (is (= index (v/view workspace child query/stage)))
        (is (= base (v/head store)))
        (v/release! workspace ["experiment"])))))

(deftest transfer-while-gc-is-reading-the-original-branch
  (with-db
    (fn [conn store]
      (let [write (fn [root n] (first (v/write! store root (v/head store)
                                                (fn [own] (d/transact own [{:n n}]) nil))))
            keep-id (write "source" 1)
            gone-id (write "obsolete" 2)
            reached (promise)
            resume (promise)
            read-branch @#'gc/reachable-in-branch]
        (v/release! store ["obsolete"])
        ;; GC has captured the branch registry. Transfer while it is still
        ;; consulting that older set of names, before it sweeps.
        (with-redefs [gc/reachable-in-branch
                      (fn [& args]
                        (deliver reached true)
                        (deref resume 20000 nil)
                        (apply read-branch args))]
          (let [collection (future (async/<!! (gc/gc-storage! @conn (java.util.Date. 0)
                                                              {:min-age-ms 0})))]
            (try
              (is (true? (deref reached 20000 ::timeout)))
              (v/retain! store "destination" keep-id)
              (v/release! store ["source"])
              (finally (deliver resume true)))
            (let [result (deref collection 20000 ::timeout)]
              (is (not= ::timeout result))
              (when (instance? Throwable result) (throw result)))))
        (is (= #{"destination"} (v/root-names store)))
        (is (= #{1} (v/view store keep-id numbers)))
        (is (= ::v/version-gone (failure #(v/view store gone-id numbers))))
        (v/release! store ["destination"])))))

(deftest cold-reopen-retains-identity-and-can-release
  (with-db
    (fn [conn store]
      (let [[id] (v/write! store "retained" (v/head store)
                           (fn [own] (d/transact own [{:n 9}]) nil))]
        (binding [connections/*connections* (atom {})]
          (let [cold (d/connect (:config @conn))]
            (try
              (let [again (v/for-system (dh/create cold))]
                (is (not (identical? (:store @conn) (:store @cold))))
                (is (= (v/store-key store) (v/store-key again)))
                (is (= #{"retained"} (v/root-names again)))
                (is (= #{9} (v/view again id numbers)))
                (v/release! again ["retained"])
                (is (empty? (v/root-names again))))
              (finally (d/release cold true)))))))))

(deftest native-database-checkpoints
  (with-db
    (fn [conn _]
      (repo/init! conn)
      (let [sys (dh/create conn)
            db (p/with-checkpoints sys)
            gs-sys (gs/create conn)
            files (p/with-checkpoints gs-sys)
            logical (p/snapshot-id gs-sys)
            first-id (p/checkpoint-id db)]
        (is (= (type sys) (type db)))
        (is (= (type gs-sys) (type files)))
        (is (= (p/checkpoint-key db) (p/checkpoint-key files)))
        (is (= (str first-id) (p/snapshot-id db)))
        (repo/write! conn "dirty" (.getBytes "uncommitted" "UTF-8"))
        (is (= logical (p/snapshot-id files)))
        (is (not= first-id (p/checkpoint-id files)))
        (is (= (p/checkpoint-id files) (p/checkpoint-id db)))
        (is (= "uncommitted" (p/with-checkpoint files (p/checkpoint-id db)
                               #(String. ^bytes (repo/read (atom %) "dirty") "UTF-8"))))))))

(defn- queued? [^ReentrantLock lock thread]
  (let [until (+ (System/nanoTime) 5000000000)]
    (loop []
      (cond
        (.hasQueuedThread lock thread) true
        (> (System/nanoTime) until) false
        :else (do (Thread/sleep 1) (recur))))))

(deftest checkpoint-branches-share-one-registry-across-handles
  (with-db
    (fn [conn store]
      (let [base (v/head store)
            sid (second (v/store-key store))
            locks (var-get #'cp/registry-locks)]
        (dv/branch! conn base :other)
        (binding [connections/*connections* (atom {})]
          (let [cold (d/connect (assoc (:config @conn) :branch :other))
                other (p/with-checkpoints (gs/create cold))
                entered (promise) interrupted (promise) resume (promise)
                waiting (promise) dropping (promise) pinning (promise)]
            (try
              (is (not (identical? (:store @conn) (:store @cold))))
              (p/retain! other "old" base)
              ;; Pause a native create, then interrupt a waiting creator.
              ;; A drop from another canonical branch must still wait for
              ;; the first native call to return, even on its failure path.
              (with-redefs [dv/branch! (fn [& _]
                                         (deliver entered (Thread/currentThread))
                                         (try
                                           (deref resume 20000 nil)
                                           (catch InterruptedException _
                                             ;; Model a native call which keeps working after cancellation.
                                             (deliver interrupted true)
                                             (deref resume 20000 nil)))
                                         (throw (ex-info "Native failure" {:type ::native})))]
                (let [issuer (future (failure #(v/retain! store "failed" base)))]
                  (try
                    (let [native-thread (deref entered 5000 nil)
                          lock (first (get @locks sid))
                          creator (future
                                    (deliver waiting (Thread/currentThread))
                                    (try (p/retain! other "new" base)
                                         (catch InterruptedException _ :interrupted)))
                          waiting-thread (deref waiting 5000 nil)]
                      (is (queued? lock waiting-thread))
                      (.interrupt ^Thread waiting-thread)
                      (is (= :interrupted (deref creator 5000 ::timeout)))
                      (.interrupt ^Thread native-thread)
                      (is (true? (deref interrupted 5000 false)))
                      (let [dropper (future
                                      (deliver dropping (Thread/currentThread))
                                      (p/release! other ["old"]))
                            host (future
                                   (deliver pinning (Thread/currentThread))
                                   (cp/with-branch-registry! cold #(contains? (dv/branches cold) :other)))]
                        (is (queued? lock (deref dropping 5000 nil)))
                        (is (queued? lock (deref pinning 5000 nil)))
                        (is (= :other-store
                               (deref (future (#'cp/change-branches! (random-uuid) (constantly :other-store)))
                                      5000 ::timeout)))
                        (is (= #{"old"} (p/root-names other)))
                        (deliver resume true)
                        (is (= ::native (deref issuer 5000 ::timeout)))
                        (is (nil? (deref dropper 5000 ::timeout)))
                        (is (true? (deref host 5000 ::timeout)))))
                    (finally (deliver resume true)))))
              (is (nil? (get @locks sid)))
              (is (empty? (p/root-names other)))
              (is (= #{:db :other} (dv/branches conn)))
              (finally (d/release cold true)))))
        (dv/delete-branch! conn :other)))))

(deftest private-writers-run-outside-the-registry-lock
  (with-db
    (fn [conn store]
      (let [base (v/head store)
            started (promise) resume (promise)
            first-write (future (v/write! store "one" base
                                          (fn [writer]
                                            (deliver started true)
                                            (deref resume 20000 nil)
                                            (d/transact writer [{:n 1}]) :first)))]
        (try
          (is (true? (deref started 5000 false)))
          (let [second-write (future (v/write! store "two" base
                                               (fn [writer] (d/transact writer [{:n 2}]) :second)))]
            (is (= :second (second (deref second-write 5000 nil))))
            (is (= base (v/head store)))
            (deliver resume true)
            (let [[first-id result] (deref first-write 5000 nil)
                  [second-id] (deref second-write 5000 nil)]
              (is (= :first result))
              (is (= #{1} (v/view store first-id numbers)))
              (is (= #{2} (v/view store second-id numbers)))))
          (finally (deliver resume true)))
        (v/release! store ["one" "two"])
        (is (= #{:db} (dv/branches conn)))))))
