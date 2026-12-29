(ns yggdrasil.adapters.geschichte-test
  "Behaviour of the Geschichte adapter on the JVM.

   `Mergeable` is the reason this adapter moved into yggdrasil: while it lived
   in geschichte it implemented SystemIdentity/Snapshotable/Branchable/Graphable
   but NOT Mergeable, so a Geschichte-backed system had no `diff` at all and
   consumers fell back to a bare datom count of geschichte's INTERNAL
   commit/tree/blob schema."
  (:require [clojure.edn :as edn]
            [clojure.string :as str]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.versioning :as versioning]
            [datahike.index.audit :as audit]
            [geschichte.bytes :as gbytes]
            [geschichte.query :as query]
            [geschichte.repo :as repo]
            [geschichte.workspace :as workspace]
            [yggdrasil.adapters.geschichte :as gy]
            [yggdrasil.adapters.cleanup-test-support :as cleanup-test]
            [yggdrasil.adapters.datahike-cleanup :as cleanup-owner]
            [yggdrasil.convergent.overlay :as overlay]
            [yggdrasil.protocols :as p]
            [yggdrasil.types :as t]))

(defn- ->bytes [s] (gbytes/utf8 s))
(defn- text [bs] (when bs (gbytes/decode-utf8 bs)))

(defn- with-repo
  "Run `f` against a fresh initialized in-memory Geschichte repository."
  ([f] (with-repo {:backend :memory :id (random-uuid)} f))
  ([store f]
   (let [cfg {:store store
              :schema-flexibility :write
              :keep-history? true
              :commit-graph? true}]
     (d/create-database cfg)
     (let [conn (d/connect cfg)]
       (try
         (repo/init! conn)
         (f conn)
         (finally
           (d/release conn)
           (d/delete-database cfg)))))))

(defn- commit-file!
  "Write, stage and commit one path. Returns the commit id."
  [conn path content message]
  (repo/write! conn path (->bytes content))
  (repo/stage-all! conn)
  (:geschichte.commit/id (repo/commit! conn {:message message :author "test"})))

(defn- delete-file! [conn path message]
  (repo/remove! conn path)
  (repo/stage-all! conn)
  (:geschichte.commit/id (repo/commit! conn {:message message :author "test"})))

(defn- physical-view [conn]
  (let [db @conn]
    {:config (:config db) :head (p/snapshot-id (gy/create conn))
     :refs (query/refs db) :work (query/worktree db) :index (query/stage db)}))

(defn- physical-checkpoint [db]
  {:version 1 :kind :datahike :commit (d/commit-id db)
   :source {:store (get-in db [:config :store :id])
            :repository (:geschichte.repo/id (query/repository db))}})

(deftest historical-overlay-owns-one-private-workspace-and-leaves-parent-unchanged
  (with-repo
    (fn [conn]
      (let [a (commit-file! conn "state.txt" "A" "A")
            system (gy/create conn {:system-name "history"})]
        (repo/write! conn "state.txt" (->bytes "B"))
        (repo/stage! conn ["state.txt"])
        (repo/write! conn "state.txt" (->bytes "B2") {:mode 33261})
        (repo/write! conn "untracked.txt" (->bytes "untracked"))
        (let [ordinary (p/overlay system {})]
          (try
            (let [dirty (physical-view (gy/connection ordinary))]
              (is (= "B2" (text (repo/read (gy/connection ordinary) "state.txt"))))
              (is (= 33261 (get-in dirty [:work "state.txt" :mode])))
              (is (= 33188 (get-in dirty [:index "state.txt" :mode])))
              (is (contains? (:work dirty) "untracked.txt")))
            (commit-file! conn "state.txt" "C" "C")
            (repo/write! conn "staged-extra.txt" (->bytes "extra"))
            (repo/stage! conn ["staged-extra.txt"])
            (repo/write! conn "later-untracked.txt" (->bytes "later"))
            (let [before (physical-view conn)
                  branches (workspace/list conn)
                  historical (p/overlay system {:snapshot (str a) :mode :frozen})]
              (try
                (let [child (gy/connection historical)]
                  (is (true? (:snapshot-overlay (p/capabilities system))))
                  (is (not (identical? conn child)))
                  (is (= (inc (count branches)) (count (workspace/list conn))))
                  (is (= (str a) (p/base-ref historical)))
                  (is (= :frozen (:mode historical)))
                  (is (= #{"state.txt"} (set (keys (query/worktree @child)))))
                  (is (= #{"state.txt"} (set (keys (query/stage @child)))))
                  (is (= "A" (text (repo/read child "state.txt"))))
                  (is (= before (physical-view conn)))
                  (is (= "B2" (text (repo/read (gy/connection ordinary) "state.txt")))))
                (finally (p/discard! historical {})))
              (is (= branches (workspace/list conn)))
              (is (= before (physical-view conn))))
            (finally (p/discard! ordinary {}))))))))

(deftest historical-base-and-nested-overlays-retain-the-canonical-commit
  (with-repo
    (fn [conn]
      (let [a (commit-file! conn "base.txt" "A" "A")
            system (gy/create conn)]
        (commit-file! conn "parent.txt" "C" "parent C")
        (let [historical (p/overlay system {:snapshot a})
              child-system (overlay/overlay-system historical)
              child (gy/connection historical)]
          (try
            (commit-file! conn "later.txt" "D" "parent D")
            (is (= (str a) (p/base-ref historical)))
            (commit-file! child "child.txt" "child" "child work")
            (let [diff (p/diff child-system a (parse-uuid (p/snapshot-id child-system)))
                  nested (p/overlay child-system {:snapshot a :mode :frozen})]
              (try
                (is (= [{:status :added :path "child.txt"}] (:files diff)))
                (is (= (str a) (p/base-ref nested)))
                (is (= "A" (text (repo/read (gy/connection nested) "base.txt"))))
                (is (nil? (repo/read (gy/connection nested) "child.txt")))
                (is (= "child" (text (repo/read child "child.txt"))))
                (finally (p/discard! nested {}))))
            (p/merge-down! historical {})
            (is (= "child" (text (repo/read conn "child.txt"))))
            (is (= "C" (text (repo/read conn "parent.txt"))))
            (is (= "D" (text (repo/read conn "later.txt"))))
            (is (= (str a) (p/base-ref historical)))
            (finally (p/discard! historical {}))))))))

(deftest invalid-historical-request-refuses-before-physical-allocation
  (with-repo
    (fn [conn]
      (commit-file! conn "base.txt" "A" "A")
      (let [system (gy/create conn) calls (atom 0) original workspace/fork!]
        (with-redefs [workspace/fork! (fn [& args] (swap! calls inc) (apply original args))]
          (doseq [opts [{:snapshot nil} {:snapshot "unknown"}
                        {:snapshot (p/snapshot-id system) :mode :following}
                        {:snapshot (p/snapshot-id system) :mode nil}]]
            (is (thrown? clojure.lang.ExceptionInfo (p/overlay system opts))))
          (is (zero? @calls)))
        (is (empty? (workspace/list conn)))))))

(deftest historical-materialization-failure-cleans-acknowledged-owned-resources
  (with-repo
    (fn [conn]
      (let [a (commit-file! conn "state.txt" "A" "A")
            system (gy/create conn)
            before (physical-view conn)
            failure (ex-info "materialization failed" {})
            seen (atom nil)]
        (with-redefs [repo/reset! (fn [child commit opts]
                                    (reset! seen child)
                                    (is (not (identical? child conn)))
                                    (throw failure))]
          (let [result (try (p/overlay system {:snapshot a})
                            (catch Throwable error error))]
            (is (identical? failure result))))
        (is (some? @seen))
        (is (empty? (workspace/list conn)))
        (is (= before (physical-view conn)))))))

(deftest historical-failed-cleanup-retains-the-primary-error-and-exact-owner
  (with-repo
    (fn [conn]
      (let [a (commit-file! conn "state.txt" "A" "A")
            primary (ex-info "materialization refused" {})
            cleanup (ex-info "branch removal refused" {})
            system (gy/create conn)
            result (with-redefs [repo/reset! (fn [& _] (throw primary))
                                 versioning/delete-branch! (fn [& _] (throw cleanup))]
                     (try (p/overlay system {:snapshot a})
                          (catch Throwable error error)))
            owner (cleanup-test/owner-of result)
            resource (cleanup-test/state-of owner)]
        (is (identical? primary (ex-cause result)))
        (is (identical? cleanup (ex-cause (first (:cleanup-errors (ex-data result))))))
        (is (= :child-open (:stage resource)))
        (is (identical? conn (:cleanup-conn resource)))
        (is (some? (:child-conn resource)))
        (is (= #{(:branch resource)} (workspace/list conn)))
        ;; Explicit recovery of the exact retained resource after recording
        ;; uncertainty, not a fabricated successful constructor result.
        (cleanup-test/dispose-known! owner)
        (is (empty? (workspace/list conn)))))))

(deftest overlay-disposal-releases-creation-owned-connection-not-a-reseated-parent
  (with-repo
    (fn [conn]
      (commit-file! conn "state.txt" "A" "A")
      (let [system (gy/create conn)
            overlay (p/overlay system {})
            owned (gy/connection overlay)
            released (atom [])
            release d/release]
        (reset! (:local-writes overlay) system)
        (with-redefs [d/release (fn [c] (swap! released conj c) (release c))]
          (p/discard! overlay {}))
        (is (= 2 (count @released)))
        (is (identical? owned (first @released)))
        (is (identical? conn (second @released)) "Release only our canonical lease, not the caller's")
        (is (not (identical? conn (first @released))))
        (is (empty? (workspace/list conn)))
        (is (= "A" (text (repo/read conn "state.txt"))))))))

(deftest historical-lost-connect-ack-retains-branch-with-live-native-connection
  (with-repo
    (fn [conn]
      (let [a (commit-file! conn "state.txt" "A" "A")
            before (physical-view conn)
            connected (atom nil)
            connect d/connect
            failure (ex-info "connect reply lost" {})
            error (with-redefs [d/connect (fn [cfg & args]
                                            (let [child (apply connect cfg args)]
                                              (if (= :db (:branch cfg)) child
                                                  (do (reset! connected child) (throw failure)))))]
                    (try (p/overlay (gy/create conn) {:snapshot a})
                         (catch Throwable error error)))
            owner (cleanup-test/owner-of error)
            resource (cleanup-test/state-of owner)]
        (try
          (is (identical? failure (ex-cause error)))
          (is (= :branch-open (:stage resource)))
          (is (= :child-connect (:uncertain resource)))
          (is (nil? (:child-conn resource)) "Missing ACK is not proof native connect never ran")
          (is (= #{(:branch resource)} (workspace/list conn)))
          (is (= "A" (text (repo/read @connected "state.txt"))))
          (is (= before (physical-view conn)))
          (finally
            ;; Only this diagnostic observer has the exact lost-ACK connection.
            ;; Recover it explicitly after restoring the native functions.
            (cleanup-test/dispose-known! owner @connected)))))))

(deftest historical-constructor-release-failure-keeps-owned-branch-and-registry
  (with-repo
    (fn [conn]
      (let [a (commit-file! conn "state.txt" "A" "A")
            before (physical-view conn)
            connected (atom nil)
            release d/release
            primary (ex-info "reset failed" {})
            cleanup (ex-info "release failed" {})
            error (with-redefs [repo/reset! (fn [child & _]
                                              (reset! connected child)
                                              (throw primary))
                                d/release (fn [c]
                                            (if (identical? c @connected)
                                              (throw cleanup)
                                              (release c)))]
                    (try (p/overlay (gy/create conn) {:snapshot a})
                         (catch Throwable error error)))
            owner (cleanup-test/owner-of error)
            resource (cleanup-test/state-of owner)]
        (try
          (is (identical? primary (ex-cause error)))
          (is (= :child-open (:stage resource)))
          (is (identical? cleanup (ex-cause (first (:cleanup-errors (ex-data error))))))
          (is (identical? @connected (:child-conn resource)))
          (is (query/initialized? @@connected) "The refused release still has a live native DB")
          (is (= #{(:branch resource)} (workspace/list conn)))
          (is (= before (physical-view conn)))
          (finally
            (cleanup-test/dispose-known! owner)))))))

;; ============================================================
;; Branches and overlays (moved from geschichte.yggdrasil-test)
;; ============================================================

(deftest logical-branches-and-physical-overlays-remain-distinct
  (with-repo
    (fn [conn]
      (commit-file! conn "base.txt" "base\n" "base")
      (let [system (gy/create conn {:system-name "demo"})]
        (is (identical? conn (gy/connection system)))
        (is (= [(get-in @conn [:config :store :id]) :db]
               (gy/workspace-id system)))
        (is (= #{:main} (p/branches system)))
        (is (= :main (p/current-branch system)))
        (p/branch! system :feature)
        (is (= #{:main :feature} (p/branches system)))

        (let [observer (p/overlay system {})
              producer (p/overlay system {})
              local (overlay/overlay-system producer)]
          (is (identical? (:conn local) (gy/connection producer)))
          (is (not= (gy/workspace-id system)
                    (gy/workspace-id producer)))
          (is (= :frozen (:mode producer)))
          (is (= :main (p/current-branch local)))
          (repo/write! (:conn local) "published.txt" (->bytes "published\n"))
          (repo/stage-all! (:conn local))
          (p/commit! local "published")
          (let [published-id (p/snapshot-id local)
                parent (p/merge-down! producer {})]
            (p/discard! producer {})
            (is (= published-id (p/snapshot-id parent)))
            (is (= "published\n"
                   (text (repo/read-at conn
                                       (parse-uuid published-id)
                                       "published.txt"))))
            (p/advance! observer {})
            (is (= published-id
                   (p/snapshot-id (overlay/overlay-system observer))))
            (is (= "published\n"
                   (text (repo/read (:conn (overlay/overlay-system observer))
                                    "published.txt"))))
            (is (identical? parent (p/discard! observer {})))))))))

;; A parent that advanced after its overlay forked cannot take a fast-forward
;; publication. merge-down! used to fail there ("Publication is not a
;; fast-forward"), so a workspace fork was unmergeable once its parent moved.
(deftest merge-down-of-a-diverged-overlay-merges-three-way
  (with-repo
    (fn [conn]
      (commit-file! conn "base.txt" "base\n" "base")
      (let [system (gy/create conn {:system-name "demo"})
            producer (p/overlay system {})
            local (overlay/overlay-system producer)]
        (commit-file! conn "parent.txt" "parent\n" "parent advances")
        (repo/write! (:conn local) "fork.txt" (->bytes "fork\n"))
        (repo/stage-all! (:conn local))
        (p/commit! local "fork work")
        (let [fork-tip (parse-uuid (p/snapshot-id local))
              parent-tip (:geschichte.commit/id (repo/head-commit conn))
              parent (p/merge-down! producer {})
              head (repo/commit-by-id conn (parse-uuid (p/snapshot-id parent)))]
          (p/discard! producer {})
          (is (= #{fork-tip parent-tip}
                 (set (map :geschichte.commit/id (:geschichte.commit/parents head))))
              "a merge commit of both sides")
          (is (= "fork\n" (text (repo/read conn "fork.txt"))))
          (is (= "parent\n" (text (repo/read conn "parent.txt"))))
          (is (not-any? #(str/includes? % "ygg-merge-down") (keys (repo/refs conn)))
              "the temporary ref is gone"))))))

(deftest merge-down-of-a-conflicting-diverged-overlay-is-refused
  (with-repo
    (fn [conn]
      (commit-file! conn "shared.txt" "base\n" "base")
      (let [system (gy/create conn {:system-name "demo"})
            producer (p/overlay system {})
            local (overlay/overlay-system producer)]
        (commit-file! conn "shared.txt" "parent\n" "parent edits")
        (repo/write! (:conn local) "shared.txt" (->bytes "fork\n"))
        (repo/stage-all! (:conn local))
        (p/commit! local "fork edits")
        (let [before (:geschichte.commit/id (repo/head-commit conn))]
          (is (thrown-with-msg? clojure.lang.ExceptionInfo #"unresolved conflicts"
                                (p/merge-down! producer {})))
          (is (= before (:geschichte.commit/id (repo/head-commit conn))) "the parent is unchanged")
          (is (= "parent\n" (text (repo/read conn "shared.txt"))))
          (is (not-any? #(str/includes? % "ygg-merge-down") (keys (repo/refs conn)))))
        (p/discard! producer {})))))

(defn- log-messages [conn]
  (mapv :geschichte.commit/message (repo/log conn {:limit 100})))

(defn- files [conn]
  (into (sorted-map) (map (fn [path] [path (text (repo/read conn path))]))
        (keys (query/worktree @conn))))

(defn- logical-view
  "Everything a reader of the repository sees, without the physical commit."
  [conn]
  (let [db @conn]
    {:refs (query/refs db) :current (query/current-ref db) :work (query/worktree db)
     :index (query/stage db) :pending (:geschichte.repo/merge-parent (query/repository db))}))

(defn- with-overlay
  "Run `f` with a parent repository holding `base.txt`, its system, an open overlay and
   the overlay's connection."
  [f]
  (with-repo
    (fn [conn]
      (commit-file! conn "base.txt" "base\n" "base")
      (let [system (gy/create conn {:system-name "demo"})
            child  (p/overlay system {})]
        (try (f conn system child (gy/connection child))
             (finally (p/discard! child)))))))

;; `:force?` used to publish the overlay's tip as the parent's branch: every commit the
;; parent had made since the fork left the branch, and an overlay without commits moved
;; it back to the fork point.
(deftest a-forced-merge-down-keeps-the-parent-s-commits
  (with-overlay
    (fn [conn _ child fork]
      (commit-file! conn "parent.txt" "parent\n" "parent 1")
      (commit-file! conn "both.txt" "parent\n" "parent 2")
      (commit-file! fork "fork.txt" "fork\n" "fork 1")
      (commit-file! fork "both.txt" "fork\n" "fork 2")
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"unresolved conflicts"
                            (p/merge-down! child {})))
      (let [ours   (:geschichte.commit/id (repo/head-commit conn))
            theirs (:geschichte.commit/id (repo/head-commit fork))]
        (p/merge-down! child {:force? true :message "forced" :author "me"})
        (let [head (repo/commit-by-id conn (:geschichte.commit/id (repo/head-commit conn)))]
          (is (= #{ours theirs} (set (map :geschichte.commit/id (:geschichte.commit/parents head))))
              "a merge commit of both sides")
          (is (= ["forced" "me"] ((juxt :geschichte.commit/message :geschichte.commit/author) head))))
        (is (= #{"forced" "parent 1" "parent 2" "fork 1" "fork 2" "base"} (set (log-messages conn))))
        (is (= {"base.txt" "base\n" "parent.txt" "parent\n" "fork.txt" "fork\n" "both.txt" "fork\n"}
               (files conn))
            "only the conflicting path is the overlay's")
        (is (:clean? (repo/status conn)))
        (is (= #{"refs/heads/main"} (set (keys (repo/refs conn)))))))))

(deftest a-forced-merge-down-takes-the-overlay-s-side-of-every-kind-of-conflict
  (with-repo
    (fn [conn]
      (doseq [path ["edited" "deleted-in-fork" "deleted-in-parent" "untouched"]]
        (commit-file! conn path "one\ntwo\nthree\n" path))
      (let [child (p/overlay (gy/create conn {:system-name "demo"}) {})
            fork  (gy/connection child)]
        (commit-file! conn "edited" "one\nPARENT\nthree\n" "p edits")
        (commit-file! conn "deleted-in-fork" "one\ntwo\nPARENT\n" "p edits what the fork deletes")
        (delete-file! conn "deleted-in-parent" "p deletes")
        (commit-file! conn "added" "parent\n" "p adds")
        (commit-file! fork "edited" "one\nFORK\nthree\n" "f edits")
        (delete-file! fork "deleted-in-fork" "f deletes")
        (commit-file! fork "deleted-in-parent" "FORK\ntwo\nthree\n" "f edits what the parent deletes")
        (commit-file! fork "added" "fork\n" "f adds")
        (p/merge-down! child {:force? true})
        (p/discard! child)
        (is (= {"edited" "one\nFORK\nthree\n"
                "deleted-in-parent" "FORK\ntwo\nthree\n"
                "added" "fork\n"
                "untouched" "one\ntwo\nthree\n"}
               (files conn)))
        (is (every? (set (log-messages conn)) ["p edits" "p deletes" "p adds" "f edits" "f adds"]))))))

(deftest merging-down-nothing-changes-nothing
  (testing "the overlay has no commit the parent's branch lacks, forced or not"
    (doseq [opts [{} {:force? true}]]
      (with-overlay
        (fn [conn _ child _]
          (testing "the parent has not moved"
            (let [before (d/commit-id @conn)]
              (p/merge-down! child opts)
              (is (= before (d/commit-id @conn)) (str opts " writes nothing"))))
          (commit-file! conn "parent.txt" "parent\n" "parent")
          (let [before (d/commit-id @conn) view (logical-view conn)]
            (p/merge-down! child opts)
            (is (= view (logical-view conn)) (str opts))
            (is (= before (d/commit-id @conn)) (str opts " writes nothing")))))))
  (testing "an overlay already merged"
    (with-overlay
      (fn [conn _ child fork]
        (commit-file! conn "parent.txt" "parent\n" "parent")
        (commit-file! fork "fork.txt" "fork\n" "fork")
        (p/merge-down! child)
        (commit-file! conn "later.txt" "later\n" "later")
        (let [view (logical-view conn)]
          (p/merge-down! child {:force? true})
          (p/merge-down! child {})
          (is (= view (logical-view conn))))))))

(deftest merging-down-an-older-commit-does-not-rewind-the-parent
  (testing "`:commit` names what to merge; one the parent already has is nothing to merge"
    (with-overlay
      (fn [conn _ child fork]
        (let [first-id (commit-file! fork "one.txt" "1\n" "one")]
          (commit-file! fork "two.txt" "2\n" "two")
          (p/merge-down! child {:commit first-id})
          (is (= ["one" "base"] (log-messages conn)) "only up to the named commit")
          (p/merge-down! child)
          (is (= ["two" "one" "base"] (log-messages conn)))
          (doseq [opts [{:commit first-id} {:commit first-id :force? true}]]
            (p/merge-down! child opts)
            (is (= ["two" "one" "base"] (log-messages conn)) (str opts))))))))

(deftest unrelated-histories-are-refused-also-when-forced
  (with-repo
    (fn [conn]
      (let [child (p/overlay (gy/create conn {:system-name "demo"}) {})
            fork  (gy/connection child)]
        (commit-file! conn "parent.txt" "parent\n" "parent root")
        (commit-file! fork "fork.txt" "fork\n" "fork root")
        (doseq [opts [{} {:force? true}]]
          (let [view (logical-view conn)]
            (is (thrown-with-msg? clojure.lang.ExceptionInfo #"no common ancestor"
                                  (p/merge-down! child opts)))
            (is (= view (logical-view conn)) (str opts))))
        (p/discard! child)))))

;; A merge takes commits. Files the overlay had not committed were left out without a word,
;; and lost with the overlay when the caller discarded it after the merge.
(defn- unstage! [conn path]
  (repo/restore-paths! conn [path] {:source :empty :staged? true :worktree? false}))

(defn- commit-only!
  "Commit `path` alone; other changes stay as they are."
  [conn path content]
  (repo/write! conn path (->bytes content))
  (repo/stage! conn [path])
  (repo/commit! conn {:message path :author "test"}))

(defn- is-refused
  "Merging `child` down is refused for `paths` and writes nothing to the parent."
  [conn child opts paths label]
  (let [view (logical-view conn) commit (d/commit-id @conn)
        error (try (p/merge-down! child opts) nil (catch Exception e (ex-data e)))]
    (is (= {:type :geschichte/uncommitted-changes :paths paths} (select-keys error [:type :paths]))
        label)
    (is (= view (logical-view conn)) label)
    (is (= commit (d/commit-id @conn)) label)))

(def ^:private uncommitted-changes
  "Changes to a workspace holding `base.txt`: `[label change! path]`."
  [["added" #(repo/write! % "new.txt" (->bytes "new\n")) "new.txt"]
   ["added and staged" #(do (repo/write! % "new.txt" (->bytes "new\n")) (repo/stage-all! %)) "new.txt"]
   ["changed" #(repo/write! % "base.txt" (->bytes "changed\n")) "base.txt"]
   ["changed and staged" #(do (repo/write! % "base.txt" (->bytes "changed\n")) (repo/stage-all! %)) "base.txt"]
   ["changed again after staging" #(do (repo/write! % "base.txt" (->bytes "staged\n"))
                                       (repo/stage-all! %)
                                       (repo/write! % "base.txt" (->bytes "base\n"))) "base.txt"]
   ["mode changed" #(repo/write! % "base.txt" (->bytes "base\n") {:mode 33261}) "base.txt"]
   ["deleted" #(repo/remove! % "base.txt") "base.txt"]
   ["deleted and staged" #(do (repo/remove! % "base.txt") (repo/stage-all! %)) "base.txt"]
   ["deleted from the index only" #(unstage! % "base.txt") "base.txt"]])

(deftest an-overlay-with-uncommitted-files-is-not-merged-down
  (doseq [[label change! path] uncommitted-changes
          [state prepare!] {"without commits" (fn [_ _])
                            "fast-forward"    (fn [_ fork] (commit-file! fork "fork.txt" "fork\n" "fork"))
                            "diverged"        (fn [conn fork]
                                                (commit-file! conn "parent.txt" "parent\n" "parent")
                                                (commit-file! fork "fork.txt" "fork\n" "fork"))}]
    (testing (str label ", " state)
      (with-overlay
        (fn [conn _ child fork]
          (prepare! conn fork)
          (change! fork)
          (let [work (logical-view fork)
                tip  (:geschichte.commit/id (repo/head-commit fork))]
            (doseq [opts [nil {} {:force? true} {:commit tip} {:ref "main"}]]
              (is-refused conn child opts [path] (str opts)))
            (is (= work (logical-view fork)) "the overlay is as it was"))
          (testing "committed, it merges"
            (repo/stage-all! fork)
            (when (seq (:staged (repo/status fork)))
              (repo/commit! fork {:message "the rest" :author "test"}))
            (p/merge-down! child {})
            (is (= (merge (files fork) (when (= state "diverged") {"parent.txt" "parent\n"}))
                   (files conn)))
            (is (:clean? (repo/status conn)))))))))

(deftest an-overlay-reset-after-a-refusal-merges-its-commits
  (with-overlay
    (fn [conn _ child fork]
      (commit-file! fork "fork.txt" "fork\n" "fork")
      (repo/write! fork "fork.txt" (->bytes "later\n"))
      (is-refused conn child {} ["fork.txt"] "changed after the commit")
      (repo/reset! fork (repo/head-commit fork) {:mode :hard})
      (p/merge-down! child {})
      (is (= {"base.txt" "base\n" "fork.txt" "fork\n"} (files conn))))))

(deftest discarding-an-overlay-still-drops-uncommitted-files
  (with-overlay
    (fn [conn _ child fork]
      (repo/write! fork "new.txt" (->bytes "new\n"))
      (let [view (logical-view conn)]
        (p/discard! child)
        (is (= view (logical-view conn)))))))

(deftest ignored-files-do-not-refuse-a-merge-down
  (with-repo
    (fn [conn]
      (commit-file! conn "build/kept.txt" "kept\n" "tracked before it was ignored")
      (commit-file! conn ".gitignore" "build/\n" "ignore")
      (let [child (p/overlay (gy/create conn) {})
            fork  (gy/connection child)]
        (commit-only! fork "fork.txt" "fork\n")
        (repo/write! fork "build/out.txt" (->bytes "out\n"))
        (testing "a tracked file counts although a rule matches it"
          (repo/write! fork "build/kept.txt" (->bytes "changed\n"))
          (is-refused conn child {} ["build/kept.txt"] "tracked")
          (repo/reset! fork (repo/head-commit fork) {:mode :hard}))
        (is (= ["build/out.txt"] (:untracked (repo/status fork))))
        (p/merge-down! child {})
        (is (= "fork\n" (get (files conn) "fork.txt")))
        (p/discard! child)))))

;; An overlay starts with the uncommitted files of the workspace it was taken from.
(defn- with-dirty-parent
  "Run `f` with a repository that has uncommitted changes of several kinds, an overlay
   made by `overlay!` from its system and connection, and the overlay's connection."
  [overlay! f]
  (with-repo
    (fn [conn]
      (doseq [path ["changed" "deleted" "staged" "staged-twice"]]
        (commit-file! conn path "base\n" path))
      (doseq [path ["staged" "staged-twice"]]
        (repo/write! conn path (->bytes "dirty\n")))
      (repo/stage! conn ["staged" "staged-twice"])
      (doseq [path ["staged-twice" "changed" "untracked"]]
        (repo/write! conn path (->bytes "dirty again\n")))
      (repo/remove! conn "deleted")
      (let [child (overlay! (gy/create conn) conn)]
        (try (f conn child (gy/connection child))
             (finally (p/discard! child)))))))

(def ^:private overlay-with-the-files
  {"live" (fn [system _] (p/overlay system {}))
   "checkpoint" (fn [system conn] (p/overlay-at-checkpoint system (physical-checkpoint @conn)))})

(deftest uncommitted-files-an-overlay-only-inherited-do-not-refuse-its-merge
  (doseq [[label overlay!] overlay-with-the-files
          commit? [false true]]
    (testing (str label (when commit? ", with a commit of its own"))
      (with-dirty-parent overlay!
        (fn [conn child fork]
          (is (= {:staged ["staged" "staged-twice"] :unstaged ["changed" "deleted" "staged-twice"]
                  :untracked ["untracked"]}
                 (select-keys (repo/status fork) [:staged :unstaged :untracked])))
          ;; the commit takes what was staged with it, as in Git
          (when commit? (commit-only! fork "fork.txt" "fork\n"))
          (let [view (logical-view conn)]
            (is (thrown-with-msg? clojure.lang.ExceptionInfo #"dirty parent" (p/merge-down! child {}))
                "the parent's own files still refuse it")
            (is (= view (logical-view conn))))
          (repo/stage-all! conn)
          (repo/commit! conn {:message "the parent commits its files" :author "test"})
          (let [before (files conn)]
            (p/merge-down! child {:force? true})
            (is (= (cond-> before commit? (assoc "fork.txt" "fork\n" "staged-twice" "dirty\n"))
                   (files conn)))
            (is (:clean? (repo/status conn)))))))))

(deftest inherited-files-changed-in-the-overlay-refuse-its-merge
  (doseq [[label overlay!] overlay-with-the-files
          [change path change!]
          [["edited" "untracked" #(repo/write! % "untracked" (->bytes "overlay\n"))]
           ["edited" "changed" #(repo/write! % "changed" (->bytes "overlay\n"))]
           ["edited" "staged" #(repo/write! % "staged" (->bytes "overlay\n"))]
           ["staged" "untracked" #(repo/stage! % ["untracked"])]
           ["staged" "deleted" #(repo/stage! % ["deleted"])]
           ["written anew" "deleted" #(repo/write! % "deleted" (->bytes "overlay\n"))]
           ["removed" "changed" #(repo/remove! % "changed")]
           ["committed, then taken out of the index" "untracked"
            #(do (repo/stage! % ["untracked"])
                 (repo/commit! % {:message "untracked" :author "test"})
                 (unstage! % "untracked"))]]]
    (testing (str label ": " path " " change)
      (with-dirty-parent overlay!
        (fn [conn child fork]
          (change! fork)
          (repo/reset! conn (repo/head-commit conn) {:mode :hard})
          (repo/remove! conn "untracked")
          (doseq [opts [{} {:force? true}]]
            (is-refused conn child opts [path] (str opts))))))))

(deftest a-historical-overlay-with-uncommitted-files-is-not-merged-down
  (with-repo
    (fn [conn]
      (let [first-id (commit-file! conn "base.txt" "base\n" "base")]
        (commit-file! conn "later.txt" "later\n" "later")
        (let [child (p/overlay-at (gy/create conn) (str first-id))
              fork  (gy/connection child)]
          (p/merge-down! child {})
          (repo/write! fork "new.txt" (->bytes "new\n"))
          (is-refused conn child {} ["new.txt"] "historical")
          (repo/stage-all! fork)
          (repo/commit! fork {:message "new" :author "test"})
          (p/merge-down! child {})
          (is (= {"base.txt" "base\n" "later.txt" "later\n" "new.txt" "new\n"} (files conn)))
          (p/discard! child))))))

;; `merge-down!` publishes the ref the overlay is on and then reset the parent's CURRENT
;; ref to it, whichever that was: main took over feature's history and lost its own.
(defn- with-overlay-on-feature
  "Like `with-overlay`: the parent stays on main, which has a commit of its own, and the
   overlay is on `feature`, which has one more than the parent's."
  [f]
  (with-repo
    (fn [conn]
      (repo/create-ref! conn "refs/heads/feature"
                        (repo/commit-by-id conn (commit-file! conn "base.txt" "base\n" "base")))
      (let [child (p/overlay (gy/create conn {:system-name "demo"}) {})
            fork  (gy/connection child)]
        (repo/checkout! fork "feature")
        (commit-file! conn "main.txt" "main\n" "main")
        (commit-file! fork "feature.txt" "feature\n" "feature")
        (try (f conn child fork)
             (finally (p/discard! child)))))))

(deftest merging-down-another-ref-leaves-the-parent-s-current-one-alone
  (doseq [opts [{} {:force? true} {:ref "refs/heads/feature"} {:ref "feature"}]]
    (with-overlay-on-feature
      (fn [conn child fork]
        (when (:ref opts) (repo/checkout! fork "main"))
        (let [before (logical-view conn)
              tip    (get (repo/refs fork) "refs/heads/feature")]
          (p/merge-down! child opts)
          (is (= (assoc-in before [:refs "refs/heads/feature"] tip) (logical-view conn))
              (str opts ": only feature moved"))
          (is (= ["main" "base"] (log-messages conn)) (str opts))
          (repo/checkout! conn "feature")
          (is (= ["feature" "base"] (log-messages conn)) (str opts))
          (is (= {"base.txt" "base\n" "feature.txt" "feature\n"} (files conn)) (str opts)))))))

(deftest a-diverged-ref-the-parent-is-not-on-is-refused
  (testing "a three-way merge happens in the worktree of the ref it merges into"
    (with-overlay-on-feature
      (fn [conn child _]
        (repo/checkout! conn "feature")
        (commit-file! conn "parent.txt" "parent\n" "feature in the parent")
        (repo/checkout! conn "main")
        (doseq [opts [{} {:force? true}]]
          (let [before (logical-view conn)
                error  (try (p/merge-down! child opts) nil (catch Exception e e))]
            (is (= {:type :geschichte/diverged-ref
                    :ref "refs/heads/feature" :parent-ref "refs/heads/main"}
                   (select-keys (ex-data error) [:type :ref :parent-ref]))
                (str opts))
            (is (= before (logical-view conn)) (str opts))))
        (repo/checkout! conn "feature")
        (p/merge-down! child {})
        (is (= #{"base" "feature" "feature in the parent" "Merge workspace :feature"}
               (set (log-messages conn)))
            "checked out, it merges")
        (is (= {"base.txt" "base\n" "feature.txt" "feature\n" "parent.txt" "parent\n"}
               (files conn)))))))

(defn- failing-before [_] (fn [& _] (throw (ex-info "boom" {}))))
(defn- failing-after [f] (fn [& args] (apply f args) (throw (ex-info "boom" {}))))

(def ^:private merge-failures
  "Ways a merge fails half way: `[label vars opts]`."
  [["before the merge is prepared"  {#'repo/prepare-merge! failing-before} {}]
   ["the preparation lands unacknowledged" {#'repo/prepare-merge! failing-after} {}]
   ["the commit fails"              {#'repo/commit! failing-before} {}]
   ["the commit refuses its message" {} {:message ""}]])

(defn- fails-with [vars f]
  (try (with-redefs-fn (into {} (map (fn [[v wrap]] [v (wrap @v)])) vars) f)
       nil
       (catch Exception e (ex-message e))))

(deftest a-merge-down-that-fails-leaves-nothing-behind
  (doseq [[label vars opts] (conj merge-failures
                                  ["the history lands unacknowledged"
                                   {#'workspace/publish! failing-after} {}])
          force? [false true]]
    (with-overlay
      (fn [conn _ child fork]
        (commit-file! conn "base.txt" "parent\n" "parent edits")
        (commit-file! conn "gone.txt" "gone\n" "parent adds")
        (commit-file! fork (if force? "base.txt" "fork.txt") "fork\n" "fork edits")
        (let [before (logical-view conn)
              label  (str label ", force? " force?)]
          (is (contains? #{"boom" "Commit message must not be blank"}
                         (fails-with vars #(p/merge-down! child (assoc opts :force? force?))))
              label)
          (is (= before (logical-view conn)) label)
          (is (:clean? (repo/status conn)) label)
          (p/merge-down! child {:force? force?})
          (is (= #{"base" "parent edits" "parent adds" "fork edits" "Merge workspace :main"}
                 (set (log-messages conn)))
              (str label ": the next merge-down! succeeds"))
          (is (= #{"refs/heads/main"} (set (keys (repo/refs conn)))) label))))))

(deftest a-branch-merge-that-fails-leaves-nothing-behind
  (doseq [[label vars opts] merge-failures]
    (with-repo
      (fn [conn]
        (repo/create-ref! conn "refs/heads/side"
                          (repo/commit-by-id conn (commit-file! conn "base.txt" "base\n" "base")))
        (let [system (gy/create conn)]
          (commit-file! conn "main.txt" "main\n" "main")
          (repo/checkout! conn "side")
          (commit-file! conn "side.txt" "side\n" "side")
          (repo/checkout! conn "main")
          (let [before (logical-view conn)]
            (is (some? (fails-with vars #(p/merge! system :side opts))) label)
            (is (= before (logical-view conn)) label)
            (p/merge! system :side)
            (is (= #{"base" "main" "side" "Merge side"} (set (log-messages conn))) label)))))))

(deftest a-merge-that-landed-is-not-undone
  (testing "the merge commit is written, its acknowledgement is lost"
    (with-overlay
      (fn [conn _ child fork]
        (commit-file! conn "parent.txt" "parent\n" "parent")
        (commit-file! fork "fork.txt" "fork\n" "fork")
        (is (= "boom" (fails-with {#'repo/commit! failing-after} #(p/merge-down! child {}))))
        (is (= #{"base" "parent" "fork" "Merge workspace :main"} (set (log-messages conn))))
        (is (:clean? (repo/status conn)))
        (is (= #{"refs/heads/main"} (set (keys (repo/refs conn)))))
        (let [view (logical-view conn)]
          (p/merge-down! child {})
          (is (= view (logical-view conn)) "and is not made twice"))))))

(deftest an-unrelated-pending-merge-survives-a-failed-one
  (testing "a merge someone else prepared in the parent is not ours to undo"
    (with-overlay
      (fn [conn system child fork]
        (repo/create-ref! conn "refs/heads/side" (repo/head-commit conn))
        (commit-file! conn "main.txt" "main\n" "main")
        (commit-file! fork "fork.txt" "fork\n" "fork")
        (let [side (get (repo/refs conn) "refs/heads/side")
              tree (repo/tree-at conn (repo/head-commit conn))]
          (repo/prepare-merge! conn {:clean? true :conflicts {} :tree (assoc tree "x" (get tree "main.txt"))
                                     :ours (:geschichte.commit/id (repo/head-commit conn)) :theirs side})
          (let [before (logical-view conn)]
            (is (thrown-with-msg? clojure.lang.ExceptionInfo #"dirty parent" (p/merge-down! child {})))
            (is (thrown-with-msg? clojure.lang.ExceptionInfo #"clean worktree"
                                  (do (workspace/publish! conn fork {:ref "refs/heads/tmp" :create? true
                                                                     :commit (repo/head-commit fork)})
                                      (p/merge! system :tmp))))
            (is (= before (update (logical-view conn) :refs dissoc "refs/heads/tmp")))))))))

;; ============================================================
;; Snapshotable / Graphable
;; ============================================================

(deftest parent-ids-reports-the-tip-s-actual-parents
  ;; `repo/head-commit` pulls the REF TARGET, whose pull pattern carries only
  ;; :db/id, :geschichte.commit/id and :geschichte.commit/snapshot — no
  ;; :geschichte.commit/parents. Reading parents straight off it silently
  ;; answers #{} for every repository, so the tip must be re-resolved.
  (with-repo
    (fn [conn]
      (let [first-id (commit-file! conn "a.txt" "one\n" "one")
            _ (commit-file! conn "a.txt" "two\n" "two")
            system (gy/create conn {})]
        (testing "the trap itself: the ref-target pull carries no parents"
          (let [tip (repo/head-commit conn)]
            (is (empty? (:geschichte.commit/parents tip)))
            (is (seq (:geschichte.commit/parents
                      (repo/commit-by-id conn (:geschichte.commit/id tip))))
                "…while the same commit, re-resolved, does")))
        (is (= #{(str first-id)} (p/parent-ids system)))))))

(deftest common-ancestor-finds-the-merge-base
  (with-repo
    (fn [conn]
      (let [base (commit-file! conn "base.txt" "base\n" "base")
            system (gy/create conn {})]
        (p/branch! system :feature)
        (commit-file! conn "main.txt" "main\n" "main work")
        (p/checkout system :feature)
        (commit-file! conn "feature.txt" "feature\n" "feature work")
        (is (= (str base) (p/common-ancestor system :main :feature)))))))

;; ============================================================
;; Mergeable / diff
;; ============================================================

(defn- diverged
  "base.txt on both sides; main adds main.txt, feature edits base.txt, adds
   feature.txt and deletes gone.txt. Returns the system on branch :main."
  [conn]
  (commit-file! conn "base.txt" "base\n" "base")
  (commit-file! conn "gone.txt" "gone\n" "gone")
  (let [system (gy/create conn {:system-name "demo"})]
    (p/branch! system :feature)
    (commit-file! conn "main.txt" "main\n" "main work")
    (p/checkout system :feature)
    (commit-file! conn "base.txt" "base\nextra\n" "feature edits base")
    (commit-file! conn "feature.txt" "feature\n" "feature work")
    (delete-file! conn "gone.txt" "feature deletes gone")
    (p/checkout system :main)
    system))

(deftest diff-reports-a-file-change-set-and-a-patch
  (with-repo
    (fn [conn]
      (let [system (diverged conn)
            result (p/diff system :main :feature)]
        (testing "it is a GeschichteDiff, not a datom diff of the internal schema"
          (is (instance? yggdrasil.types.GeschichteDiff result)))

        (testing "files carries GitDiff's shape, so consumers need no special case"
          (is (= #{{:status :modified :path "base.txt"}
                   {:status :added :path "feature.txt"}
                   {:status :deleted :path "gone.txt"}
                   {:status :deleted :path "main.txt"}}
                 (set (:files result)))))

        (testing "the patch is a real unified diff of file CONTENT"
          (is (str/includes? (:patch result) "+++ b/base.txt"))
          (is (str/includes? (:patch result) "+extra"))
          (is (str/includes? (:patch result) "+feature")))

        (testing "stat and summary agree with the change set"
          (is (str/includes? (:stat result) "4 files changed"))
          (is (= 4 (:files-changed (:summary result))))
          (is (pos? (:insertions (:summary result))))
          (is (pos? (:deletions (:summary result)))))

        (testing "snapshots are the resolved commit ids, not the branch keywords"
          (is (= (p/snapshot-id system) (:snapshot-a result)))
          (is (some? (parse-uuid (:snapshot-b result)))))))))

(deftest diff-can-skip-patch-rendering
  ;; The change set is a pure comparison of two path maps; only the patch reads
  ;; blobs. A caller listing changes should not pay for content.
  (with-repo
    (fn [conn]
      (let [system (diverged conn)
            result (p/diff system :main :feature {:patch? false})]
        (is (= 4 (count (:files result))))
        (is (= "" (:patch result)))
        (is (= "" (:stat result)))))))

(deftest diff-summarizes-binary-content-instead-of-rendering-it
  (with-repo
    (fn [conn]
      (commit-file! conn "keep.txt" "keep\n" "base")
      (let [system (gy/create conn {})]
        (p/branch! system :feature)
        (p/checkout system :feature)
        (repo/write! conn "blob.bin" (byte-array [0 1 2 0 3]))
        (repo/stage-all! conn)
        (repo/commit! conn {:message "binary" :author "test"})
        (p/checkout system :main)
        (let [result (p/diff system :main :feature)]
          (is (= [{:status :added :path "blob.bin"}] (:files result)))
          (is (str/includes? (:patch result) "Binary files differ")))))))

(deftest diff-of-an-unknown-snapshot-is-a-diff-error
  (with-repo
    (fn [conn]
      (commit-file! conn "a.txt" "a\n" "a")
      (let [system (gy/create conn {})
            result (p/diff system :main :nope)]
        (is (instance? yggdrasil.types.DiffError result))
        (is (str/includes? (:error result) "Unknown"))))))

;; ============================================================
;; Mergeable / conflicts + merge!
;; ============================================================

(deftest conflicts-are-empty-for-disjoint-changes
  (with-repo
    (fn [conn]
      (let [system (diverged conn)]
        (is (= [] (p/conflicts system :main :feature)))))))

(deftest conflicts-report-the-path-both-sides-changed-differently
  (with-repo
    (fn [conn]
      (commit-file! conn "shared.txt" "base\n" "base")
      (let [system (gy/create conn {})]
        (p/branch! system :feature)
        (commit-file! conn "shared.txt" "main version\n" "main edit")
        (p/checkout system :feature)
        (commit-file! conn "shared.txt" "feature version\n" "feature edit")
        (p/checkout system :main)
        (let [conflicts (p/conflicts system :main :feature)]
          (is (= 1 (count conflicts)))
          (is (instance? yggdrasil.types.Conflict (first conflicts)))
          (is (= "shared.txt" (:path (first conflicts))))
          (is (not= (:ours (first conflicts)) (:theirs (first conflicts)))))))))

(deftest merge-brings-the-source-branch-s-files-onto-the-target
  (with-repo
    (fn [conn]
      (let [system (diverged conn)
            before (p/snapshot-id system)]
        (p/merge! system :feature)
        (is (not= before (p/snapshot-id system)) "a merge commit was made")
        (let [tree (repo/tree conn :head)]
          (testing "additions and edits from both sides are present"
            (is (contains? tree "main.txt"))
            (is (contains? tree "feature.txt"))
            (is (= "base\nextra\n" (text (repo/read conn "base.txt")))))
          (testing "and the source branch's deletion propagated"
            (is (not (contains? tree "gone.txt")))))
        (testing "the merge commit records both parents"
          (is (= 2 (count (p/parent-ids system)))))))))

(deftest merge-refuses-a-conflicting-source
  (with-repo
    (fn [conn]
      (commit-file! conn "shared.txt" "base\n" "base")
      (let [system (gy/create conn {})]
        (p/branch! system :feature)
        (commit-file! conn "shared.txt" "main version\n" "main edit")
        (p/checkout system :feature)
        (commit-file! conn "shared.txt" "feature version\n" "feature edit")
        (p/checkout system :main)
        (let [before (p/snapshot-id system)
              thrown (try (p/merge! system :feature)
                          nil
                          (catch clojure.lang.ExceptionInfo e e))]
          (is (some? thrown) "a conflicting merge must not silently no-op")
          (is (= :geschichte/merge-conflict (:type (ex-data thrown))))
          (is (seq (:conflicts (ex-data thrown))))
          (testing "and the repository is untouched by the refusal"
            (is (= before (p/snapshot-id system)))
            (is (= "main version\n" (text (repo/read conn "shared.txt"))))))))))

(deftest merging-an-already-merged-branch-is-a-no-op
  (with-repo
    (fn [conn]
      (commit-file! conn "base.txt" "base\n" "base")
      (let [system (gy/create conn {})]
        (p/branch! system :feature)
        ;; :feature is an ancestor of :main — geschichte's own planner would
        ;; still build an empty merge commit here.
        (commit-file! conn "main.txt" "main\n" "main work")
        (let [before (p/snapshot-id system)]
          (is (identical? system (p/merge! system :feature)))
          (is (= before (p/snapshot-id system))))))))

;; ============================================================
;; Capabilities
;; ============================================================

(deftest capabilities-advertise-mergeability
  (with-repo
    (fn [conn]
      (commit-file! conn "a.txt" "a\n" "a")
      (let [caps (p/capabilities (gy/create conn {}))]
        (is (instance? yggdrasil.types.Capabilities caps))
        (is (:mergeable caps)
            "the adapter now implements Mergeable — consumers gate on this flag")
        (is (satisfies? p/Mergeable (gy/create conn {})))))))

(deftest disjoint-line-edits-merge-through-the-adapter
  ;; geschichte resolves a path from its tree ENTRIES, so two branches that both
  ;; touched one file used to conflict whether or not the changes overlapped.
  ;; With the content merge wired into `merge-plan`, only real overlaps reach
  ;; `conflicts` — which is what a consumer builds a review surface on.
  (with-repo
    (fn [conn]
      (repo/write! conn "f.txt" (gbytes/utf8 "one\ntwo\nthree\nfour\n"))
      (repo/stage-all! conn)
      (repo/commit! conn {:message "base" :author "t"})
      (let [sys (gy/create conn {:system-name "adapter-merge"})]
        (p/branch! sys :side :main)
        ;; main edits the first line
        (repo/write! conn "f.txt" (gbytes/utf8 "ONE\ntwo\nthree\nfour\n"))
        (repo/stage-all! conn)
        (repo/commit! conn {:message "main" :author "t"})
        ;; side edits the last
        (p/checkout sys :side)
        (repo/write! conn "f.txt" (gbytes/utf8 "one\ntwo\nthree\nFOUR\n"))
        (repo/stage-all! conn)
        (repo/commit! conn {:message "side" :author "t"})
        (p/checkout sys :main)

        (testing "no conflict is reported for edits that do not overlap"
          (is (empty? (p/conflicts sys :main :side))))

        (testing "and the merge lands BOTH edits"
          (p/merge! sys :side)
          (is (= "ONE\ntwo\nthree\nFOUR\n"
                 (String. (repo/read conn "f.txt")))))))))

(deftest competing-edits-to-one-line-still-conflict-through-the-adapter
  (with-repo
    (fn [conn]
      (repo/write! conn "g.txt" (gbytes/utf8 "a\nold\nc\n"))
      (repo/stage-all! conn)
      (repo/commit! conn {:message "base" :author "t"})
      (let [sys (gy/create conn {:system-name "adapter-conflict"})]
        (p/branch! sys :side :main)
        (repo/write! conn "g.txt" (gbytes/utf8 "a\nMAIN\nc\n"))
        (repo/stage-all! conn)
        (repo/commit! conn {:message "main" :author "t"})
        (p/checkout sys :side)
        (repo/write! conn "g.txt" (gbytes/utf8 "a\nSIDE\nc\n"))
        (repo/stage-all! conn)
        (repo/commit! conn {:message "side" :author "t"})
        (p/checkout sys :main)

        (is (seq (p/conflicts sys :main :side))
            "a real overlap must still reach a person")
        (is (thrown? clojure.lang.ExceptionInfo (p/merge! sys :side)))))))

(deftest generated-overlay-branches-round-trip-through-edn
  ;; Force the formerly failing prefix while retaining fresh IDs for every
  ;; allocation, including the repository's own native resources.
  (let [fresh-uuid random-uuid]
    (with-redefs [clojure.core/random-uuid
                  (fn [] (java.util.UUID/fromString
                          (str "0" (subs (str (fresh-uuid)) 1))))]
      (with-repo
        (fn [conn]
          (let [commit (commit-file! conn "state.txt" "base" "base")
                system (gy/create conn)
                checkpoint (physical-checkpoint @conn)
                branches (workspace/list conn)]
            (doseq [[kind create] [[:ordinary #(p/overlay system {})]
                                   [:historical #(p/overlay system {:snapshot commit})]
                                   [:checkpoint #(p/overlay-at-checkpoint system checkpoint)]]]
              (testing (name kind)
                (let [child (create)]
                  (try
                    (let [basis {:branch (second (gy/workspace-id child))
                                 :base (p/base-ref child)
                                 :checkpoint (:checkpoint child)}]
                      (is (str/starts-with? (name (:branch basis)) "overlay-0"))
                      (is (= basis (edn/read-string (pr-str basis))))
                      (is (= "base" (text (repo/read (gy/connection child) "state.txt")))))
                    (finally (p/discard! child))))
                (is (= branches (workspace/list conn)))))))))))

(deftest exact-checkpoint-retains-the-entire-repository-state-without-resetting-parent
  (with-repo
    (fn [conn]
      (let [logical (commit-file! conn "state.txt" "C1" "C1")]
        (d/transact conn [{:db/ident :fixture/value :db/valueType :db.type/string :db/cardinality :db.cardinality/one}])
        (let [eid (:db/id (query/repository @conn))]
          (d/transact conn [{:db/id eid :fixture/value "C1"}])
          (repo/write! conn "staged.txt" (->bytes "C1 staged"))
          (repo/stage-all! conn)
          (repo/write! conn "untracked.txt" (->bytes "C1 untracked"))
          (let [c1 @conn origin (physical-checkpoint c1)
                later (commit-file! conn "state.txt" "C2" "C2")]
            (repo/create-ref! conn "refs/heads/future")
            (repo/write! conn "future.txt" (->bytes "Only C2"))
            (d/transact conn [{:db/id eid :fixture/value "C2"}])
            (let [c2 @conn branches (d/branches conn)
                  child (p/overlay-at-checkpoint (gy/create conn) origin)
                  selected (gy/connection child)]
              (try
                (is (= (vec (d/datoms c1 :eavt)) (vec (d/datoms @selected :eavt))))
                (is (= (query/stage c1) (query/stage @selected)))
                (is (= (query/refs c1) (query/refs @selected)))
                (is (= (:schema c1) (:schema @selected)))
                (is (= (:secondary-index-keys c1) (:secondary-index-keys @selected)))
                (is (= (str logical) (p/base-ref child)))
                (is (= origin (:checkpoint child)))
                (is (= "C1" (text (repo/read selected "state.txt"))))
                (is (= "C1 untracked" (text (repo/read selected "untracked.txt"))))
                (is (nil? (repo/read selected "future.txt")))
                (commit-file! selected "own.txt" "Child only" "Own work")
                (is (nil? (repo/read conn "own.txt")))
                (is (thrown? clojure.lang.ExceptionInfo (p/merge-down! child)) "Dirty parent is still refused")
                (is (= (vec (d/datoms c2 :eavt)) (vec (d/datoms @conn :eavt))))
                (finally (p/discard! child)))
              (is (= branches (d/branches conn))))))))))

(deftest checkpoint-child-merge-keeps-logical-ancestry-and-newer-parent-work
  (with-repo
    (fn [conn]
      (commit-file! conn "left.txt" "C1 left" "C1 left")
      (commit-file! conn "right.txt" "C1 right" "C1 right")
      (let [origin (physical-checkpoint @conn)]
        (commit-file! conn "right.txt" "Parent C2" "Parent work")
        (let [child (p/overlay-at-checkpoint (gy/create conn) origin)]
          (try
            (commit-file! (gy/connection child) "left.txt" "Child work" "Child work")
            (p/merge-down! child)
            (is (= "Child work" (text (repo/read conn "left.txt"))))
            (is (= "Parent C2" (text (repo/read conn "right.txt"))))
            (finally (p/discard! child))))))))

(deftest invalid-checkpoints-refuse-before-owning-or-allocating-native-resources
  (with-repo
    (fn [conn]
      (commit-file! conn "state.txt" "C1" "C1")
      (let [origin (physical-checkpoint @conn) system (gy/create conn)]
        (with-redefs [cleanup-owner/acquire! (fn [& _] (throw (AssertionError. "No native allocation for invalid origin")))]
          (doseq [opts [{:checkpoint (assoc-in origin [:source :store] (random-uuid))}
                        {:checkpoint (assoc-in origin [:source :repository] (random-uuid))}
                        {:checkpoint (assoc origin :commit (random-uuid))}
                        {:checkpoint origin :mode :following}
                        {:checkpoint origin :snapshot (p/snapshot-id system)}
                        {:checkpoint (assoc origin :native :handle)}]]
            (is (thrown? clojure.lang.ExceptionInfo (p/overlay system opts))))
          (let [db (assoc-in @conn [:schema :fixture/building] {:db.secondary/status :building})]
            (with-redefs [versioning/commit-as-db (fn [& _] db)]
              (is (= :geschichte.workspace/checkpoint-building-index
                     (try (p/overlay-at-checkpoint system origin) nil
                          (catch clojure.lang.ExceptionInfo error (:type (ex-data error)))))))))))))

(deftest checkpoint-delegation-preserves-native-ack-order
  (with-repo
    (fn [conn]
      (let [origin (physical-checkpoint @conn) events (atom [])
            resolve workspace/resolve-checkpoint allocate versioning/branch!
            allocated cleanup-owner/allocated! connect cleanup-owner/connect-child!
            verify workspace/verify-checkpoint-workspace!]
        (with-redefs [workspace/resolve-checkpoint (fn [& args] (swap! events conj :resolve) (apply resolve args))
                      versioning/branch! (fn [& args] (swap! events conj :allocate) (apply allocate args))
                      cleanup-owner/allocated! (fn [& args] (swap! events conj :allocation-ack) (apply allocated args))
                      cleanup-owner/connect-child! (fn [& args] (swap! events conj :connect) (apply connect args))
                      workspace/verify-checkpoint-workspace! (fn [& args] (swap! events conj :verify) (apply verify args))]
          (let [child (p/overlay-at-checkpoint (gy/create conn) origin)]
            (try (is (= [:resolve :allocate :allocation-ack :connect :verify] @events))
                 (finally (p/discard! child)))))))))

(deftest checkpoint-lost-allocation-ack-disposes-the-allocated-branch
  (with-repo
    (fn [conn]
      (commit-file! conn "state.txt" "C1" "C1")
      (let [origin (physical-checkpoint @conn) before (physical-view conn)
            branches (workspace/list conn)
            allocate versioning/branch! failure (ex-info "allocation reply lost" {})
            error (with-redefs [versioning/branch! (fn [& args] (apply allocate args) (throw failure))]
                    (try (p/overlay-at-checkpoint (gy/create conn) origin)
                         (catch Throwable error error)))]
        (is (identical? failure error))
        (is (= branches (workspace/list conn)))
        (is (= before (physical-view conn)))))))

(deftest checkpoint-lost-connect-ack-keeps-the-native-branch-and-connection
  (with-repo
    (fn [conn]
      (commit-file! conn "state.txt" "C1" "C1")
      (let [origin (physical-checkpoint @conn) before (physical-view conn)
            connected (atom nil) connect d/connect failure (ex-info "connect reply lost" {})
            error (with-redefs [d/connect (fn [cfg & args]
                                            (let [child (apply connect cfg args)]
                                              (if (= :db (:branch cfg)) child
                                                  (do (reset! connected child) (throw failure)))))]
                    (try (p/overlay-at-checkpoint (gy/create conn) origin)
                         (catch Throwable error error)))
            owner (cleanup-test/owner-of error) resource (cleanup-test/state-of owner)]
        (try
          (is (identical? failure (ex-cause error)))
          (is (= :branch-open (:stage resource)))
          (is (= :child-connect (:uncertain resource)))
          (is (nil? (:child-conn resource)))
          (is (= "C1" (text (repo/read @connected "state.txt"))))
          (is (= before (physical-view conn)))
          (finally (cleanup-test/dispose-known! owner @connected)))))))

(deftest checkpoint-post-connect-verification-failure-has-owned-cleanup
  (doseq [cleanup-fails? [false true]]
    (with-repo
      (fn [conn]
        (commit-file! conn "state.txt" "C1" "C1")
        (let [origin (physical-checkpoint @conn) before (physical-view conn)
              connect cleanup-owner/connect-child! remove-branch versioning/delete-branch!
              cleanup-failure (ex-info "removal refused" {})
              error (with-redefs [cleanup-owner/connect-child!
                                  (fn [& args]
                                    (let [child (apply connect args)]
                                      (repo/write! child "unexpected.txt" (->bytes "Changed before return"))
                                      child))
                                  versioning/delete-branch!
                                  (fn [& args] (if cleanup-fails? (throw cleanup-failure) (apply remove-branch args)))]
                      (try (p/overlay-at-checkpoint (gy/create conn) origin)
                           (catch Throwable error error)))]
          (if cleanup-fails?
            (let [owner (cleanup-test/owner-of error) resource (cleanup-test/state-of owner)]
              (try
                (is (= :geschichte.workspace/checkpoint-child-changed (:type (ex-data (ex-cause error)))))
                (is (seq (:cleanup-errors (ex-data error))))
                (is (= #{(:branch resource)} (workspace/list conn)))
                (finally (cleanup-test/dispose-known! owner))))
            (do
              (is (= :geschichte.workspace/checkpoint-child-changed (:type (ex-data error))))
              (is (empty? (workspace/list conn)))))
          (is (= before (physical-view conn))))))))

(deftest checkpoint-destination-collision-never-deletes-or-overwrites-the-existing-branch
  (with-repo
    (fn [conn]
      (commit-file! conn "state.txt" "C1" "C1")
      (let [origin (physical-checkpoint @conn) collision :geschichte.workspace/existing-checkpoint-test]
        (workspace/fork! conn collision)
        (let [before (versioning/branch-as-db conn collision)
              error (with-redefs [workspace/branch-key (constantly collision)]
                      (try (p/overlay-at-checkpoint (gy/create conn) origin)
                           (catch Throwable error error)))
              owner (cleanup-test/owner-of error) resource (cleanup-test/state-of owner)]
          (try
            (is (= :branch-already-exists (:type (ex-data (ex-cause error)))))
            (is (= :branch-allocation (:uncertain resource)))
            (is (= #{collision} (workspace/list conn)))
            (is (= (vec (d/datoms before :eavt))
                   (vec (d/datoms (versioning/branch-as-db conn collision) :eavt))))
            (finally
              ;; The injected collision tells this test the pre-existing branch
              ;; was not allocated by the failed constructor. Release its extra
              ;; canonical lease only; production must retain uncertainty.
              (d/release (:cleanup-conn resource))
              (d/delete-branch! conn collision))))))))

(deftest checkpoint-verification-rejects-different-primary-state-with-the-same-commit-metadata
  (with-repo
    (fn [conn]
      (commit-file! conn "state.txt" "C1" "C1")
      (let [origin (physical-checkpoint @conn) before (physical-view conn)
            connect cleanup-owner/connect-child!
            error (with-redefs [cleanup-owner/connect-child!
                                (fn [& args]
                                  (let [native (apply connect args)
                                        db @native
                                        changed (:db-after (d/with db [[:db/add (:db/id (query/repository db))
                                                                        :geschichte.repo/head "refs/heads/corrupt"]]))
                                        malformed (assoc db :eavt (:eavt changed))]
                                    (is (= (d/commit-id db) (d/commit-id malformed)))
                                    (is (= (:hash db) (:hash malformed)))
                                    ;; The owner still retains the exact real
                                    ;; connection for cleanup; this bad returned
                                    ;; view must never escape the constructor.
                                    (reify clojure.lang.IDeref (deref [_] malformed))))]
                    (try (p/overlay-at-checkpoint (gy/create conn) origin)
                         (catch Throwable error error)))]
        (is (= :geschichte.workspace/checkpoint-child-changed (:type (ex-data error))))
        (is (empty? (workspace/list conn)))
        (is (= before (physical-view conn)))))))

(deftest incompatible-checkpoint-execution-refuses-before-source-io
  (with-repo
    (fn [conn]
      (commit-file! conn "state.txt" "C1" "C1")
      (let [system (gy/create conn) origin (physical-checkpoint @conn)]
        (is (p/supports-checkpoint-overlay? system {:sync? true}))
        (is (not (p/supports-checkpoint-overlay? system {:sync? false})))
        (with-redefs [versioning/commit-as-db (fn [& _] (throw (AssertionError. "No source IO for incompatible execution")))]
          (doseq [sync? [false nil :yes]]
            (is (thrown? clojure.lang.ExceptionInfo (p/overlay-at-checkpoint system origin {:sync? sync?})))
            (is (thrown? clojure.lang.ExceptionInfo (p/overlay system {:checkpoint origin :sync? sync?})))))))))

(deftest checkpoint-uses-persisted-primary-root-addresses-on-a-file-store
  (let [directory (.toFile (java.nio.file.Files/createTempDirectory
                            "ygg-checkpoint-" (make-array java.nio.file.attribute.FileAttribute 0)))]
    (try
      (with-repo {:backend :file :id (random-uuid) :path (str (.getPath directory) "/store")}
        (fn [conn]
          (commit-file! conn "state.txt" "C1" "C1")
          (let [c1 @conn origin (physical-checkpoint c1)
                keys [:eavt :aevt :avet :temporal-eavt :temporal-aevt :temporal-avet]
                roots (mapv #(audit/-merkle-root (get c1 %)) keys)]
            (is (every? some? roots))
            (commit-file! conn "state.txt" "C2" "C2")
            (let [child (p/overlay-at-checkpoint (gy/create conn) origin)]
              (try
                (is (= roots (mapv #(audit/-merkle-root (get @(gy/connection child) %)) keys)))
                (is (= "C1" (text (repo/read (gy/connection child) "state.txt"))))
                (is (= "C2" (text (repo/read conn "state.txt"))))
                (finally (p/discard! child)))))))
      (finally
        (when (.exists directory)
          (doseq [file (reverse (file-seq directory))] (io/delete-file file true)))))))

(deftest checkpoint-validation-is-read-only-and-returns-only-the-original-descriptor
  (with-repo
    (fn [conn]
      (commit-file! conn "state.txt" "C1" "C1")
      (let [origin (physical-checkpoint @conn) system (gy/create conn)
            before (physical-view conn) branches (d/branches conn)
            refuse (fn [& _] (throw (AssertionError. "Read-only validation acquired native resources")))]
        (with-redefs [cleanup-owner/owner refuse cleanup-owner/acquire! refuse
                      versioning/branch! refuse workspace/fork! refuse
                      d/connect refuse d/transact refuse d/transact! refuse]
          (is (p/supports-checkpoint-validation? system))
          (is (identical? origin (p/validate-checkpoint-origin! system origin)))
          (doseq [bad [(assoc-in origin [:source :store] (random-uuid))
                       (assoc-in origin [:source :repository] (random-uuid))
                       (assoc origin :commit (random-uuid))
                       (assoc origin :native :handle)]]
            (is (thrown? clojure.lang.ExceptionInfo (p/validate-checkpoint-origin! system bad))))
          (doseq [opts [{:sync? false} {:sync? nil} {:mode :following} {:unknown true}]]
            (is (thrown? clojure.lang.ExceptionInfo (p/validate-checkpoint-origin! system origin opts))))
          (let [db (assoc-in @conn [:schema :fixture/building] {:db.secondary/status :building})]
            (with-redefs [versioning/commit-as-db (fn [& _] db)]
              (is (= :geschichte.workspace/checkpoint-building-index
                     (try (p/validate-checkpoint-origin! system origin) nil
                          (catch clojure.lang.ExceptionInfo error (:type (ex-data error)))))))))
        (is (= before (physical-view conn)))
        (is (= branches (d/branches conn)))))))

(deftest checkpoint-construction-rechecks-a-previously-validated-origin
  (with-repo
    (fn [conn]
      (commit-file! conn "state.txt" "C1" "C1")
      (let [origin (physical-checkpoint @conn) system (gy/create conn)]
        (is (= origin (p/validate-checkpoint-origin! system origin)))
        (with-redefs [versioning/commit-as-db (fn [& _] nil)
                      cleanup-owner/owner (fn [& _] (throw (AssertionError. "Unavailable source must not allocate")))]
          (is (= :geschichte.workspace/checkpoint-unavailable
                 (try (p/overlay-at-checkpoint system origin) nil
                      (catch clojure.lang.ExceptionInfo error (:type (ex-data error)))))))))))
