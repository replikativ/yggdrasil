(ns yggdrasil.adapters.git-test
  "Compliance tests for the Git adapter (worktree-based)."
  (:require [clojure.test :refer [deftest is testing]]
            [yggdrasil.adapters.git :as git]
            [yggdrasil.compliance :as compliance]
            [yggdrasil.convergent.overlay :as ovl]
            [yggdrasil.gc :as gc]
            [yggdrasil.protocols :as p]
            [yggdrasil.registry :as reg]
            [yggdrasil.types :as t])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(defn- temp-dir []
  (str (Files/createTempDirectory "yggdrasil-git-test-"
                                  (make-array FileAttribute 0))))

(defn- delete-dir-recursive [path]
  (let [dir (java.io.File. path)]
    (when (.exists dir)
      (doseq [f (reverse (file-seq dir))]
        (.delete f)))))

(defn- wt-path
  "Get the worktree path for the current branch of a GitSystem."
  [sys]
  (let [branch (:current-branch sys)]
    (if (= branch "main")
      (:repo-path sys)
      (str (:worktrees-dir sys) "/" branch))))

(defn- git-cmd [wt-dir & args]
  (let [result (apply clojure.java.shell/sh "git" "-C" wt-dir args)]
    (when-not (zero? (:exit result))
      (throw (ex-info "git failed" {:err (:err result) :args (vec args)})))
    (clojure.string/trim (:out result))))

(defn- make-fixture []
  {:create-system (fn []
                    (let [path (temp-dir)]
                      (git/init! path {:system-name "test-git"})))
   :mutate (fn [sys]
             (let [wt (wt-path sys)
                   f (str wt "/entries/mutate-" (System/nanoTime))]
               (spit f (str (System/nanoTime)))
               sys))
   :commit (fn [sys msg]
             (p/commit! sys msg))
   :close! (fn [sys]
             (delete-dir-recursive (:repo-path sys))
             (delete-dir-recursive (:worktrees-dir sys)))
   :write-entry (fn [sys key value]
                  (let [wt (wt-path sys)
                        f (str wt "/entries/" key)]
                    (spit f value)
                    sys))
   :read-view-entry (fn [{:keys [repo-path commit]} key]
                      (let [path (str "entries/" key)]
                        (when (seq (git-cmd repo-path "ls-tree" "--name-only" commit "--" path))
                          (git-cmd repo-path "show" (str commit ":" path)))))
   :read-entry (fn [sys key]
                 (let [wt (wt-path sys)
                       f (java.io.File. (str wt "/entries/" key))]
                   (when (.exists f)
                     (slurp f))))
   :count-entries (fn [sys]
                    (let [wt (wt-path sys)
                          dir (java.io.File. (str wt "/entries/"))]
                      (if (.exists dir)
                        (count (filter #(.isFile %) (.listFiles dir)))
                        0)))
   :delete-entry (fn [sys key]
                   (let [wt (wt-path sys)
                         f (java.io.File. (str wt "/entries/" key))]
                     (when (.exists f)
                       (.delete f))
                     sys))
   ;; Git supports concurrent branch operations via worktrees,
   ;; but same-branch concurrent commits still need serialization
   :supports-concurrent? false})

;; ============================================================
;; Run all compliance tests
;; ============================================================

(deftest ^:compliance full-compliance-suite
  (testing "git adapter passes yggdrasil compliance suite"
    (compliance/run-compliance-tests (make-fixture))))

(deftest detached-snapshot-retention
  (let [{:keys [create-system close!]} (make-fixture)
        sys (create-system)
        dir (:repo-path sys)]
    (try
      (git-cmd dir "commit" "--allow-empty" "-m" "head")
      (let [tree (git-cmd dir "rev-parse" "HEAD^{tree}")
            detached #(git-cmd dir "commit-tree" tree "-m" %)
            held (detached "held")
            released (detached "released")
            opts {:grace-period-ms 0 :candidate-ids #{held released}}
            exists? #(zero? (:exit (clojure.java.shell/sh "git" "-C" dir "cat-file" "-e" %)))]
        (is (thrown? clojure.lang.ExceptionInfo (p/gc-sweep! sys #{"missing-root"} opts)))
        (is (every? exists? [held released]))
        (is (= #{released} (:deleted-snapshot-ids (p/gc-sweep! sys #{held} opts))))
        (is (exists? held))
        (is (not (exists? released)))
        (is (empty? (:deleted-snapshot-ids (p/gc-sweep! sys #{held} opts)))))
      (finally (close! sys)))))

(deftest coordinated-git-sweep-retires-already-absent-candidate
  (let [{:keys [create-system close!]} (make-fixture)
        sys (create-system)
        dir (:repo-path sys)
        registry (reg/create-registry)]
    (try
      (git-cmd dir "commit" "--allow-empty" "-m" "head")
      (let [tree (git-cmd dir "rev-parse" "HEAD^{tree}")
            candidate (git-cmd dir "commit-tree" tree "-m" "unreachable")
            entry (t/->RegistryEntry candidate (p/system-id sys) :main (t/->HLC 0 0) nil nil nil)
            sweep (fn []
                    (let [result (promise)]
                      ((gc/gc-sweep! registry [sys] {:grace-period-ms 0})
                       #(deliver result %) #(deliver result %))
                      (deref result 10000 ::timeout)))
            git-command @#'git/git
            count-calls (atom 0)
            error (ex-info "Unable to count objects after GC" {})]
        (reg/register! registry entry)
        (let [report (with-redefs-fn {#'git/git (fn [repo command & args]
                                                  (if (and (= command "count-objects")
                                                           (= 2 (swap! count-calls inc)))
                                                    (throw error)
                                                    (apply git-command repo command args)))}
                       sweep)]
          (is (= {(p/system-id sys) error} (:errors report)))
          (is (= 1 (count (reg/snapshot-refs registry candidate))))
          (is (not (zero? (:exit (clojure.java.shell/sh "git" "-C" dir "cat-file" "-e" candidate))))))
        (let [report (sweep)]
          (is (= {} (:errors report)))
          (is (= [entry] (:swept report)))
          (is (= 0 (:snapshots-deleted report)))
          (is (empty? (reg/snapshot-refs registry candidate)))))
      (finally
        (reg/close! registry)
        (close! sys)))))

;; ============================================================
;; Individual test groups (for targeted debugging)
;; ============================================================

(deftest system-identity-tests
  (let [fix (make-fixture)]
    (compliance/test-system-identity fix)))

(deftest snapshotable-tests
  (let [fix (make-fixture)]
    (compliance/test-snapshot-id-after-commit fix)
    (compliance/test-parent-ids-root-commit fix)
    (compliance/test-parent-ids-chain fix)
    (compliance/test-snapshot-meta fix)
    (compliance/test-as-of fix)))

(deftest branchable-tests
  (let [fix (make-fixture)]
    (compliance/test-initial-branches fix)
    (compliance/test-create-branch fix)
    (compliance/test-checkout fix)
    (compliance/test-branch-isolation fix)
    (compliance/test-delete-branch fix)))

(deftest graphable-tests
  (let [fix (make-fixture)]
    (compliance/test-history fix)
    (compliance/test-history-limit fix)
    (compliance/test-ancestors fix)
    (compliance/test-ancestor-predicate fix)
    (compliance/test-common-ancestor fix)
    (compliance/test-commit-graph fix)
    (compliance/test-commit-info fix)))

(deftest mergeable-tests
  (let [fix (make-fixture)]
    (compliance/test-merge fix)
    (compliance/test-merge-parent-ids fix)
    (compliance/test-conflicts-empty-for-compatible fix)))

(deftest data-consistency-tests
  (let [fix (make-fixture)]
    (compliance/test-write-read-roundtrip fix)
    (compliance/test-count-after-writes fix)
    (compliance/test-multiple-entries-readable fix)
    (compliance/test-branch-data-isolation fix)
    (compliance/test-merge-data-visibility fix)
    (compliance/test-as-of-data-consistency fix)
    (compliance/test-delete-entry-consistency fix)
    (compliance/test-overwrite-entry fix)))

(deftest watcher-test
  (testing "polling watcher detects commits"
    (let [path (temp-dir)
          sys (git/init! path)
          events (atom [])
          watch-id (p/watch! sys (fn [e] (swap! events conj e))
                             {:poll-interval-ms 100})]
      (try
        ;; Make a commit
        (spit (str path "/entries/test") "hello")
        (git-cmd path "add" "-A")
        (git-cmd path "commit" "-m" "watched commit")
        ;; Wait for poll to detect
        (Thread/sleep 300)
        (is (pos? (count @events))
            "Should have detected at least one event")
        (is (some #(= :commit (:type %)) @events)
            "Should have detected a commit event")
        (finally
          (p/unwatch! sys watch-id)
          (delete-dir-recursive path)
          (delete-dir-recursive (str path "-worktrees")))))))

(deftest overlay-isolate-and-merge-down
  (testing "git overlay = a native worktree branch fork; mutate it in isolation;
            merge-down! merges the fork branch back into the parent branch"
    (let [path (temp-dir)
          sys  (git/init! path {:system-name "t"})
          file? (fn [s name] (.exists (java.io.File. (str (p/working-path s) "/entries/" name))))]
      (try
        (spit (str (p/working-path sys) "/entries/base.txt") "base")
        (p/commit! sys "base")
        (let [ov     (p/overlay sys {})
              forked (ovl/overlay-system ov)]
          (spit (str (p/working-path forked) "/entries/fork.txt") "fork-only")
          (p/commit! forked "fork commit")
          (is (file? sys "base.txt")        "parent has base")
          (is (not (file? sys "fork.txt"))  "parent branch untouched while overlay open")
          (is (file? forked "fork.txt")     "fork branch has the isolated write")
          (let [merged (p/merge-down! ov)]
            (is (file? merged "fork.txt")   "merge-down! merged the fork's file into the parent branch")))
        (is (true? (:overlayable (p/capabilities sys))) "git advertises :overlayable")
        (finally (delete-dir-recursive path))))))

(deftest historical-overlay-owns-exact-worktree-and-immutable-base
  (let [fix (make-fixture)
        sys ((:create-system fix))
        write! (:write-entry fix)
        read! (:read-entry fix)]
    (try
      (write! sys "base" "A")
      (p/commit! sys "A")
      (let [a (p/snapshot-id sys)]
        (write! sys "later" "C")
        (p/commit! sys "C")
        (let [c (p/snapshot-id sys)
              branches (p/branches sys)
              ov (p/overlay sys {:snapshot a :mode :frozen})
              child (ovl/overlay-system ov)
              owned (p/current-branch child)
              owned-path (wt-path child)]
          (try
            (is (true? (:snapshot-overlay (p/capabilities sys))))
            (is (= a (p/snapshot-id child) (p/base-ref ov)))
            (is (= c (p/snapshot-id sys)))
            (is (nil? (read! child "later")))
            (is (= "C" (read! sys "later")))
            (let [nested (p/overlay child {:snapshot a})]
              (try
                (is (not= owned (p/current-branch (ovl/overlay-system nested))))
                (is (= a (p/base-ref nested)))
                (finally (p/discard! nested))))
            (write! child "child" "isolated")
            (p/commit! child "child")
            (write! sys "newer" "D")
            (p/commit! sys "D")
            (is (= a (p/base-ref ov)) "parent progress does not move creation base")
            (is (= ["entries/child"] (mapv :path (:files (p/overlay-writes ov)))))
            (is (nil? (read! sys "child")))
            (is (= "isolated" (read! (p/merge-down! ov) "child")))
            (finally (p/discard! ov)))
          (is (= branches (p/branches sys)))
          (is (not (.exists (java.io.File. owned-path))))))
      (finally ((:close! fix) sys)))))

(deftest historical-git-overlay-validates-before-allocation-and-cleans-checkout-failure
  (let [fix (make-fixture)
        sys ((:create-system fix))]
    (try
      ((:write-entry fix) sys "base" "A")
      (p/commit! sys "A")
      (let [a (p/snapshot-id sys)
            before (p/branches sys)
            branch-path @#'git/branch-path
            failed-branch (atom nil)
            entered (atom 0)]
        (is (thrown? Exception (p/overlay sys {:snapshot "missing-snapshot"})))
        (is (thrown? Exception (p/overlay sys {:snapshot a :mode :following})))
        (is (= before (p/branches sys)))
        (is (thrown-with-msg?
             clojure.lang.ExceptionInfo #"injected checkout"
             (with-redefs-fn
               {#'git/branch-path
                (fn [repo worktrees branch]
                  (let [path (branch-path repo worktrees branch)]
                    (when (and (= repo (:repo-path sys))
                               (= worktrees (:worktrees-dir sys))
                               (.startsWith ^String branch "overlay-")
                               (.exists (java.io.File. path))
                               (compare-and-set! entered 0 1))
                      (reset! failed-branch (keyword branch))
                      (throw (ex-info "injected checkout" {})))
                    path))}
               #(p/overlay sys {:snapshot a}))))
        (is (= 1 @entered))
        (is (keyword? @failed-branch))
        (is (= before (p/branches sys)))
        (is (not (.exists (java.io.File. (str (:worktrees-dir sys) "/" (name @failed-branch)))))))
      (finally ((:close! fix) sys)))))

(deftest historical-git-overlay-cleanup-failure-retains-owned-resource-identity
  (let [fix (make-fixture)
        sys ((:create-system fix))
        owned (atom nil)
        branch-path @#'git/branch-path
        native-git @#'git/git
        checkout-entries (atom 0)
        cleanup-entries (atom 0)]
    (try
      ((:write-entry fix) sys "base" "A")
      (p/commit! sys "A")
      (let [a (p/snapshot-id sys)
            error (try
                    (with-redefs-fn
                      {#'git/branch-path
                       (fn [repo worktrees branch]
                         (let [path (branch-path repo worktrees branch)]
                           (when (and (= repo (:repo-path sys))
                                      (= worktrees (:worktrees-dir sys))
                                      (.startsWith ^String branch "overlay-")
                                      (.exists (java.io.File. path))
                                      (compare-and-set! checkout-entries 0 1))
                             (reset! owned (keyword branch))
                             (throw (ex-info "checkout failed" {})))
                           path))
                       #'git/git
                       (fn [dir & args]
                         (if (and (= dir (:repo-path sys))
                                  (= ["worktree" "remove"] (vec (take 2 args))))
                           (do (swap! cleanup-entries inc)
                               (throw (ex-info "cleanup failed" {})))
                           (apply native-git dir args)))}
                      #(p/overlay sys {:snapshot a}))
                    nil
                    (catch Exception error error))]
        (is (= :yggdrasil/overlay-cleanup-uncertain (:type (ex-data error))))
        (is (= 1 @checkout-entries @cleanup-entries))
        (is (= @owned (:branch (ex-data error))))
        (is (contains? (p/branches sys) @owned))
        (is (= a (p/snapshot-id sys))))
      (finally
        (when (and @owned (contains? (p/branches sys) @owned))
          (p/delete-branch! sys @owned))
        ((:close! fix) sys)))))

(deftest historical-view-resolves-once
  (let [{:keys [create-system mutate commit close!]} (make-fixture)
        sys (create-system)]
    (try
      (commit (mutate sys) "base")
      (let [a (p/snapshot-id sys)
            view (p/as-of sys "HEAD")]
        (commit (mutate sys) "advance")
        (is (not= a (p/snapshot-id sys)))
        (is (= a (:commit view)))
        (is (thrown? clojure.lang.ExceptionInfo (p/as-of sys "missing"))))
      (finally (close! sys)))))
