(ns yggdrasil.adapters.git-versions-test
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [yggdrasil.adapters.git :as g]
            [yggdrasil.adapters.git.versions :as gv :refer [git]]
            [yggdrasil.protocols :as p]
            [yggdrasil.versions :as v])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(defn- revision! [dir value]
  (spit (io/file dir "a") value)
  (git dir "add" "a")
  (git dir "commit" "-q" "-m" value)
  value)

(defn- read-a [store version]
  (v/view store version (fn [{:keys [dir commit]}] (git dir "show" (str commit ":a")))))

(defn- configure-fixture! [dir]
  (git dir "config" "--local" "user.name" "Fixture")
  (git dir "config" "--local" "user.email" "fixture@example.invalid")
  (git dir "config" "--local" "commit.gpgsign" "false")
  (git dir "config" "--local" "core.hooksPath" "unused-hooks"))

(defn- with-git [f]
  (let [tmp (.toFile (Files/createTempDirectory "git-versions" (make-array FileAttribute 0)))
        dir (str tmp "/repo")]
    (try
      (let [system (g/init! dir)
            store (v/for-system system)]
        (configure-fixture! dir)
        (is (nil? (v/head store)))
        (revision! dir "base")
        (f system store dir (v/head store)))
      (finally (run! io/delete-file (reverse (file-seq tmp)))))))

(defn- outcome [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e (:type (ex-data e)))))

(deftest exact-read-lazy-retention-and-ownership
  (with-git
    (fn [system s dir base]
      (is (= ::v/unsupported (outcome #(v/for-system system {:worktree "typo"}))))
      (revision! dir "advanced")
      (is (= "base" (read-a s base)))
      (doseq [id ["HEAD" (subs base 0 8) (apply str (repeat 40 "f"))]]
        (is (= ::v/version-gone (outcome #(read-a s id))))
        (is (= ::v/version-gone (outcome #(v/retain! s "bogus" id)))))
      (is (= ::v/invalid-root (outcome #(v/retain! s "../bad" base))))
      (is (= #{} (v/root-names s)))
      (let [before (git dir "worktree" "list")]
        (v/retain! s "private" base)
        (is (= before (git dir "worktree" "list")))
        (is (= ::v/root-exists (outcome #(v/write! s "private" (v/head s) (fn [_] (is false))))))
        (is (= #{"private"} (v/root-names (v/for-system system))))
        (git dir "branch" "private")
        (is (empty? (v/root-names (v/for-system (assoc system :current-branch "private")))))
        (v/release! s ["private" "private"])
        (v/release! s ["private"])
        (is (= (v/head s) (git dir "rev-parse" "private")))
        (is (empty? (v/root-names s)))))))

(deftest independent-writers-and-reopen
  (with-git
    (fn [system s dir base]
      (revision! dir "advanced")
      (let [barrier (java.util.concurrent.CyclicBarrier. 2)
            attempt (fn [name]
                      (future
                        (v/write! s name base
                                  (fn [path]
                                    (.await barrier 10 java.util.concurrent.TimeUnit/SECONDS)
                                    (is (= "base" (slurp (io/file path "a"))))
                                    (revision! path name)))))
            a (attempt "left") b (attempt "right")
            [[left l] [right r]] (mapv deref [a b])
            reopened (v/for-system system)]
        (is (= ["left" "right"] [l r] [(read-a reopened left) (read-a reopened right)]))
        (is (= "advanced" (read-a s (v/head s)) (slurp (io/file dir "a"))))
        (is (= 1 (count (str/split-lines (git dir "worktree" "list")))))
        (v/retain! reopened "review" left)
        (v/release! reopened ["left" "right"])
        (git dir "reflog" "expire" "--expire=now" "--all")
        (git dir "gc" "--prune=now")
        (is (= "left" (read-a reopened left)))
        (is (= #{"review"} (v/root-names s)))
        (v/release! reopened ["review"])))))

(deftest reject-incomplete-writes
  (with-git
    (fn [_ s dir base]
      (doseq [[name f] [["untracked" #(spit (io/file % "new") "new")]
                        ["hidden" #(do (git % "update-index" "--assume-unchanged" "a")
                                       (spit (io/file % "a") "hidden"))]
                        ["orphan" #(git % "reset" "--hard" (git % "commit-tree" "-m" "orphan" "HEAD^{tree}"))]]]
        (is (= ::v/incomplete (outcome #(v/write! s name base f))) name))
      (is (= ::mine (outcome #(v/write! s "exception" base (fn [_] (throw (ex-info "x" {:type ::mine})))))))
      (is (= 1 (count (str/split-lines (git dir "worktree" "list")))))
      (is (= base (v/head s)))
      (v/release! s (v/root-names s))
      (is (empty? (v/root-names s))))))

(deftest resume-worktree-cleanup
  (with-git
    (fn [system s dir base]
      ;; Simulate an interrupted writer after reservation and checkout.
      (v/retain! s "crashed" base)
      (let [path (io/file (:worktrees (p/checkpoint-config (p/with-checkpoints system))) "crashed")]
        (git dir "worktree" "add" "-q" "--detach" (str path) base)
        (spit (io/file path "a") "incomplete")
        (let [reopened (v/for-system system)]
          (is (= #{"crashed"} (v/root-names reopened)))
          (v/release! reopened ["crashed"])
          (is (not (.exists path)))
          (is (empty? (v/root-names reopened)))
          (is (= base (v/head reopened))))))))

(deftest allocation-failure-and-callback-failure-are-distinct
  (with-git
    (fn [system s dir base]
      (let [foreign (io/file (:worktrees (p/checkpoint-config (p/with-checkpoints system))) "taken")]
        (git dir "worktree" "add" "-q" "--detach" (str foreign) base)
        (is (= ::v/root-exists (outcome #(v/write! s "taken" base (fn [_] (is false))))))
        (v/release! s ["taken"])
        (is (= "base" (slurp (io/file foreign "a")))))
      (is (= ::gv/callback-failed
             (outcome #(v/write! s "nested" base
                                 (fn [_] (throw (ex-info "collision elsewhere" {:type ::v/root-exists})))))))
      (is (= #{"nested"} (v/root-names s)))
      (v/release! s ["nested"]))))

(deftest missing-payload-is-never-accepted-as-empty
  (with-git
    (fn [_ s dir base]
      (let [blob (git dir "rev-parse" "HEAD:a")]
        (io/delete-file (io/file dir ".git" "objects" (subs blob 0 2) (subs blob 2)))
        (is (= ::v/version-gone (outcome #(read-a s base))))))))

(deftest refuse-symbolic-head-and-shared-object-store
  (with-git
    (fn [system _ dir _]
      (git dir "symbolic-ref" "refs/heads/alias" "refs/heads/main")
      (is (= ::v/unsupported (outcome #(v/head (v/for-system (assoc system :current-branch "alias"))))))
      (let [source (.getAbsolutePath (io/file dir))
            shared (str source "-shared")]
        (git dir "clone" "-q" "--shared" source shared)
        (is (= ::v/unsupported (outcome #(v/for-system (g/create shared)))))))))

(deftest native-checkpoint-scope
  (with-git
    (fn [system _ dir base]
      (let [s (p/with-checkpoints system)]
        (is (= (type system) (type s)))
        (is (p/supports-isolated-writes? s))
        (is (= base (p/snapshot-id system) (p/checkpoint-id s)))
        (is (= (:commit (p/as-of system base))
               (p/with-checkpoint s base :commit)))
        (is (= ::p/unsupported
               (outcome #(p/checkpoint-id (assoc s :current-branch "elsewhere")))))
        (let [[id _] (p/write-at! s "native" base #(revision! % "isolated"))]
          (try
            (is (= "isolated" (p/with-checkpoint s id
                                (fn [{:keys [repo-path commit]}] (git repo-path "show" (str commit ":a"))))))
            (is (= "base" (slurp (io/file dir "a"))))
            (finally (p/release! s ["native"]))))
        (is (empty? (p/root-names s)))))))

(deftest ordinary-checkout-keeps-its-index-and-local-edits
  (with-git
    (fn [system _ dir base]
      (let [s (p/with-checkpoints system)
            tracked (io/file dir "a")
            local (io/file dir "local")]
        (spit tracked "staged")
        (git dir "add" "a")
        (spit tracked "unstaged")
        (spit local "untracked")
        (is (false? (p/supports-conditional-publication? s)))
        (let [[tip _] (p/write-at! s "edit" base
                                   (fn [path]
                                     (is (= "base" (slurp (io/file path "a"))))
                                     (is (not (.exists (io/file path "local"))))
                                     (revision! path "private")))]
          (is (= "private" (git dir "show" (str tip ":a")))))
        (p/release! s ["edit"])
        (is (= base (p/checkpoint-id s) (git dir "rev-parse" "HEAD")))
        (is (= "staged" (git dir "show" ":a")))
        (is (= "unstaged" (slurp tracked)))
        (is (= "untracked" (slurp local)))
        (is (empty? (p/root-names s)))))))

;; These probes exercise native Git directly on disposable repositories. A raw
;; ref update has no ancestry, checkout, branch-incarnation or ownership guard.
;; No probe implements ConditionalPublication.
(defn- open-bare [dir]
  (p/with-checkpoints (g/create dir {:worktrees-dir (str dir "-trees")})))

(defn- with-bare [f]
  (let [tmp (.toFile (Files/createTempDirectory "git-bare" (make-array FileAttribute 0)))
        dir (.getCanonicalPath (io/file tmp "repo.git"))]
    (try
      (git tmp "init" "--bare" "--initial-branch=main" dir)
      (configure-fixture! dir)
      ;; The checkpoint helper redirects stdin from an empty file.
      (let [base (git dir "commit-tree" (git dir "mktree") "-m" "base")
            _ (git dir "update-ref" "refs/heads/main" base)
            s (open-bare dir)]
        (is (= base (p/checkpoint-id s)))
        (is (false? (p/supports-conditional-publication? s)))
        (f dir s base))
      (finally (run! io/delete-file (reverse (file-seq tmp)))))))

(defn- update-ref! [dir before after]
  (git dir "update-ref" "--no-deref" "refs/heads/main" after before))

(defn- includes? [dir head id]
  (try
    (git dir "merge-base" "--is-ancestor" id head)
    true
    (catch clojure.lang.ExceptionInfo e
      (if (= 1 (:exit (ex-data e))) false (throw e)))))

(deftest bare-exact-comparison-and-reopen
  (with-bare
    (fn [dir s a]
      (let [[b _] (p/write-at! s "first" a #(revision! % "first"))
            [c _] (p/write-at! s "second" b #(revision! % "second"))
            [other _] (p/write-at! s "other" a #(revision! % "second"))]
        (is (= a (p/checkpoint-id s)))
        (is (= (git dir "rev-parse" (str c "^{tree}"))
               (git dir "rev-parse" (str other "^{tree}"))))
        (is (not (includes? dir other c)))
        (is (includes? dir c b))
        (update-ref! dir a b)
        ;; C is a descendant of B. Approving A -> C still does not authorize B -> C.
        (is (= ::gv/failed (outcome #(update-ref! dir a c))))
        (is (= b (p/checkpoint-id s)))
        (is (= b (p/checkpoint-id (open-bare dir))))
        ;; Lose the success reply. Reopen on disk, with all inputs still held.
        (update-ref! dir b c)
        (let [again (open-bare dir)
              head (p/checkpoint-id again)]
          (is (= (p/checkpoint-key s) (p/checkpoint-key again)))
          (is (= #{"first" "second" "other"} (p/root-names again)))
          (is (= c head))
          (is (includes? dir head b))
          (is (includes? dir head c))
          (is (not (includes? dir head other)))
          (p/release! again ["first" "second" "other"])
          (is (= "second" (git dir "show" "main:a")))
          (is (empty? (p/root-names again))))))))

(deftest bare-competing-expected-head-updates
  (with-bare
    (fn [dir s base]
      (let [[l _] (p/write-at! s "left" base #(revision! % "left"))
            [r _] (p/write-at! s "right" base #(revision! % "right"))
            barrier (java.util.concurrent.CyclicBarrier. 2)
            attempt (fn [tip]
                      (future
                        (.await barrier 10 java.util.concurrent.TimeUnit/SECONDS)
                        [tip (outcome #(update-ref! dir base tip))]))
            results (mapv deref [(attempt l) (attempt r)])]
        (is (= {nil 1 ::gv/failed 1} (frequencies (map second results))))
        (is (= (p/checkpoint-id s) (some (fn [[id error]] (when-not error id)) results)))
        (is (= #{"left" "right"} (p/root-names s)))
        (p/release! s ["left" "right"])))))

(defn- incomplete-commit! [dir a]
  ;; A real commit object with a missing parent. No assumptions about
  ;; loose storage, packing or the object ID width.
  (let [file (io/file dir "incomplete")
        identity "Fixture <fixture@example.invalid> 1700000000 +0000"
        missing (apply str (repeat (count a) "f"))]
    (spit file (str "tree " (git dir "rev-parse" (str a "^{tree}"))
                    "\nparent " missing "\nauthor " identity
                    "\ncommitter " identity "\n\nincomplete\n"))
    (git dir "hash-object" "-t" "commit" "-w" (str file))))

(deftest bare-incomplete-history-is-not-divergence
  (with-bare
    (fn [dir s a]
      (let [tip (incomplete-commit! dir a)]
        (is (= ::gv/failed (outcome #(includes? dir tip a))))
        (is (= a (p/checkpoint-id s)))))))

(deftest a-bare-repository-does-not-prevent-branch-reuse-or-checkout
  (with-bare
    (fn [dir s a]
      (let [[b _] (p/write-at! s "first" a #(revision! % "first"))
            [c _] (p/write-at! s "second" b #(revision! % "second"))
            ref "refs/heads/main"
            checkout (str dir "-checkout")]
        ;; An outside writer can delete and recreate the name at the same ID.
        (git dir "update-ref" "-d" ref a)
        (is (nil? (p/checkpoint-id s)))
        (is (= ::gv/failed (outcome #(update-ref! dir a b))))
        (git dir "update-ref" ref a)
        (update-ref! dir a b)
        (is (= b (p/checkpoint-id s)))
        ;; Even a fast-forward leaves a linked checkout's index and files behind.
        (git dir "worktree" "add" "-q" checkout "main")
        (is (includes? dir c b))
        (update-ref! dir b c)
        (is (= c (git checkout "rev-parse" "HEAD")))
        (is (= "second" (git checkout "show" "HEAD:a")))
        (is (= "first" (git checkout "show" ":a") (slurp (io/file checkout "a"))))
        (is (not (str/blank? (git checkout "status" "--porcelain"))))))))

(deftest no-deref-does-not-guard-branch-kind-or-ancestry
  (with-bare
    (fn [dir s a]
      (let [[b _] (p/write-at! s "edit" a #(revision! % "edit"))
            ref "refs/heads/main"]
        ;; A symbolic substitution is detectable at observation, but a
        ;; substitution after checking can be overwritten by --no-deref.
        (git dir "update-ref" "refs/heads/other" a)
        (git dir "symbolic-ref" ref "refs/heads/other")
        (is (= ::p/unsupported (outcome #(p/checkpoint-id s))))
        (update-ref! dir a b)
        (is (= b (p/checkpoint-id s)))
        (is (= a (git dir "rev-parse" "refs/heads/other")))
        ;; Raw updates can even rewind the branch.
        (is (not (includes? dir a b)))
        (update-ref! dir b a)
        (is (= a (p/checkpoint-id s)))))))

(defn- exclusive [system]
  (p/with-checkpoints system {:publication :exclusive-bare}))

(defn- failure [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e (ex-data e))))

(deftest publishing-is-scoped-to-an-exclusive-bare-repository
  (with-git
    (fn [system _ _ _]
      (is (= :bare (:why (failure #(exclusive system)))))))
  (with-bare
    (fn [dir private a]
      (is (= ::p/unsupported (outcome #(p/publish! private a a))))
      (is (= ::p/unsupported (outcome #(p/includes-checkpoint? private a a))))
      (is (= ::p/unsupported (outcome #(p/with-checkpoints private {:publication true}))))
      (let [s (exclusive private)
            [b _] (p/write-at! s "edit" a #(revision! % "edit"))
            checkout (str dir "-checkout")]
        (is (p/supports-conditional-publication? s))
        (is (false? (p/supports-conditional-publication? (p/with-checkpoints s))))
        (is (false? (p/supports-conditional-publication? (assoc s :current-branch "alias"))))
        (is (= (p/checkpoint-key private) (p/checkpoint-key s)))
        (git dir "worktree" "add" "-q" checkout "main")
        (is (= :checkout (:why (failure #(exclusive private)))))
        (is (= :checkout (:why (failure #(p/publish! s a b)))))
        (is (= a (p/checkpoint-id s)))
        (git dir "worktree" "remove" checkout)
        (git dir "update-ref" "refs/heads/other" a)
        (git dir "symbolic-ref" "refs/heads/main" "refs/heads/other")
        (is (= :symbolic (:why (failure #(exclusive private)))))
        (is (= :symbolic (:why (failure #(p/publish! s a b)))))
        (is (= a (git dir "rev-parse" "refs/heads/other")))
        (git dir "symbolic-ref" "--delete" "refs/heads/main")
        (is (= :missing-head (:why (failure #(exclusive private)))))
        (is (= :missing-head (:why (failure #(p/publish! s a b)))))
        (is (nil? (p/checkpoint-id private)))))))

(deftest publish-protected-git-descendants
  (with-bare
    (fn [dir private a]
      (let [s (exclusive private)
            [b _] (p/write-at! s "one" a #(revision! % "one"))
            [c _] (p/write-at! s "two" b #(revision! % "two"))
            [other _] (p/write-at! s "other" a #(revision! % "two"))]
        (is (= ::p/version-gone (outcome #(p/publish! s a "HEAD"))))
        (is (= ::p/version-gone (outcome #(p/publish! s "main" b))))
        (is (= a (p/publish! s a a)))
        (is (= b (p/publish! s a b) (p/checkpoint-id s)))
        (is (= {:type ::p/stale-head :expected a :actual b :prepared c}
               (failure #(p/publish! s a c))))
        (is (= :history (:why (failure #(p/publish! s b other)))))
        (is (= b (p/checkpoint-id s)))
        (p/release! s ["two"])
        (is (= :unprotected (:why (failure #(p/publish! s b c)))))
        (p/retain! s "review" c)
        (is (= c (p/publish! s b c)))
        (let [reopened (exclusive (open-bare dir))]
          (is (= c (p/checkpoint-id reopened)))
          (is (p/includes-checkpoint? reopened c b))
          (is (p/includes-checkpoint? reopened c c))
          (is (false? (p/includes-checkpoint? reopened c other)))
          (is (= ::p/version-gone (outcome #(p/includes-checkpoint? reopened c "main"))))
          (p/release! reopened ["one" "other" "review"])
          (is (= "two" (git dir "show" "main:a"))))))))

(deftest publish-competing-protected-results
  (with-bare
    (fn [_ private a]
      (let [s (exclusive private)
            [l _] (p/write-at! s "left" a #(revision! % "left"))
            [r _] (p/write-at! s "right" a #(revision! % "right"))
            barrier (java.util.concurrent.CyclicBarrier. 2)
            attempt (fn [tip]
                      (future
                        (.await barrier 10 java.util.concurrent.TimeUnit/SECONDS)
                        (outcome #(p/publish! s a tip))))
            results (mapv deref [(attempt l) (attempt r)])]
        (is (= {nil 1 ::p/stale-head 1} (frequencies results)))
        (is (= (if (nil? (first results)) l r) (p/checkpoint-id s)))
        (is (= #{"left" "right"} (p/root-names s)))))))

(deftest publication-does-not-hide-an-uncertain-result
  (with-bare
    (fn [dir private a]
      (let [s (exclusive private)
            [b _] (p/write-at! s "edit" a #(revision! % "edit"))
            run #'gv/run
            real-run @run]
        (doseq [moved? [false true]]
          (with-redefs-fn {run (fn [path args & opts]
                                 (if (= "update-ref" (first args))
                                   (do (when moved? (real-run path args (first opts)))
                                       {:exit 127 :err "no reply"})
                                   (real-run path args (first opts))))}
            #(is (= ::gv/failed (outcome (fn [] (p/publish! s a b))))))
          (let [reopened (exclusive (open-bare dir))]
            (is (= moved? (p/includes-checkpoint? reopened (p/checkpoint-id reopened) b)))
            (is (= #{"edit"} (p/root-names reopened)))))))))

(deftest a-missing-parent-fails-even-when-the-head-matches
  (with-bare
    (fn [dir private a]
      (let [s (exclusive private)
            broken (incomplete-commit! dir a)
            merge-id (git dir "commit-tree" (git dir "mktree") "-p" a "-p" broken "-m" "merge")]
        (p/retain! s "merge" merge-id)
        (is (= ::gv/failed (outcome #(p/publish! s a merge-id))))
        (is (= a (p/checkpoint-id s)))
        (update-ref! dir a merge-id)
        (is (= ::gv/failed (outcome #(p/includes-checkpoint? s merge-id merge-id))))
        (is (= ::gv/failed (outcome #(exclusive private))))))))

(deftest recheck-history-and-object-storage-before-publication
  (with-bare
    (fn [dir private a]
      (let [s (exclusive private)
            [b _] (p/write-at! s "edit" a #(revision! % "edit"))]
        (git dir "update-ref" (str "refs/replace/" a) b)
        (is (= :history (:why (failure #(exclusive private)))))
        (is (= :history (:why (failure #(p/publish! s a b)))))
        (git dir "update-ref" "-d" (str "refs/replace/" a) b)
        (git dir "config" "--local" "remote.fixture.promisor" "true")
        (is (= :partial-clone (:why (failure #(p/publish! s a b)))))
        (git dir "config" "--local" "--unset" "remote.fixture.promisor")
        (spit (io/file dir "shallow") (str a "\n"))
        (is (= :shallow (:why (failure #(p/publish! s a b)))))
        (is (= a (p/checkpoint-id s)))))))

(deftest an-intervening-ancestor-invalidates-even-a-fast-forward
  (with-bare
    (fn [dir private a]
      (let [s (exclusive private)
            [b _] (p/write-at! s "one" a #(revision! % "one"))
            [c _] (p/write-at! s "two" b #(revision! % "two"))
            run #'gv/run
            real-run @run]
        ;; Step exactly between validation and update-ref's atomic decision.
        (with-redefs-fn {run (fn [path args & opts]
                               (when (= "update-ref" (first args))
                                 (is (zero? (:exit (real-run dir ["update-ref" "refs/heads/main" b a] nil)))))
                               (real-run path args (first opts)))}
          #(is (= ::p/stale-head (outcome (fn [] (p/publish! s a c))))))
        (is (= b (p/checkpoint-id s)))))))

(defn exercise-publication [check]
  (with-bare
    (fn [dir private a]
      (let [s (exclusive private)
            [b _] (p/write-at! s "b" a #(revision! % "1"))
            [c _] (p/write-at! s "c" b #(revision! % "2"))]
        (try
          (check s [a b c] #(git dir "rev-parse" "refs/heads/main")
                 #(is (= (str %) (git dir "show" "refs/heads/main:a"))))
          (finally (p/release! s ["b" "c"])))))))

(deftest complete-history-requires-all-trees-and-blobs
  (doseq [entry ["040000 tree" "100644 blob"]]
    (with-bare
      (fn [dir private a]
        ;; Pack the base with bitmaps and index both real commits in Git's
        ;; commit graph. The prepared tree refers to an absent child.
        (git dir "config" "--local" "pack.useBitmaps" "true")
        (git dir "config" "--local" "core.commitGraph" "true")
        (git dir "repack" "-adb")
        (let [s (exclusive private)
              missing (apply str (repeat (count a) "f"))
              input (str entry " " missing "\tentry\n")
              tree (#'gv/run dir ["mktree" "--missing"] {:in input})
              b (git dir "commit-tree" (:out tree) "-p" a "-m" "incomplete")]
          (is (zero? (:exit tree)))
          (p/retain! s "review" b)
          (git dir "commit-graph" "write" "--reachable")
          (is (= ::gv/failed (outcome #(p/publish! s a b))) entry)
          (is (= a (p/checkpoint-id s)))
          (is (= ::gv/failed (outcome #(p/includes-checkpoint? s b b))) entry)
          (update-ref! dir a b)
          (is (= ::gv/failed (outcome #(exclusive private))) entry))))))

(deftest a-private-hold-has-one-canonical-scope
  (with-bare
    (fn [dir private a]
      (git dir "update-ref" "refs/heads/other" a)
      (let [s (exclusive private)
            other (p/with-checkpoints (g/create dir {:initial-branch "other"}))
            [b _] (p/write-at! other "review" a #(revision! % "reviewed"))]
        (is (= :unprotected (:why (failure #(p/publish! s a b)))))
        (is (= #{"review"} (p/root-names other)))
        (is (empty? (p/root-names s)))
        (p/retain! s "review" b)
        (doseq [changed [(assoc s :current-branch "other")
                         (assoc s :worktrees-dir (str dir "-other"))
                         (assoc s :repo-path (str dir "-different"))]]
          (is (false? (p/supports-conditional-publication? changed)))
          (is (= :scope (:why (failure #(p/publish! changed a b)))))
          (is (= :scope (:why (failure #(p/includes-checkpoint? changed a b))))))
        (is (= a (p/checkpoint-id s)))
        (is (= b (p/publish! s a b)))
        (is (= a (p/checkpoint-id other)))
        (p/release! s ["review"])
        (is (= #{"review"} (p/root-names other)))))))
