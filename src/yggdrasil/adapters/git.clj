(ns yggdrasil.adapters.git
  "Git adapter for Yggdrasil protocols.

  Uses git worktrees for concurrent branch access — each branch gets its own
  working directory and index, so operations on different branches don't
  conflict. Supports both orchestrator mode (yggdrasil drives git) and
  observer mode (external git operations detected via polling watcher)."
  (:require [yggdrasil.protocols :as p]
            [yggdrasil.adapters.git.versions :as cp]
            [yggdrasil.types :as t]
            [yggdrasil.fressian :as yf]
            [yggdrasil.watcher :as w]
            [clojure.java.shell :refer [sh]]
            [clojure.string :as str]
            [clojure.set :as set])
  (:import [yggdrasil.types GitDiff])
  (:import [java.util.concurrent.locks ReentrantLock]))

(def checkpoint-git "Run Git inside a checkpoint read or write callback." cp/git)

(defn- git
  "Run a git command in the given directory. Returns trimmed stdout on success."
  [dir & args]
  (let [result (apply sh "git" "-C" dir args)]
    (if (zero? (:exit result))
      (str/trim (:out result))
      (throw (ex-info (str "git error: " (str/trim (:err result)))
                      {:args (vec args) :exit (:exit result) :err (:err result)})))))

(defn- git-ok?
  "Run a git command, return true if exit 0, false otherwise."
  [dir & args]
  (zero? (:exit (apply sh "git" "-C" dir args))))

(defn- existing-commits [dir ids]
  (if (seq ids)
    (into #{} (keep (fn [line]
                      (let [[oid type] (str/split line #" ")]
                        (when (= "commit" type) oid))))
          (str/split-lines (git dir "cat-file" "--batch-check=%(objectname) %(objecttype)"
                                :in (str (str/join "\n" ids) "\n"))))
    #{}))

(defn- git-lines
  "Run git command, return output as vector of lines."
  [dir & args]
  (let [out (apply git dir args)]
    (if (str/blank? out) [] (str/split-lines out))))

(defn- branch-path
  "Get the working directory for a branch.
   Main branch lives at repo-path, others in worktrees-dir."
  [repo-path worktrees-dir branch-name]
  (if (= branch-name "main")
    repo-path
    (str worktrees-dir "/" branch-name)))

(defn- current-wt
  "Get the worktree path for the current branch."
  [repo-path worktrees-dir current-branch]
  (branch-path repo-path worktrees-dir current-branch))

(defn- head-sha
  "Get HEAD sha for a worktree directory."
  [wt-path]
  (try (git wt-path "rev-parse" "HEAD")
       (catch Exception _ nil)))

(defn- branch-list
  "List all branches in the repo."
  [repo-path]
  (try (git-lines repo-path "branch" "--list" "--format=%(refname:short)")
       (catch Exception _ [])))

(defn- get-lock!
  "Get or create a lock for a branch."
  [branch-locks branch-name]
  (locking branch-locks
    (if-let [l (get @branch-locks branch-name)]
      l
      (let [l (ReentrantLock.)]
        (swap! branch-locks assoc branch-name l)
        l))))

(defn- with-branch-lock*
  "Execute f while holding the lock for branch-name."
  [branch-locks branch-name f]
  (let [^ReentrantLock l (get-lock! branch-locks branch-name)]
    (.lock l)
    (try (f)
         (finally (.unlock l)))))

(defmacro ^:private with-branch-lock
  [branch-locks branch-name & body]
  `(with-branch-lock* ~branch-locks ~branch-name (fn [] ~@body)))

(defn- poll-fn
  "Poll function for git watcher. Detects new commits, branch changes,
   and external checkout operations (for observer mode).
   Note: Does not mutate system state - only emits events."
  [repo-path worktrees-dir current-branch last-state]
  (let [;; Detect external branch switches on the main worktree
        actual-branch (try (git repo-path "rev-parse" "--abbrev-ref" "HEAD")
                           (catch Exception _ "main"))
        ;; Use actual branch from git (may differ from system's current-branch)
        wt (current-wt repo-path worktrees-dir actual-branch)
        current-head (head-sha wt)
        current-branches (set (branch-list repo-path))
        prev-head (:head last-state)
        prev-branches (or (:branches last-state) #{})
        prev-branch (:branch last-state)
        events (cond-> []
                 (and current-head (not= current-head prev-head))
                 (conj {:type :commit
                        :snapshot-id current-head
                        :branch actual-branch
                        :timestamp (System/currentTimeMillis)})

                 (and prev-branch (not= actual-branch prev-branch))
                 (conj {:type :checkout
                        :branch actual-branch
                        :timestamp (System/currentTimeMillis)})

                 true
                 (into (for [b (set/difference current-branches prev-branches)]
                         {:type :branch-created
                          :branch b
                          :timestamp (System/currentTimeMillis)}))

                 true
                 (into (for [b (set/difference prev-branches current-branches)]
                         {:type :branch-deleted
                          :branch b
                          :timestamp (System/currentTimeMillis)})))]
    {:state {:head current-head
             :branches current-branches
             :branch actual-branch}
     :events events}))

;; ============================================================
;; GitOverlay — worktree branch fork (Overlayable)
;; ============================================================
;; git is VERSIONED: its overlay is a native branch fork (its own worktree).
;; `overlay` branches+checks-out a fresh overlay branch (a new worktree) as the
;; writable system; `merge-down!` merges it back; `discard!` deletes the branch +
;; worktree. (Same separate-record pattern as datahike; `local-writes` holds the
;; forked system so the uniform `overlay-system` accessor works.)

;; `mode` is always :frozen — git can't do live fall-through across worktrees; a
;; `:following` request degrades to :frozen + manual `advance!` (git merge main).
(defrecord GitOverlay [parent local-writes fork-branch parent-branch mode base-snapshot]
  p/Overlayable
  (base-ref [_] base-snapshot)
  (peek-parent [_] parent)
  (peek-parent [_ _] parent)
  (overlay-writes [_] (p/diff parent base-snapshot (p/snapshot-id @local-writes)))

  (advance! [ov] (p/advance! ov nil))
  (advance! [ov _] (reset! local-writes (p/merge! @local-writes parent-branch)) ov)

  (merge-down! [ov] (p/merge-down! ov nil))
  (merge-down! [_ _] (-> parent (p/checkout parent-branch) (p/merge! fork-branch)))

  (discard! [_] (p/delete-branch! parent fork-branch) nil)
  (discard! [_ _] (p/delete-branch! parent fork-branch) nil))

(defrecord GitSystem [repo-path worktrees-dir current-branch
                      system-name watcher-state branch-locks]
  p/SystemIdentity
  (system-id [_] (or system-name (str "git:" repo-path)))
  (system-type [_] :git)
  (capabilities [this]
    (assoc (t/->Capabilities true true true true true true true true true)
           :checkpoints true :retainable true :isolated-writes true
           :conditional-publication (cp/publication-supported? this)
           :snapshot-overlay true))

  p/Checkpointable
  (-checkpoint-config [this opts] (cp/configure this opts))
  (checkpoint-key [this] (:key (p/checkpoint-config this)))
  (checkpoint-id [this] (cp/checkpoint-id (p/checkpoint-config this)))
  (with-checkpoint [this id f] (cp/with-checkpoint (p/checkpoint-config this) id f))

  p/Retainable
  (retain! [this root id] (cp/retain! (p/checkpoint-config this) root id))
  (release! [this roots] (cp/release! (p/checkpoint-config this) roots))
  (root-names [this] (cp/root-names (p/checkpoint-config this)))

  p/IsolatedWrites
  (write-at! [this root base f] (cp/write-at! (p/checkpoint-config this) root base f))

  p/ConditionalPublication
  (publish! [this expected prepared] (cp/publish! (p/checkpoint-config this) expected prepared))
  (includes-checkpoint? [this head id] (cp/includes-checkpoint? (p/checkpoint-config this) head id))

  p/Snapshotable
  (snapshot-id [_]
    (let [wt (current-wt repo-path worktrees-dir current-branch)]
      (head-sha wt)))

  (parent-ids [_]
    (let [wt (current-wt repo-path worktrees-dir current-branch)
          out (try (git wt "log" "-1" "--format=%P" "HEAD")
                   (catch Exception _ ""))]
      (if (str/blank? out)
        #{}
        (set (str/split out #" ")))))

  (as-of [this snap-id] (p/as-of this snap-id nil))
  (as-of [_ snap-id _opts]
    ;; A descriptor must name a fixed, existing commit even if a ref moves later.
    {:repo-path repo-path
     :commit (git repo-path "rev-parse" "--verify" "--end-of-options"
                  (str snap-id "^{commit}"))})

  (snapshot-meta [this snap-id] (p/snapshot-meta this snap-id nil))
  (snapshot-meta [_ snap-id _opts]
    (let [format "%H%n%P%n%an <%ae>%n%at%n%s"
          lines (try (git-lines repo-path "log" "-1" (str "--format=" format) (str snap-id))
                     (catch Exception _ []))]
      (when (>= (count lines) 5)
        {:snapshot-id (nth lines 0)
         :parent-ids (if (str/blank? (nth lines 1))
                       #{}
                       (set (str/split (nth lines 1) #" ")))
         :author (nth lines 2)
         :timestamp (nth lines 3)
         :message (nth lines 4)})))

  p/Branchable
  (branches [this] (p/branches this nil))
  (branches [_ _opts]
    (let [listed (set (map keyword (branch-list repo-path)))
          current-kw (keyword current-branch)]
      (conj listed current-kw)))

  (current-branch [_]
    (keyword current-branch))

  (branch! [this name]
    (let [branch-str (clojure.core/name name)
          wt-path (branch-path repo-path worktrees-dir branch-str)
          source-wt (current-wt repo-path worktrees-dir current-branch)]
      ;; Create worktree for the new branch from current branch's HEAD
      (git source-wt "worktree" "add" "-b" branch-str wt-path)
      ;; Ensure entries dir exists
      (.mkdirs (java.io.File. (str wt-path "/entries")))
      this))

  (branch! [this name from] (p/branch! this name from nil))
  (branch! [this name from _opts]
    (let [branch-str (clojure.core/name name)
          wt-path (branch-path repo-path worktrees-dir branch-str)]
      ;; Create worktree from a specific commit
      (git repo-path "worktree" "add" "-b" branch-str wt-path (str from))
      (.mkdirs (java.io.File. (str wt-path "/entries")))
      this))

  (delete-branch! [this name] (p/delete-branch! this name nil))
  (delete-branch! [this name _opts]
    (let [branch-str (clojure.core/name name)
          wt-path (branch-path repo-path worktrees-dir branch-str)]
      ;; Remove worktree first, then the branch
      (git repo-path "worktree" "remove" "--force" wt-path)
      (git repo-path "branch" "-D" branch-str)
      this))

  (checkout [this name] (p/checkout this name nil))
  (checkout [_ name _opts]
    (let [branch-str (clojure.core/name name)
          wt-path (branch-path repo-path worktrees-dir branch-str)]
      ;; Verify the worktree exists
      (when-not (.exists (java.io.File. wt-path))
        (throw (ex-info (str "Branch worktree not found: " branch-str)
                        {:branch branch-str :path wt-path})))
      ;; Return NEW GitSystem with updated branch (value semantics)
      ;; This enables fork-safe usage where each fork gets independent state
      (->GitSystem repo-path worktrees-dir
                   branch-str  ; Plain value, not atom
                   system-name watcher-state branch-locks)))

  p/Graphable
  (history [this] (p/history this {}))
  (history [_ opts]
    (let [wt (current-wt repo-path worktrees-dir current-branch)
          args (cond-> ["log" "--format=%H"]
                 (:limit opts) (conj (str "-" (:limit opts)))
                 (:since opts) (conj (str (:since opts) "..HEAD")))]
      (apply git-lines wt args)))

  (ancestors [this snap-id] (p/ancestors this snap-id nil))
  (ancestors [_ snap-id _opts]
    (let [all (git-lines repo-path "rev-list" (str snap-id))]
      (vec (rest all))))

  (ancestor? [this a b] (p/ancestor? this a b nil))
  (ancestor? [_ a b _opts]
    (git-ok? repo-path "merge-base" "--is-ancestor" (str a) (str b)))

  (common-ancestor [this a b] (p/common-ancestor this a b nil))
  (common-ancestor [_ a b _opts]
    (try
      (git repo-path "merge-base" (str a) (str b))
      (catch Exception _ nil)))

  (commit-graph [this] (p/commit-graph this nil))
  (commit-graph [this _opts]
    (let [all-commits (git-lines repo-path "rev-list" "--all")
          nodes (into {}
                      (for [c all-commits]
                        (let [meta (p/snapshot-meta this c)]
                          [c {:parent-ids (or (:parent-ids meta) #{})
                              :meta (dissoc meta :snapshot-id :parent-ids)}])))
          branch-heads (into {}
                             (for [b (p/branches this)]
                               [b (git repo-path "rev-parse" (clojure.core/name b))]))]
      {:nodes nodes
       :branches branch-heads
       :roots (set (filter #(empty? (get-in nodes [% :parent-ids])) all-commits))}))

  (commit-info [this snap-id] (p/commit-info this snap-id nil))
  (commit-info [this snap-id _opts]
    (when-let [meta (p/snapshot-meta this snap-id)]
      (dissoc meta :snapshot-id)))

  p/Mergeable
  (merge! [this source] (p/merge! this source {}))
  (merge! [this source opts]
    (let [branch-name (if (keyword? source)
                        (clojure.core/name source)
                        (str source))
          wt (current-wt repo-path worktrees-dir current-branch)
          msg (or (:message opts) (str "Merge " branch-name))
          args (concat ["merge" "--no-edit" "-m" msg] [branch-name])]
      (with-branch-lock branch-locks current-branch
        (apply git wt args))
      this))

  (conflicts [this a b] (p/conflicts this a b nil))
  (conflicts [_ a b _opts]
    (let [base (try (git repo-path "merge-base" (str a) (str b))
                    (catch Exception _ nil))]
      (if base
        (let [result (sh "git" "-C" repo-path "merge-tree" base (str a) (str b))]
          (if (zero? (:exit result))
            []
            [{:path [:merge-tree] :base base :ours (str a) :theirs (str b)}]))
        [])))

  (diff [this a b] (p/diff this a b nil))
  (diff [_ a b _opts]
    (let [a-str (str a) b-str (str b)]
      (t/->GitDiff
       a-str
       b-str
       (try (git repo-path "diff" "--stat" a-str b-str) (catch Exception _ ""))
       (try (git repo-path "diff" "-p" a-str b-str) (catch Exception _ ""))
       (try (->> (git-lines repo-path "diff" "--name-status" a-str b-str)
                 (mapv (fn [line]
                         (let [[status path] (str/split line #"\t" 2)]
                           {:status (case status "A" :added "M" :modified "D" :deleted status)
                            :path path}))))
            (catch Exception _ [])))))

  p/Watchable
  (watch! [this callback] (p/watch! this callback {}))
  (watch! [_ callback opts]
    (let [interval (or (:poll-interval-ms opts) 1000)
          watch-id (str (java.util.UUID/randomUUID))]
      (w/add-callback! watcher-state watch-id callback)
      (w/start-polling! watcher-state
                        (partial poll-fn repo-path worktrees-dir current-branch)
                        interval)
      watch-id))

  (unwatch! [this watch-id] (p/unwatch! this watch-id nil))
  (unwatch! [_ watch-id _opts]
    (w/remove-callback! watcher-state watch-id))

  p/Addressable
  (working-path [_]
    (branch-path repo-path worktrees-dir current-branch))

  p/Committable
  (commit! [this] (p/commit! this nil nil))
  (commit! [this message] (p/commit! this message nil))
  (commit! [this message _opts]
    (let [wt (current-wt repo-path worktrees-dir current-branch)]
      (with-branch-lock branch-locks current-branch
        (git wt "add" "-A")
        (git wt "commit" "-m" (or message "") "--allow-empty"))
      this))

  p/Overlayable
  ;; native worktree branch fork: branch+checkout a fresh overlay branch (its own
  ;; worktree) as the writable system; `merge-down!` merges it back, `discard!`
  ;; deletes branch + worktree.
  (overlay [this opts]
    (let [historical? (contains? opts :snapshot)
          _ (when (and historical? (contains? opts :mode)
                       (not= :frozen (:mode opts)))
              (throw (ex-info "Historical Git overlays require frozen mode"
                              {:type :yggdrasil/invalid-historical-mode})))
          requested (if historical? (:snapshot opts) (p/snapshot-id this))
          _ (when-not (or (string? requested) (keyword? requested))
              (throw (ex-info "Invalid Git historical snapshot"
                              {:type :yggdrasil/invalid-snapshot})))
          ;; Resolve a moving ref to its immutable commit BEFORE allocating.
          base (git repo-path "rev-parse" "--verify" "--end-of-options"
                    (str (if (keyword? requested) (name requested) requested) "^{commit}"))
          pbranch (p/current-branch this)
          fbranch (keyword (str "overlay-" (random-uuid)))]
      (try
        (p/branch! this fbranch base)
        (catch Throwable error
          (throw (ex-info "Git overlay allocation did not acknowledge completion"
                          {:type :yggdrasil/overlay-allocation-uncertain
                           :branch fbranch :snapshot base}
                          error))))
      (try
        ;; :following still degrades to :frozen for ordinary overlays.
        (->GitOverlay this (atom (p/checkout this fbranch))
                      fbranch pbranch :frozen base)
        (catch Throwable error
          (try
            (p/delete-branch! this fbranch)
            (catch Throwable cleanup
              (.addSuppressed error cleanup)
              (throw (ex-info "Git overlay cleanup did not acknowledge completion"
                              {:type :yggdrasil/overlay-cleanup-uncertain
                               :branch fbranch :snapshot base}
                              error))))
          (throw error)))))

  p/SweepContract
  (sweep-input [_] :retain-ids)

  p/GarbageCollectable
  (gc-roots [_]
    ;; All branch HEADs are GC roots
    (->> (branch-list repo-path)
         (map (fn [b]
                (let [wt (branch-path repo-path worktrees-dir b)]
                  (head-sha wt))))
         (remove nil?)
         set))

  (gc-sweep! [this snapshot-ids] (p/gc-sweep! this snapshot-ids nil))
  (gc-sweep! [_ retain-ids opts]
    (let [loose #(some->> (git repo-path "count-objects" "-v")
                          (re-find #"count: (\d+)") second Long/parseLong)
          before (loose)]
      (if (:dry-run? opts)
        {:system-id system-name :dry-run? true :loose-objects before}
        (let [prefix (str "refs/yggdrasil/gc/" (random-uuid) "/")
              pins (atom [])
              targets (into #{} (filter #(and (string? %) (re-matches #"(?:[0-9a-f]{40}|[0-9a-f]{64})" %)))
                            (:candidate-ids opts))
              candidates (existing-commits repo-path targets)
              grace (:grace-period-ms opts)
              horizon (when grace
                        (if (zero? grace) "now"
                            (.format (java.text.SimpleDateFormat. "yyyy-MM-dd'T'HH:mm:ss")
                                     (java.util.Date. (- (System/currentTimeMillis) grace)))))]
          (try
            (doseq [[i id] (map-indexed vector retain-ids)]
              (let [ref (str prefix i)]
                (git repo-path "update-ref" ref id)
                (swap! pins conj ref)))
            (when horizon
              (git repo-path "reflog" "expire" (str "--expire=" horizon) "--all"))
            (apply git repo-path "gc" (when horizon [(str "--prune=" horizon)]))
            (let [pruned-loose (- before (loose))
                  missing (set/difference targets (existing-commits repo-path targets))]
              {:system-id system-name :pruned-loose pruned-loose
               :deleted-snapshot-ids (set/intersection missing candidates)
               :already-absent-snapshot-ids (set/difference missing candidates)})
            (finally
              (doseq [ref @pins] (git repo-path "update-ref" "-d" ref)))))))))

(defn create
  "Create a Git adapter for an existing repository with worktree support.
   (create \"/path/to/repo\")
   (create \"/path/to/repo\" {:system-name \"my-repo\"})

   The worktrees-dir defaults to <repo-path>-worktrees."
  ([repo-path] (create repo-path {}))
  ([repo-path opts]
   (let [wt-dir (or (:worktrees-dir opts) (str repo-path "-worktrees"))]
     (.mkdirs (java.io.File. wt-dir))
     (->GitSystem repo-path wt-dir
                  (or (:initial-branch opts) "main")
                  (:system-name opts)
                  (w/create-watcher-state)
                  (atom {})))))

(defn init!
  "Initialize a new git repo at path and return a GitSystem.
   Creates the directory and runs git init. No initial commit is made
   so that the first user commit is the true root commit.
   Additional branches will use worktrees in <path>-worktrees/."
  ([path] (init! path {}))
  ([path opts]
   (let [dir (java.io.File. path)]
     (.mkdirs dir)
     (git path "init" "--initial-branch=main")
     (git path "config" "user.email" "yggdrasil@test")
     (git path "config" "user.name" "Yggdrasil")
     ;; Create entries directory (for data ops)
     (.mkdirs (java.io.File. (str path "/entries")))
     (create path opts))))

(defn prune-orphan-branches!
  "Delete every branch of `git-sys` (and its worktree) for which `(orphan? name)`
   returns truthy — EXCEPT the current branch. A GC primitive for abandoned fork
   branches whose live handle is gone after a crash/restart: the CALLER's predicate
   decides orphan-ness (e.g. matches a fork-naming convention AND is absent from a
   live registry AND past a TTL). Returns the vector of deleted branch names.
   Best-effort: a branch that fails to delete is skipped, not fatal."
  [git-sys orphan?]
  (let [cur (name (p/current-branch git-sys))]
    (->> (p/branches git-sys)
         (map name)
         (filter (fn [b] (and (not= b cur) (orphan? b))))
         (reduce (fn [acc b]
                   (if (try (p/delete-branch! git-sys b) true (catch Throwable _ false))
                     (conj acc b) acc))
                 []))))

;; Register Git with the system value codec — the EXTERNAL-system flavor. There is no
;; konserve store and no PSS: the data lives in the git repo. So the serialized form is
;; the external IDENTITY (repo-path + branch), and reconstruct RECONNECTS via `create`
;; (fresh watcher-state + branch-locks). resolve-storage is unused (the ref is self-
;; contained); a RELOCATABLE repo-path would resolve through the fn-registry, the
;; external analog of PSS's storage-id. The same shape fits iceberg/zfs/btrfs/ipfs/…:
;; project the external snapshot ref + identity, reconstruct reconnects.
(yf/register-system!
 :git GitSystem
 (fn [{:keys [repo-path worktrees-dir current-branch system-name]}]
   {:repo-path repo-path :worktrees-dir worktrees-dir
    :current-branch current-branch :system-name system-name})
 (fn [blob _storage _opts]
   (create (:repo-path blob) {:worktrees-dir  (:worktrees-dir blob)
                              :initial-branch (:current-branch blob)
                              :system-name    (:system-name blob)})))
