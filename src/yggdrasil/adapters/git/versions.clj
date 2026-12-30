(ns yggdrasil.adapters.git.versions
  "GitSystem checkpoint operations. Each private root is a ref outside refs/heads.
   Reads receive {:dir :commit} for Git object queries. Use the supplied commit
   and the git helper, never the files or current HEAD of the caller's checkout.
   Writes receive a temporary detached worktree. Commit everything before returning.
   Git's normal commit scope applies, including filters, ignored files and gitlinks.

   Use a complete local repository. Exclude concurrent pruning, automatic GC
   and maintenance while versions are in use. Reserve the adapter's private
   refs and worktree directory exclusively for these operations. Reopen with
   the same :worktrees option to recover after a process exits.

   Publication is opt-in with {:publication :exclusive-bare}. It requires a
   dedicated bare repository whose branches are never checked out, deleted,
   reset, renamed or retargeted. The host excludes all other ref writers
   and protects complete history through recovery. See WORLD_ADAPTERS.md."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [yggdrasil.protocols :as p])
  (:import [java.io File]
           [java.nio.file Files LinkOption Path]
           [java.nio.file.attribute FileAttribute PosixFilePermission]
           [java.util Base64]))

(set! *warn-on-reflection* true)

(defn- wait-for! "Until `process` has ended, whatever happens to this thread (V9)." [^Process process]
  (loop [interrupted? false]
    (if (try (.waitFor process) true (catch InterruptedException _ false))
      (when interrupted? (.interrupt (Thread/currentThread)))
      (recur true))))

(defn- with-temporary "Calls `f` with a new directory, which is removed afterwards." [f]
  (let [dir (.toFile (Files/createTempDirectory "yggdrasil-git" (make-array FileAttribute 0)))]
    (try (f dir) (finally (run! #(.delete ^File %) (reverse (file-seq dir)))))))

(defn- run
  "Runs Git, with the input `:in` and the index `:index` if given, and returns {:exit :out :err}.
   It has ended when this returns or throws: it is not killed, since what it started would go
   on. All its streams are files, so that it never waits for this thread, nor ends because
   this thread has failed."
  ([dir args] (run dir args nil))
  ([dir args {:keys [in index]}]
   (with-temporary
     (fn [tmp]
       (let [[in-file out err] (map #(io/file tmp %) ["in" "out" "err"])
             ;; a repository's configuration must not hide or leave out files
             command (into ["git" "--no-replace-objects" "-c" "gc.auto=0" "-c" "maintenance.auto=false" "-c" "core.ignoreStat=false" "-c" "core.sparseCheckout=false" "-C" (str dir)] args)
             _ (spit in-file (str in))
             builder (doto (ProcessBuilder. ^java.util.List command)
                       (.redirectInput ^File in-file)
                       (.redirectOutput ^File out)
                       (.redirectError ^File err))
             ;; Git resolves this after -C changes directory. The JVM's
             ;; java.io.tmpdir can be relative to the caller instead.
             _ (when index (.put (.environment builder) "GIT_INDEX_FILE" (.getAbsolutePath (io/file index))))
             process (.start builder)]
         (wait-for! process)
         {:exit (.exitValue process) :out (str/trim (slurp out)) :err (str/trim (slurp err))})))))

(defn- check [args {:keys [exit out err]}]
  (if (= 0 exit)
    out
    (throw (ex-info (str "git " (first args) " failed: " err) {:type ::failed :args (vec args) :exit exit}))))

(defn git "The output of `git args…` in `dir`, trimmed. Throws if it fails." [dir & args] (check args (run dir args)))
(defn- git? [dir & args] (zero? (:exit (run dir args))))

(defn- object-types
  "What Git finds under the names `objects`: a type, or nil if there is nothing. Throws if it
   cannot tell: it reports an object that it may not read as missing, and complains beside it."
  [dir objects]
  (let [args ["cat-file" "--batch-check=%(objecttype)"]
        {:keys [err] :as result} (run dir args {:in (str/join "\n" objects)})
        types (map #(when-not (str/ends-with? % " missing") %) (str/split-lines (check args result)))]
    (when-not (or (every? some? types) (= "" err)) (check args (assoc result :exit :unreadable)))
    types))

(defn- require-commit! [dir width version]
  (when-not (and (string? version)
                 (= width (count version))
                 (re-matches #"[0-9a-f]+" version)
                 (= ["commit"] (object-types dir [version])))
    (throw (p/gone version))))

(defn- incomplete? "Whether Git finds that something in the commit is missing." [dir version]
  (let [{:keys [exit out]} (run dir ["rev-list" "--objects" "--no-walk" "--missing=print" version])
        suspects (when (= 0 exit) (keep #(second (re-matches #"\?(\S+).*" %)) (str/split-lines out)))]
    (boolean (and (seq suspects) (try (some nil? (object-types dir suspects)) (catch clojure.lang.ExceptionInfo _ false))))))

;; Git reads the entries of all worktrees when it adds or removes one, and fails on one
;; that is half made. Files are written outside the lock.
(def ^:private worktrees-lock (Object.))

(defn- add-worktree! [dir path base settings]
  (locking worktrees-lock
    (git dir "worktree" "add" "-q" "--no-checkout" "--detach" (str path) base))
  (apply git path (concat settings ["reset" "-q" "--hard" base])))

(defn- remove-worktrees! [dir paths]
  ;; A killed worker can leave a registered worktree whose files have gone.
  ;; Reconcile the registry too, and never recursively delete an unrelated path.
  (locking worktrees-lock
    (let [registered (into #{} (keep #(when (str/starts-with? % "worktree ") (subs % 9)))
                           (str/split (git dir "worktree" "list" "--porcelain" "-z") #"\x00"))]
      (doseq [^File path paths]
        (cond
          (registered (str path))
          (git dir "worktree" "remove" "--force" "--force" (str path))
          (.exists path)
          (throw (ex-info "Unrecognized private worktree" {:type ::unknown-worktree :path (str path)})))))))

(defn- stored-modes [^Path path] (set (Files/getPosixFilePermissions path (make-array LinkOption 0))))
(defn- keeps-modes?
  "Whether the file system stores that its owner can execute `path`, and that not. It can store
   it and yet execute no file, or show every file as one that can be executed."
  [^Path path]
  (let [stored #(stored-modes path)
        keeps? (fn [permissions] (Files/setPosixFilePermissions path permissions) (= permissions (stored)))]
    (and (keeps? (conj (stored) PosixFilePermission/OWNER_EXECUTE))
         (keeps? (disj (stored) PosixFilePermission/OWNER_EXECUTE)))))

(defn- file-settings
  "Settings by which Git sees all of a file that the file system of `dir` has, whatever the
   repository says: whether it can be executed, and whether it is a symbolic link."
  [dir]
  (.mkdirs (io/file dir))
  (let [probe (File/createTempFile "probe" nil (io/file dir)) link (io/file dir (str (.getName probe) ".link"))
        can? (fn [f] (try (boolean (f)) (catch Exception _ false)))
        modes? (can? #(keeps-modes? (.toPath probe)))
        links? (can? #(Files/createSymbolicLink (.toPath link) (.toPath probe) (make-array FileAttribute 0)))]
    (.delete link) (.delete probe)
    (cond-> [] modes? (into ["-c" "core.fileMode=true"]) links? (into ["-c" "core.symlinks=true"]))))

(defn- changed?
  "Whether the worktree at `path` has anything that is not committed. Its own index knows what
   is staged, but can be told to pass over changed files; a new `index` of the commit cannot."
  [path settings index]
  (let [args (concat settings ["-c" "core.ignoreCase=false" "-c" "core.fsmonitor=false" "-c" "core.untrackedCache=false"
                               "status" "--porcelain" "--untracked-files=all" "--ignore-submodules=none"])]
    (not= "" (check args (run path args {:index index})))))

(defn- branch-head [dir ref]
  ;; Match the whole ref. A prefix may also name branches beneath it.
  (let [args ["for-each-ref" "--format=%(refname) %(objecttype) %(objectname) %(symref)" ref]
        {:keys [err] :as result} (run dir args)
        [_ kind oid other] (some #(when (= ref (first %)) %)
                                 (map #(str/split % #" ") (str/split-lines (check args result))))]
    (when-not (if kind (= "commit" kind) (str/blank? err))
      (check args (assoc result :exit :no-commit)))
    (when other
      (throw (p/unsupported :symbolic "Canonical ref is symbolic" {:ref ref :target other})))
    oid))

(defn- verify-write! [path settings base version]
  (let [refuse! (fn [why message] (throw (p/incomplete why message {:before base :after version})))]
    (when-not (= 1 (:exit (run path ["symbolic-ref" "-q" "HEAD"])))
      (refuse! :head "The writer must stay on its detached HEAD"))
    ;; The worktree index sees uncommitted staged entries. A fresh index
    ;; also catches files masked by skip-worktree or assume-unchanged bits.
    (when (or (changed? path settings nil)
              (with-temporary
                (fn [tmp]
                  (let [index (io/file tmp "index")]
                    (check ["read-tree"] (run path ["read-tree" version] {:index index}))
                    (changed? path settings index)))))
      (refuse! :uncommitted "The worktree has uncommitted files"))
    (when-not (git? path "merge-base" "--is-ancestor" base version)
      (refuse! :history "The result lost its base"))))

(defn checkpoint-id [{:keys [dir canonical]}]
  (branch-head dir (str "refs/heads/" canonical)))

(defn with-checkpoint [{:keys [dir width]} version f]
  (require-commit! dir width version)
  (try (f {:dir dir :repo-path dir :commit version})
       (catch Throwable t
         (throw (if (incomplete? dir version) (p/gone version t) t)))))

(defn retain! [{:keys [prefix dir width worktrees]} root version]
  (let [ref (str prefix (p/check-root! root))]
    (when (.exists (io/file worktrees root))
      (throw (ex-info "Private worktree path already exists" {:type ::p/root-exists :root root})))
    (try (require-commit! dir width version)
         (catch Exception e
           ;; A missing base does not confer ownership of an existing ref.
           (if (git? dir "show-ref" "--verify" "--quiet" ref)
             (throw (ex-info "Private Git root already exists" {:type ::p/root-exists :root root} e))
             (throw e))))
    ;; The all-zero old value reserves the name without replacement.
    ;; Only classify an acknowledged refusal as a collision. Loss of a
    ;; process result leaves cleanup owed by the caller.
    (let [args ["update-ref" "--no-deref" ref version (apply str (repeat width "0"))]
          result (run dir args)]
      (when-not (zero? (:exit result))
        (if (git? dir "show-ref" "--verify" "--quiet" ref)
          (throw (ex-info "Private Git root already exists" {:type ::p/root-exists :root root}))
          (check args result))))
    nil))

(defn write-at! [{:keys [dir prefix worktrees] :as this} root base f]
  ;; Reserve the recovery locator before the first worktree operation.
  (retain! this root base)
  (let [path (io/file worktrees root)
        settings (file-settings worktrees)]
    (try
      (add-worktree! dir path base settings)
      (let [value (try (f (str path))
                       (catch clojure.lang.ExceptionInfo e
                         ;; A nested failure cannot disclaim this attempt's root.
                         (if (= ::p/root-exists (:type (ex-data e)))
                           (throw (ex-info "Write callback failed" {:type ::callback-failed} e))
                           (throw e))))
            version (git path "rev-parse" "--verify" "HEAD^{commit}")]
        (verify-write! path settings base version)
        (git dir "update-ref" "--no-deref" (str prefix root) version base)
        [version value])
      (finally (remove-worktrees! dir [path])))))

(declare root-names)

(defn release! [{:keys [dir prefix worktrees] :as this} roots]
  ;; The ref precedes worktree creation and is removed last. A retry
  ;; after its disappearance must never remove a newly reused path.
  (let [requested (into #{} (map p/check-root!) roots)
        names (filterv requested (root-names this))]
    (when (seq names)
      (remove-worktrees! dir (map #(io/file worktrees %) names))
      (let [args ["update-ref" "--no-deref" "--stdin"]]
        (check args (run dir args {:in (apply str (map #(str "delete " prefix % "\n") names))})))))
  nil)

(defn root-names [{:keys [dir prefix]}]
  (let [args ["for-each-ref" "--format=%(refname)" prefix]
        {:keys [err] :as result} (run dir args)
        refs (check args result)]
    (when-not (str/blank? err)
      (check args (assoc result :exit :incomplete-inventory)))
    (into #{} (comp (remove str/blank?) (map #(p/check-root! (subs % (count prefix)))))
          (str/split-lines refs))))

(def ^:private selecting
  ["GIT_DIR" "GIT_WORK_TREE" "GIT_INDEX_FILE" "GIT_COMMON_DIR" "GIT_OBJECT_DIRECTORY" "GIT_ALTERNATE_OBJECT_DIRECTORIES" "GIT_NAMESPACE"])
(defn- environment [name] (System/getenv name))

(defn- check-repository! [dir common]
  (when (.exists (io/file common "objects" "info" "alternates"))
    (throw (p/unsupported :alternates "Shared object stores can be pruned independently" {})))
  (let [args ["config" "--get-regexp" "^(extensions\\.partialclone|remote\\..*\\.promisor)$"]
        result (run dir args)]
    (case (long (:exit result))
      1 nil
      0 (throw (p/unsupported :partial-clone "A partial clone can lack required objects" {}))
      (check args result)))
  (when (= "true" (git dir "rev-parse" "--is-shallow-repository"))
    (throw (p/unsupported :shallow "A shallow clone omits history" {}))))

(defn- exclusive-head!
  "Check facts observable now. The host must exclude namespace changes,
   external writers, checkouts and collection continuously through recovery."
  [{:keys [dir canonical] :as config}]
  (when-not (= "true" (git dir "rev-parse" "--is-bare-repository"))
    (throw (p/unsupported :bare "Publication requires a dedicated bare repository" {})))
  (when (or (.exists (io/file dir "info" "grafts"))
            (environment "GIT_REPLACE_REF_BASE")
            (environment "GIT_GRAFT_FILE")
            (environment "GIT_SHALLOW_FILE")
            (not (str/blank? (git dir "for-each-ref" "--count=1" "--format=%(refname)" "refs/replace/"))))
    (throw (p/unsupported :history "Publication requires the original commit graph" {})))
  (let [entries (locking worktrees-lock (git dir "worktree" "list" "--porcelain" "-z"))]
    (when (some #(str/starts-with? % "branch ") (str/split entries #"\x00"))
      (throw (p/unsupported :checkout "Only detached worktrees are allowed" {}))))
  (or (checkpoint-id config)
      (throw (p/unsupported :missing-head "The publication branch must already exist" {:branch canonical}))))

(defn- complete-history! [{:keys [dir width]} & tips]
  (doseq [tip (distinct tips)] (require-commit! dir width tip))
  ;; An ancestry query can stop at a positive match or prune a side branch.
  ;; Validate object connectivity separately, including at equality.
  (apply git dir "-c" "core.commitGraph=false" "rev-list" "--objects" "--quiet" "--missing=error" tips))

(defn- includes? [dir head id]
  (let [args ["-c" "core.commitGraph=false" "merge-base" "--is-ancestor" id head]
        result (run dir args)]
    (case (long (:exit result))
      0 true
      1 false
      (check args result))))

(defn publication-supported? [system]
  (boolean (when (::p/scope system)
             (try (= :exclusive-bare (:publication (p/checkpoint-config system)))
                  (catch clojure.lang.ExceptionInfo _ false)))))

(defn- publication-head! [{:keys [dir publication] :as config}]
  (when-not (= :exclusive-bare publication)
    (throw (p/unsupported :conditional-publication "Git publication requires explicit exclusive ownership" {})))
  (check-repository! dir dir)
  (exclusive-head! config))

(defn includes-checkpoint? [{:keys [dir] :as config} head id]
  (publication-head! config)
  (complete-history! config head id)
  (includes? dir head id))

(defn- check-protected! [{:keys [dir prefix]} prepared]
  ;; A private root holds the reviewed result through the decision. The
  ;; caller must keep that hold until the outcome has been reconciled.
  (let [refs (git dir "for-each-ref" "--points-at" prepared "--format=%(objectname) %(symref)" prefix)]
    (when-not (some #(= prepared (str/trim %)) (str/split-lines refs))
      (throw (p/incomplete :unprotected "Expected a private ref at the prepared commit"
                           {:prepared prepared})))))

(defn- stale [expected prepared actual]
  (ex-info "The canonical Git head changed"
           {:type ::p/stale-head :expected expected :actual actual :prepared prepared}))

(defn publish! [{:keys [dir canonical width] :as config} expected prepared]
  (let [head (publication-head! config)]
    (require-commit! dir width expected)
    (when-not (= expected head)
      (throw (stale expected prepared head)))
    (complete-history! config prepared)
    (when-not (includes? dir prepared expected)
      (throw (p/incomplete :history "The reviewed commit does not descend from the expected head"
                           {:expected expected :prepared prepared})))
    (when-not (= expected prepared)
      (check-protected! config prepared))
    ;; The native compare under the ref lock decides, even for a no-op.
    (let [args ["update-ref" "--no-deref" (str "refs/heads/" canonical) prepared expected]
          result (run dir args)]
      (when-not (zero? (:exit result))
        ;; A different head that excludes this result proves non-installation
        ;; under the host's monotone history. Otherwise keep the failure
        ;; uncertain, in particular if the process lost its success reply.
        (let [now (publication-head! config)]
          (when-not (= expected now)
            (complete-history! config now prepared)
            (when-not (includes? dir now prepared)
              (throw (stale expected prepared now))))
          (check args result))))
    prepared))

(defn configure [{:keys [repo-path current-branch]} {:keys [worktrees publication] :as opts}]
  (when-let [unknown (seq (keys (dissoc opts :worktrees :publication)))]
    (throw (p/unsupported :options "Unknown Git version options" {:keys unknown})))
  (when-not (or (keyword? current-branch) (string? current-branch))
    (throw (p/unsupported :invalid-ref "Expected a canonical branch" {:branch current-branch})))
  (when-let [names (seq (filter environment selecting))]
    (throw (p/unsupported :environment "The environment selects a repository" {:names (vec names)})))
  (let [dir (.getCanonicalPath (io/file repo-path))
        common (.getCanonicalPath (io/file (git dir "rev-parse" "--path-format=absolute" "--git-common-dir")))
        canonical (if (keyword? current-branch) (subs (str current-branch) 1) current-branch)
        scope (.encodeToString (.withoutPadding (Base64/getUrlEncoder)) (.getBytes ^String canonical "UTF-8"))
        width (case (git dir "rev-parse" "--show-object-format") "sha1" 40 "sha256" 64)]
    (when-not (git? dir "check-ref-format" (str "refs/heads/" canonical))
      (throw (p/unsupported :invalid-ref "Invalid canonical branch" {:branch canonical})))
    (check-repository! dir common)
    (let [config {:key [:git common canonical]
                  :canonical canonical :width width :dir dir
                  :prefix (str "refs/yggdrasil/versions/" scope "/")
                  :worktrees (.getCanonicalFile (io/file (or worktrees (io/file common "yggdrasil-worktrees")) scope))}]
      (if-not (contains? opts :publication)
        config
        (do
          (when-not (= :exclusive-bare publication)
            (throw (p/unsupported :options "Expected :exclusive-bare for publication" {})))
          (when-not (= dir common)
            (throw (p/unsupported :bare "Open the dedicated bare repository itself" {})))
          (complete-history! config (exclusive-head! config))
          (assoc config :publication publication))))))
