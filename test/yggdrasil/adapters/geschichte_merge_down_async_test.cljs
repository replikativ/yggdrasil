(ns yggdrasil.adapters.geschichte-merge-down-async-test
  "`merge-down!` of Geschichte overlays through real Node channel/CPS IO. The JVM
   suite (geschichte_test.clj) covers the cases; this covers the asynchronous path."
  (:require [cljs.test :refer-macros [is testing]]
            [clojure.string :as str]
            [datahike.api :as d]
            [geschichte.bytes :as bytes]
            [geschichte.query :as query]
            [geschichte.repo :as repo]
            [is.simm.partial-cps.async :refer-macros [async]]
            [is.simm.partial-cps.core-async :as ca]
            [yggdrasil.adapters.geschichte :as gy]
            [yggdrasil.protocols :as p]
            [yggdrasil.test-async :refer-macros [deftest-async <?]]))

(defn- commit-file! [conn path content]
  (async
   (<? (repo/write! conn path (bytes/utf8 content)))
   (<? (repo/stage-all! conn))
   (:geschichte.commit/id (<? (repo/commit! conn {:message (str path " " content)})))))

(defn- new-repo []
  (async
   (let [cfg {:store {:backend :memory :id (random-uuid)}
              :keep-history? true :commit-graph? true :schema-flexibility :write}]
     (<? (ca/chan->cps (d/create-database cfg)))
     (let [conn (<? (ca/chan->cps (d/connect cfg {:sync? false})))]
       (<? (repo/init! conn))
       (<? (commit-file! conn "base.txt" "base"))
       conn))))

(defn- log-messages [conn]
  (set (map :geschichte.commit/message (repo/log conn {:limit 100}))))

(defn- text-at [conn path]
  (async (bytes/decode-utf8 (<? (repo/read conn path)))))

(defn- logical-view [conn]
  (let [db @conn]
    {:refs (query/refs db) :current (query/current-ref db) :work (query/worktree db)
     :index (query/stage db) :pending (:geschichte.repo/merge-parent (query/repository db))}))

(deftest-async a-forced-merge-down-keeps-the-parent-s-commits-on-node
  (let [conn   (<? (new-repo))
        child  (<? (p/overlay (gy/create conn) {}))
        fork   (gy/connection child)
        _      (<? (commit-file! conn "base.txt" "parent"))
        _      (<? (commit-file! conn "parent.txt" "parent"))
        before (logical-view conn)]
    (<? (p/merge-down! child {:force? true}))
    (is (= before (logical-view conn)) "an overlay without commits changes nothing")
    (<? (commit-file! fork "base.txt" "fork"))
    (let [refusal (try (<? (p/merge-down! child {})) nil (catch :default e e))]
      (is (= :geschichte/merge-conflict (:type (ex-data refusal))))
      (is (= before (logical-view conn))))
    (<? (p/merge-down! child {:force? true :message "forced"}))
    (is (= #{"base.txt base" "base.txt parent" "parent.txt parent" "base.txt fork" "forced"}
           (log-messages conn)))
    (let [base (<? (text-at conn "base.txt")) parent (<? (text-at conn "parent.txt"))]
      (is (= ["fork" "parent"] [base parent])))
    (<? (p/discard! child))))

(deftest-async a-merge-down-that-fails-leaves-nothing-behind-on-node
  (let [conn   (<? (new-repo))
        child  (<? (p/overlay (gy/create conn) {}))
        fork   (gy/connection child)
        _      (<? (commit-file! conn "parent.txt" "parent"))
        _      (<? (commit-file! fork "fork.txt" "fork"))
        before (logical-view conn)
        ;; the merge is prepared in the parent; then its commit is refused
        error  (try (<? (p/merge-down! child {:message ""})) nil (catch :default e e))]
    (is (str/includes? (str (ex-message error)) "must not be blank"))
    (is (= before (logical-view conn)))
    (<? (p/merge-down! child))
    (is (= #{"base.txt base" "parent.txt parent" "fork.txt fork" "Merge workspace :main"}
           (log-messages conn)))
    (is (= #{"refs/heads/main"} (set (keys (repo/refs conn)))))
    (<? (p/discard! child))))

(deftest-async merging-down-another-ref-leaves-the-current-one-alone-on-node
  (let [conn (<? (new-repo))
        _    (<? (repo/create-ref! conn "refs/heads/feature" (repo/head-commit conn)))
        child (<? (p/overlay (gy/create conn) {}))
        fork (gy/connection child)
        _    (<? (repo/checkout! fork "feature"))
        _    (<? (commit-file! conn "main.txt" "main"))
        tip  (<? (commit-file! fork "feature.txt" "feature"))
        before (logical-view conn)]
    (<? (p/merge-down! child))
    (testing "only feature moved"
      (is (= (assoc-in before [:refs "refs/heads/feature"] tip) (logical-view conn))))
    (<? (p/discard! child))))

(defn- refusal-of [child opts]
  (async (try (<? (p/merge-down! child opts)) nil
              (catch :default e (select-keys (ex-data e) [:type :paths])))))

(defn- refused [& paths]
  {:type :geschichte/uncommitted-changes :paths (vec paths)})

(deftest-async an-overlay-with-uncommitted-files-is-not-merged-down-on-node
  (let [conn   (<? (new-repo))
        child  (<? (p/overlay (gy/create conn) {}))
        fork   (gy/connection child)
        before (logical-view conn)]
    (<? (repo/write! fork "new.txt" (bytes/utf8 "new")))
    (testing "an overlay without commits"
      (is (= (refused "new.txt") (<? (refusal-of child {})))))
    (<? (commit-file! fork "new.txt" "new"))
    (<? (repo/remove! fork "base.txt"))
    (testing "a deletion after a commit that would fast-forward, forced or not"
      (is (= (refused "base.txt") (<? (refusal-of child {}))))
      (is (= (refused "base.txt") (<? (refusal-of child {:force? true})))))
    (is (= before (logical-view conn)))
    (<? (commit-file! conn "parent.txt" "parent"))
    (let [diverged (logical-view conn)]
      (is (= (refused "base.txt") (<? (refusal-of child {}))) "diverged")
      (is (= diverged (logical-view conn))))
    (<? (repo/stage-all! fork))
    (<? (repo/commit! fork {:message "delete base.txt"}))
    (<? (p/merge-down! child {}))
    (is (= ["new.txt" "parent.txt"] (repo/files conn)) "committed, it merges")
    (<? (p/discard! child))))

(deftest-async inherited-uncommitted-files-refuse-a-merge-once-changed-on-node
  (let [conn (<? (new-repo))
        _    (<? (repo/write! conn "inherited.txt" (bytes/utf8 "parent")))
        _    (<? (repo/write! conn "base.txt" (bytes/utf8 "parent")))
        child (<? (p/overlay (gy/create conn) {}))
        fork (gy/connection child)]
    (is (str/includes? (str (ex-message (try (<? (p/merge-down! child {})) nil (catch :default e e))))
                       "dirty parent"))
    (<? (repo/stage-all! conn))
    (<? (repo/commit! conn {:message "the parent's files"}))
    (let [before (logical-view conn)]
      (<? (p/merge-down! child {}))
      (is (= before (logical-view conn)) "untouched, they are the parent's")
      (<? (repo/write! fork "inherited.txt" (bytes/utf8 "overlay")))
      (is (= (refused "inherited.txt") (<? (refusal-of child {}))))
      (is (= before (logical-view conn))))
    (<? (p/discard! child))))
