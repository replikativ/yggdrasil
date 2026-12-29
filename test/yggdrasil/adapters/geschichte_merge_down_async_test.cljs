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
