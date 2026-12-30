(ns yggdrasil.adapters.datahike-test
  "Graphable regression tests for the Datahike adapter.

   These methods were previously untested, which let a type bug survive:
   walk-history collected commit-ids as UUID objects while every consumer
   (ancestor?, common-ancestor, commit-graph) compared with (str …), so a UUID
   never matched its own string in a set lookup and common-ancestor always
   returned nil — silently breaking fork merge-base derivation."
  (:require [clojure.set :as set]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [datahike.api :as d]
            [datahike.versioning :as dv]
            [datahike.writing :as dw]
            [yggdrasil.adapters.datahike :as dha]
            [yggdrasil.adapters.cleanup-test-support :as cleanup-test]
            [yggdrasil.adapters.datahike-cleanup :as cleanup]
            [yggdrasil.convergent.overlay :as ovl]
            [yggdrasil.hooks :as hooks]
            [yggdrasil.protocols :as p]
            [yggdrasil.registry :as reg]
            [yggdrasil.workspace :as ws]))

(def ^:dynamic *conn* nil)
(def ^:dynamic *cfg* nil)

(defn with-mem-db [f]
  (let [cfg {:store {:backend :memory :id (random-uuid)}
             :keep-history?      true
             :schema-flexibility :read}]
    (d/create-database cfg)
    (binding [*cfg* cfg *conn* (d/connect cfg)]
      (try (f)
           (finally (d/release *conn*) (d/delete-database cfg))))))

(use-fixtures :each with-mem-db)

(defn- historical-note-ids [conn]
  (set (d/q '[:find [?id ...] :where [_ :historical/id ?id]] @conn)))

(defn- seed-historical-notes! []
  (d/transact *conn* [{:db/ident :historical/id :db/valueType :db.type/string
                       :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}])
  (d/transact *conn* [{:historical/id "A"}]))

(defn- historical-child-config? [cfg]
  (and (= (:store (:config @*conn*)) (:store cfg))
       (keyword? (:branch cfg))
       (str/starts-with? (name (:branch cfg)) "overlay-")))

(deftest historical-datahike-overlay-owns-exact-branch-and-immutable-base
  (seed-historical-notes!)
  (let [sys (dha/create *conn*)
        a (p/snapshot-id sys)]
    (d/transact *conn* [{:historical/id "C"}])
    (let [c (p/snapshot-id sys)
          branches (p/branches sys)
          ov (p/overlay sys {:snapshot a :mode :frozen})
          child (ovl/overlay-system ov)
          owned (p/current-branch child)]
      (try
        (is (true? (:snapshot-overlay (p/capabilities sys))))
        (is (= a (p/snapshot-id child) (p/base-ref ov)))
        (is (= c (p/snapshot-id sys)))
        (is (= #{"A"} (historical-note-ids (:conn child))))
        (is (= #{"A" "C"} (historical-note-ids *conn*)))
        (let [nested (p/overlay child {:snapshot a})]
          (try
            (is (not= owned (p/current-branch (ovl/overlay-system nested))))
            (is (= a (p/base-ref nested)))
            (finally (p/discard! nested))))
        (d/transact (:conn child) [{:historical/id "child"}])
        (d/transact *conn* [{:historical/id "D"}])
        (is (= a (p/base-ref ov)))
        (is (= a (:from (p/overlay-writes ov))))
        (is (seq (:added (p/overlay-writes ov))))
        (is (= #{"A" "C" "D"} (historical-note-ids *conn*)))
        (let [merged (p/merge-down! ov)]
          (is (= #{"A" "C" "D" "child"}
                 (historical-note-ids (:conn merged))))
          (is (identical? *conn* (:conn merged)) "Merge acquires no unowned checkout lease"))
        (finally (p/discard! ov)))
      (is (= branches (p/branches sys))))))

(deftest historical-datahike-overlay-validates-before-allocation-and-retains-uncertain-checkout
  (seed-historical-notes!)
  (let [sys (dha/create *conn*)
        a (p/snapshot-id sys)
        before (p/branches sys)
        failed-branch (atom nil)
        held (atom nil)
        entered (atom 0)
        connect d/connect]
    (is (thrown? Exception (p/overlay sys {:snapshot (str (random-uuid))})))
    (is (thrown? Exception (p/overlay sys {:snapshot a :mode :following})))
    (is (= before (p/branches sys)))
    (try
      (let [error (try
                    (with-redefs [d/connect (fn [cfg & args]
                                              (if (historical-child-config? cfg)
                                                (do (swap! entered inc)
                                                    (reset! failed-branch (:branch cfg))
                                                    (throw (ex-info "injected checkout" {})))
                                                (apply connect cfg args)))]
                      (p/overlay sys {:snapshot a}))
                    nil
                    (catch Exception error error))]
        (reset! held (cleanup-test/owner-of error))
        (is (= :yggdrasil/overlay-connection-uncertain (:type (ex-data error))))
        (is (= 1 @entered))
        (is (= "injected checkout" (ex-message (ex-cause error))))
        (is (= @failed-branch (:branch (ex-data error))))
        (is (= (conj before @failed-branch) (p/branches sys)))
        (is (= a (p/snapshot-id sys))))
      ;; This injection proves no native checkout was attempted. Production may
      ;; not infer that from an arbitrary checkout exception.
      (finally (when @held (cleanup-test/dispose-known! @held))))))

(deftest historical-datahike-overlay-lost-checkout-ack-retains-live-connection-locator
  (seed-historical-notes!)
  (let [sys (dha/create *conn*)
        a (p/snapshot-id sys)
        before (p/branches sys)
        connect d/connect
        created (atom nil)
        held (atom nil)
        entered (atom 0)]
    (try
      (let [error (try
                    (with-redefs [d/connect (fn [cfg & args]
                                              (let [conn (apply connect cfg args)]
                                                (if (historical-child-config? cfg)
                                                  (do (swap! entered inc)
                                                      (reset! created conn)
                                                      (throw (ex-info "checkout ACK lost" {})))
                                                  conn)))]
                      (p/overlay sys {:snapshot a}))
                    nil
                    (catch Exception error error))
            child (dha/create @created)
            branch (p/current-branch child)]
        (reset! held (cleanup-test/owner-of error))
        (is (= :yggdrasil/overlay-connection-uncertain (:type (ex-data error))))
        (is (= 1 @entered))
        (is (= "checkout ACK lost" (ex-message (ex-cause error))))
        (is (= branch (:branch (ex-data error))))
        (is (= (conj before branch) (p/branches sys)))
        (is (= a (p/snapshot-id sys)))
        (d/transact (:conn child) [{:historical/id "still-live"}])
        (is (= #{"A" "still-live"} (historical-note-ids (:conn child))))
        (is (= #{"A"} (historical-note-ids *conn*))))
      (finally
        ;; Recovery here is test-owned: the injection retained the exact native
        ;; handle independently, unlike the failed constructor.
        (when @held (cleanup-test/dispose-known! @held @created))))))

(deftest historical-datahike-overlay-cleanup-failure-retains-owned-resource-identity
  (seed-historical-notes!)
  (let [sys (dha/create *conn*)
        a (p/snapshot-id sys)
        owned (atom nil)
        held (atom nil)
        snapshot-failures (atom 0)
        cleanup-failures (atom 0)
        commit-id @#'dha/commit-id-of]
    (try
      (let [error (try
                    (with-redefs-fn
                      {#'dha/commit-id-of (fn [db]
                                            (if (historical-child-config? (:config db))
                                              (do (swap! snapshot-failures inc)
                                                  (reset! owned (get-in db [:config :branch]))
                                                  (throw (ex-info "post-checkout failure" {})))
                                              (commit-id db)))
                       #'dv/delete-branch! (fn [& _]
                                             (swap! cleanup-failures inc)
                                             (throw (ex-info "cleanup failed" {})))}
                      #(p/overlay sys {:snapshot a}))
                    nil
                    (catch Exception error error))]
        (reset! held (cleanup-test/owner-of error))
        (is (= :yggdrasil/overlay-cleanup-uncertain (:type (ex-data error))))
        (is (= 1 @snapshot-failures @cleanup-failures))
        (is (= @owned (:branch (ex-data error))))
        (is (contains? (p/branches sys) @owned))
        (is (= a (p/snapshot-id sys))))
      (finally
        (when @held (cleanup-test/dispose-known! @held))))))

(deftest datahike-overlay-discard-releases-creation-owned-connection-before-branch-removal
  (seed-historical-notes!)
  (let [sys (dha/create *conn*)
        a (p/snapshot-id sys)
        ov (p/overlay sys {:snapshot a})
        child (ovl/overlay-system ov)
        owned (:conn child)
        branch (p/current-branch child)
        release d/release
        observations (atom [])]
    (try
      ;; Re-seating is deliberately public. It cannot transfer cleanup ownership
      ;; to the parent connection or any other writable value.
      (ovl/reseat-overlay! ov sys)
      (with-redefs [d/release (fn [conn & args]
                                (swap! observations conj
                                       {:owned? (identical? owned conn)
                                        :registered? (contains? (p/branches sys) branch)
                                        :parent-head (p/snapshot-id sys)})
                                (apply release conn args))]
        (p/discard! ov))
      (is (= [{:owned? true :registered? true :parent-head a}
              {:owned? false :registered? false :parent-head a}] @observations))
      (is (not (contains? (p/branches sys) branch)))
      (d/transact *conn* [{:historical/id "parent-alive"}])
      (is (= #{"A" "parent-alive"} (historical-note-ids *conn*)))
      (finally
        (when (contains? (p/branches sys) branch)
          (p/discard! ov))))))

(deftest datahike-overlay-discard-release-failure-does-not-delete-owned-branch
  (seed-historical-notes!)
  (let [sys (dha/create *conn*)
        ov (p/overlay sys {:snapshot (p/snapshot-id sys)})
        owned (:conn (ovl/overlay-system ov))
        branch (p/current-branch (ovl/overlay-system ov))
        release d/release]
    (try
      (let [error (try
                    (with-redefs [d/release (fn [conn & args]
                                              (if (identical? owned conn)
                                                (throw (ex-info "release failed" {}))
                                                (apply release conn args)))]
                      (p/discard! ov))
                    nil
                    (catch Exception error error))]
        (is (= :yggdrasil/overlay-cleanup-uncertain (:type (ex-data error))))
        (is (= branch (:branch (ex-data error))))
        (is (contains? (p/branches sys) branch))
        (is (= #{"A"} (historical-note-ids *conn*))))
      (finally (cleanup-test/dispose-known! (:cleanup-owner ov))))))

(deftest datahike-overlay-discard-delete-failure-retains-branch-and-resumes-on-retry
  (seed-historical-notes!)
  (let [sys (dha/create *conn*)
        ov (p/overlay sys {:snapshot (p/snapshot-id sys)})
        branch (p/current-branch (ovl/overlay-system ov))
        owned (:conn (ovl/overlay-system ov))
        release d/release
        released (atom [])
        entered (atom 0)]
    (try
      (with-redefs [d/release (fn [conn & args]
                                (swap! released conj (identical? owned conn))
                                (apply release conn args))]
        (let [error (try
                      (with-redefs [dv/delete-branch! (fn [& _]
                                                        (swap! entered inc)
                                                        (throw (ex-info "delete failed" {})))]
                        (p/discard! ov))
                      nil
                      (catch Exception error error))]
          ;; The registry still names the branch: removal definitely failed.
          (is (= :yggdrasil/overlay-cleanup-failed (:type (ex-data error))))
          (is (= 1 @entered))
          (is (= branch (:branch (ex-data error))))
          (is (contains? (p/branches sys) branch))
          (is (= #{"A"} (historical-note-ids *conn*))))
        (p/discard! ov)
        (is (= [true false] @released) "The retry releases the child no second time"))
      (is (not (contains? (p/branches sys) branch)))
      (is (= :closed (:cleanup-phase (cleanup/info (:cleanup-owner ov)))))
      (finally
        (when-not (= :closed (:cleanup-phase (cleanup/info (:cleanup-owner ov))))
          (cleanup-test/dispose-known! (:cleanup-owner ov)))))))

(deftest durable-commit-hook-emits-a-complete-dag-event
  (let [sys    (dha/create *conn* {:system-name "event-test"})
        events (atom [])
        hook   (hooks/install-commit-hook! nil sys #(swap! events conj %))]
    (try
      (d/transact *conn* [{:note/text "one durable commit"}])
      (let [event (first @events)]
        (is (= 1 (count @events)))
        (is (= :commit (:type event)))
        (is (= (p/system-id sys) (:system-id event)))
        (is (= :datahike (:system-type event)))
        (is (= "db" (:branch event)))
        (is (= "db" (:ref event)))
        (is (= (p/snapshot-id sys) (:snapshot-id event)))
        (is (= (p/parent-ids sys) (:parent-ids event)))
        (is (uuid? (:store-id event)))
        (is (integer? (:max-tx event)))
        (is (= 1 (:tx-count event)))
        (is (true? (:durable? event)))
        (is (not (contains? event :db-before)))
        (is (not (contains? event :db-after)))
        (is (not (contains? event :tx-reports))))
      (finally
        (hooks/remove-commit-hook! nil sys hook)))))

(deftest durable-commit-hooks-have-independent-installation-identities
  (let [sys (dha/create *conn* {:system-name "event-test"})
        first-events (atom [])
        second-events (atom [])
        first-hook (hooks/install-commit-hook! nil sys #(swap! first-events conj %))
        second-hook (hooks/install-commit-hook! nil sys #(swap! second-events conj %))]
    (try
      (is (not= first-hook second-hook))
      (d/transact *conn* [{:note/text "both"}])
      (is (= 1 (count @first-events)))
      (is (= 1 (count @second-events)))
      (hooks/remove-commit-hook! nil sys first-hook)
      (d/transact *conn* [{:note/text "second only"}])
      (is (= 1 (count @first-events)))
      (is (= 2 (count @second-events)))
      (finally
        (hooks/remove-commit-hook! nil sys first-hook)
        (hooks/remove-commit-hook! nil sys second-hook)))))

(deftest manage-reconciles-history-created-before-subscription
  (let [sys (dha/create *conn* {:system-name "event-recovery"})]
    (d/transact *conn* [{:note/text "before one"}])
    (d/transact *conn* [{:note/text "before two"}])
    (let [expected (set (p/history sys))
          workspace (ws/create-workspace)]
      (try
        (ws/manage! workspace sys)
        (let [observed (into #{}
                             (comp (filter #(= (p/system-id sys) (:system-id %)))
                                   (map :snapshot-id))
                             (reg/all-entries (:registry workspace)))]
          (is (set/subset? expected observed)
              "the durable DAG, rather than hook delivery, closes the gap"))
        (finally
          (ws/close! workspace))))))

(deftest history-returns-string-snapshot-ids
  (testing "history/ancestors return STRING snapshot-ids (the protocol type)"
    (let [sys (dha/create *conn* {:system-name "test-db"})]
      (d/transact *conn* [{:note/text "a"}])
      (d/transact *conn* [{:note/text "b"}])
      (let [hist (p/history sys)]
        (is (seq hist) "history is non-empty")
        (is (every? string? hist) "every history entry is a string snapshot-id")
        (is (string? (p/snapshot-id sys)))))))

(deftest graph-metadata-does-not-materialize-writable-dbs
  (testing "history and branch heads are read directly from stored metadata"
    (let [sys (dha/create *conn* {:system-name "test-db"})]
      (d/transact *conn* [{:note/text "a"}])
      (d/transact *conn* [{:note/text "b"}])
      ;; Historical snapshots may carry secondary indexes whose live writer is
      ;; already open on the connection. Reconstructing them through stored->db
      ;; tries to open a second writer and fails on its lock; graph operations
      ;; only need :meta and must never materialize those snapshots at all.
      (with-redefs [dw/stored->db
                    (fn [& _]
                      (throw (ex-info "writable DB reconstruction is forbidden" {})))]
        (is (seq (p/history sys)))
        (is (= #{(p/snapshot-id sys)} (p/gc-roots sys)))
        (is (= (p/snapshot-id sys) (get-in (p/commit-graph sys) [:branches :db])))))))

(deftest sibling-merge-unions-by-identity
  (testing "two SIBLING branches each add an entity from the same base; merging
            both UNIONS them (no entity-id collision clobbering one) — the
            Mannheim/San-Francisco data-loss scenario"
    (let [sys (dha/create *conn* {:system-name "t"})]
      (d/transact *conn* [{:db/ident :note/id   :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                          {:db/ident :note/text :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}])
      (d/transact *conn* [{:note/id "base" :note/text "base"}])
      (p/branch! sys :sib-a)
      (p/branch! sys :sib-b)
      (let [asys (p/checkout sys :sib-a)
            bsys (p/checkout sys :sib-b)]
        ;; both forks allocate "the next entity-id after base" for their note
        (d/transact (:conn asys) [{:note/id "A" :note/text "mannheim"}])
        (d/transact (:conn bsys) [{:note/id "B" :note/text "san-francisco"}])
        (p/merge! sys :sib-a)
        (p/merge! sys :sib-b)
        (let [ids (set (d/q '[:find [?id ...] :where [_ :note/id ?id]] @*conn*))]
          (is (contains? ids "A") "sibling A survived")
          (is (contains? ids "B") "sibling B survived — NOT clobbered by A's merge")
          (is (= #{"base" "A" "B"} ids) "clean union of both siblings"))))))

(deftest merge-resolves-refs-among-co-created-entities
  (testing "a fork adds a NEW entity AND another NEW entity that refs it; merging
            both must resolve the ref intra-tx via shared tempids — not fail on a
            lookup-ref to an entity being upserted in the same tx (the live
            chat-ctx ← ledger/context merge failure)"
    (let [sys (dha/create *conn* {:system-name "t"})]
      (d/transact *conn* [{:db/ident :box/id  :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                          {:db/ident :item/id :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                          {:db/ident :item/box :db/valueType :db.type/ref
                           :db/cardinality :db.cardinality/one}])
      (d/transact *conn* [{:box/id "seed"}])
      (p/branch! sys :feat)
      (let [fsys (p/checkout sys :feat)]
        ;; both NEW in parent: a box and an item pointing at it (like a fork's new
        ;; chat-context + the ledger rows that reference it)
        (d/transact (:conn fsys) [{:box/id "b1"}])
        (d/transact (:conn fsys) [{:item/id "i1" :item/box [:box/id "b1"]}])
        (p/merge! sys :feat)
        (let [db @*conn*]
          (is (= #{"seed" "b1"} (set (d/q '[:find [?id ...] :where [_ :box/id ?id]] db))) "box merged")
          (is (= #{"i1"} (set (d/q '[:find [?id ...] :where [_ :item/id ?id]] db))) "item merged")
          (is (= "b1" (ffirst (d/q '[:find ?bid :where [?i :item/id "i1"] [?i :item/box ?b] [?b :box/id ?bid]] db)))
              "item's ref resolved to the co-created box"))))))

(def document-schema
  [{:db/ident :document/id
    :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one
    :db/unique :db.unique/identity}
   {:db/ident :document/lines
    :db/valueType :db.type/ref
    :db/cardinality :db.cardinality/many
    :db/isComponent true}
   {:db/ident :document/link
    :db/valueType :db.type/ref
    :db/cardinality :db.cardinality/one}
   {:db/ident :line/text
    :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one}
   {:db/ident :line/next
    :db/valueType :db.type/ref
    :db/cardinality :db.cardinality/one}
   {:db/ident :line/tag
    :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one}])

(defn- line-texts [db document-id]
  (set (d/q '[:find [?text ...]
              :in $ ?document-id
              :where
              [?d :document/id ?document-id]
              [?d :document/lines ?line]
              [?line :line/text ?text]]
            db document-id)))

(defn- line-eid [db document-id text]
  (d/q '[:find ?line .
         :in $ ?document-id ?text
         :where
         [?d :document/id ?document-id]
         [?d :document/lines ?line]
         [?line :line/text ?text]]
       db document-id text))

(deftest merge-does-not-replay-inherited-anonymous-audit-rows
  (testing "an unchanged child cannot append fresh copies of sealed parent history"
    (let [sys (dha/create *conn* {:system-name "t"})]
      (d/transact
       *conn*
       [{:db/ident :audit.transaction/id
         :db/valueType :db.type/uuid
         :db/cardinality :db.cardinality/one
         :db/unique :db.unique/identity}
        {:db/ident :audit.posting/transaction
         :db/valueType :db.type/ref
         :db/cardinality :db.cardinality/one}
        {:db/ident :audit.posting/amount
         :db/valueType :db.type/bigdec
         :db/cardinality :db.cardinality/one}
        {:db/ident :note/id
         :db/valueType :db.type/string
         :db/cardinality :db.cardinality/one
         :db/unique :db.unique/identity}])
      (let [transaction-id (random-uuid)]
        ;; Like Kontor, the transaction is identified while its balanced
        ;; postings are deliberately anonymous immutable history.
        (d/transact *conn*
                    [{:audit.transaction/id transaction-id}
                     {:audit.posting/transaction
                      [:audit.transaction/id transaction-id]
                      :audit.posting/amount 1M}
                     {:audit.posting/transaction
                      [:audit.transaction/id transaction-id]
                      :audit.posting/amount -1M}])
        (let [base-postings
              (set (d/q '[:find [?posting ...]
                          :in $ ?transaction-id
                          :where
                          [?tx :audit.transaction/id ?transaction-id]
                          [?posting :audit.posting/transaction ?tx]]
                        @*conn* transaction-id))]
          (p/branch! sys :child)
          (let [child (p/checkout sys :child)]
            ;; Exercise a real merge transaction while leaving the inherited
            ;; audit rows untouched in the source.
            (d/transact (:conn child) [{:note/id "child-output"}])
            (p/merge! sys :child)
            (let [merged-postings
                  (set (d/q '[:find [?posting ...]
                              :in $ ?transaction-id
                              :where
                              [?tx :audit.transaction/id ?transaction-id]
                              [?posting :audit.posting/transaction ?tx]]
                            @*conn* transaction-id))]
              (is (= base-postings merged-postings)
                  "merge preserves the exact inherited anonymous posting identities")
              (is (= #{1M -1M}
                     (set (d/q '[:find [?amount ...]
                                 :in $ ?transaction-id
                                 :where
                                 [?tx :audit.transaction/id ?transaction-id]
                                 [?posting :audit.posting/transaction ?tx]
                                 [?posting :audit.posting/amount ?amount]]
                               @*conn* transaction-id)))
                  "no duplicate posting history is appended"))))))))

(deftest merge-preserves-and-retracts-base-anonymous-components
  (testing "inherited anonymous components use their shared base eid"
    (let [sys (dha/create *conn* {:system-name "t"})]
      (d/transact *conn* document-schema)
      (d/transact *conn* [{:document/id "sealed"
                           :document/lines [{:line/text "debit"}
                                            {:line/text "credit"}]}])
      (p/branch! sys :feature)
      (let [fsys (p/checkout sys :feature)]
        ;; Diverge both heads without changing either inherited component.
        (d/transact (:conn fsys) [{:document/id "fork"}])
        (d/transact *conn* [{:document/id "trunk"}])
        (p/merge! sys :feature)
        (is (= #{"debit" "credit"} (line-texts @*conn* "sealed"))
            "unchanged components are neither duplicated nor lost"))
      (p/branch! sys :delete-line)
      (let [delete-sys (p/checkout sys :delete-line)
            line (line-eid @(:conn delete-sys) "sealed" "debit")]
        (d/transact (:conn delete-sys) [[:db/retractEntity line]])
        (p/merge! sys :delete-line)
        (is (= #{"credit"} (line-texts @*conn* "sealed"))
            "source deletion of an inherited component propagates")))))

(deftest merge-does-not-clobber-target-only-anonymous-changes
  (testing "unchanged source history cannot overwrite or resurrect target data"
    (let [sys (dha/create *conn* {:system-name "t"})]
      (d/transact *conn* document-schema)
      (d/transact *conn* [{:document/id "edited"
                           :document/lines [{:line/text "base-edit"}]}
                          {:document/id "deleted"
                           :document/lines [{:line/text "base-delete"}]}])
      (p/branch! sys :no-op-source)
      (let [source (p/checkout sys :no-op-source)
            edited-line (line-eid @*conn* "edited" "base-edit")
            deleted-line (line-eid @*conn* "deleted" "base-delete")]
        (d/transact (:conn source) [{:document/id "source-unrelated"}])
        (d/transact *conn* [[:db/add edited-line :line/text "target-edit"]
                            [:db/retractEntity deleted-line]])
        (p/merge! sys :no-op-source)
        (is (= #{"target-edit"} (line-texts @*conn* "edited"))
            "target-only edit remains authoritative")
        (is (empty? (line-texts @*conn* "deleted"))
            "target-only deletion is not resurrected")))))

(deftest merge-applies-source-only-anonymous-edit
  (testing "a source change to an inherited anonymous entity lands on target"
    (let [sys (dha/create *conn* {:system-name "t"})]
      (d/transact *conn* document-schema)
      (d/transact *conn* [{:document/id "doc"
                           :document/lines [{:line/text "base"}]}])
      (p/branch! sys :source-edit)
      (let [source (p/checkout sys :source-edit)
            line (line-eid @(:conn source) "doc" "base")]
        (d/transact (:conn source) [[:db/add line :line/text "source-edit"]])
        (p/merge! sys :source-edit)
        (is (= #{"source-edit"} (line-texts @*conn* "doc")))))))

(deftest conflicts-cover-anonymous-edits-and-deletions
  (testing "base eid supplies semantic identity for anonymous 3-way conflicts"
    (let [sys (dha/create *conn* {:system-name "t"})]
      (d/transact *conn* document-schema)
      (d/transact *conn* [{:document/id "edited"
                           :document/lines [{:line/text "base-edit"}]}
                          {:document/id "deleted"
                           :document/lines [{:line/text "base-delete"}]}])
      (let [edit-eid (line-eid @*conn* "edited" "base-edit")
            delete-eid (line-eid @*conn* "deleted" "base-delete")]
        (p/branch! sys :ours)
        (p/branch! sys :theirs)
        (let [ours (p/checkout sys :ours)
              theirs (p/checkout sys :theirs)]
          (d/transact (:conn ours) [[:db/add edit-eid :line/text "ours"]
                                    [:db/retractEntity delete-eid]])
          (d/transact (:conn theirs) [[:db/add edit-eid :line/text "theirs"]
                                      [:db/add delete-eid :line/text "theirs-edit"]])
          (let [conflicts (p/conflicts ours (p/snapshot-id ours)
                                       (p/snapshot-id theirs))
                by-entity (group-by :entity conflicts)]
            (is (= #{[:yggdrasil/base-eid edit-eid]
                     [:yggdrasil/base-eid delete-eid]}
                   (set (keys by-entity))))
            (is (= #{["base-edit" "ours" "theirs"]
                     ["base-delete" nil "theirs-edit"]}
                   (set (map (juxt :base :ours :theirs) conflicts))))))))))

(deftest entity-tombstone-conflicts-with-new-attributes
  (testing "delete-vs-add conflicts for identified and inherited anonymous entities"
    (let [sys (dha/create *conn* {:system-name "t"})]
      (d/transact *conn*
                  (into document-schema
                        [{:db/ident :note/id
                          :db/valueType :db.type/string
                          :db/cardinality :db.cardinality/one
                          :db/unique :db.unique/identity}
                         {:db/ident :note/text
                          :db/valueType :db.type/string
                          :db/cardinality :db.cardinality/one}
                         {:db/ident :note/tag
                          :db/valueType :db.type/string
                          :db/cardinality :db.cardinality/one}]))
      (d/transact *conn*
                  [{:note/id "conflict" :note/text "base"}
                   {:note/id "one-sided-add" :note/text "base"}
                   {:note/id "pure-delete" :note/text "base"}
                   {:document/id "doc"
                    :document/lines [{:line/text "conflict"}
                                     {:line/text "one-sided-add"}
                                     {:line/text "pure-delete"}]}])
      (let [identified-conflict
            (d/q '[:find ?e . :where [?e :note/id "conflict"]] @*conn*)
            identified-delete
            (d/q '[:find ?e . :where [?e :note/id "pure-delete"]] @*conn*)
            anonymous-conflict (line-eid @*conn* "doc" "conflict")
            anonymous-delete (line-eid @*conn* "doc" "pure-delete")]
        (p/branch! sys :deleting)
        (p/branch! sys :modifying)
        (let [deleting (p/checkout sys :deleting)
              modifying (p/checkout sys :modifying)]
          (d/transact (:conn deleting)
                      [[:db/retractEntity identified-conflict]
                       [:db/retractEntity identified-delete]
                       [:db/retractEntity anonymous-conflict]
                       [:db/retractEntity anonymous-delete]
                       {:note/id "one-sided-add" :note/tag "ours-only"}
                       [:db/add (line-eid @(:conn deleting) "doc" "one-sided-add")
                        :line/tag "ours-only"]])
          (d/transact (:conn modifying)
                      [{:note/id "conflict" :note/tag "theirs"}
                       [:db/add anonymous-conflict :line/tag "theirs"]])
          (let [conflicts (p/conflicts deleting (p/snapshot-id deleting)
                                       (p/snapshot-id modifying))]
            (is (= #{[[:note/id "conflict"] :note/tag nil nil "theirs"]
                     [[:yggdrasil/base-eid anonymous-conflict]
                      :line/tag nil nil "theirs"]}
                   (set (map (juxt :entity :attr :base :ours :theirs)
                             conflicts)))
                "new survivor attributes conflict with identified and anonymous tombstones")
            (is (not-any? #(contains? #{[:note/id "one-sided-add"]
                                        [:note/id "pure-delete"]
                                        [:yggdrasil/base-eid anonymous-delete]}
                                      (:entity %))
                          conflicts)
                "ordinary one-sided additions and pure deletions stay conflict-free")))))))

(deftest conflicts-normalize-refs-between-base-anonymous-entities
  (testing "anonymous ref values compare by shared base identity, not Entity object"
    (let [sys (dha/create *conn* {:system-name "t"})]
      (d/transact *conn* document-schema)
      (d/transact *conn* [{:document/id "doc"
                           :document/lines [{:line/text "a"}
                                            {:line/text "b"}
                                            {:line/text "c"}]}])
      (let [a (line-eid @*conn* "doc" "a")
            b (line-eid @*conn* "doc" "b")
            c (line-eid @*conn* "doc" "c")]
        (d/transact *conn* [[:db/add a :line/next b]])
        (p/branch! sys :ours-ref)
        (p/branch! sys :theirs-ref)
        (let [ours (p/checkout sys :ours-ref)
              theirs (p/checkout sys :theirs-ref)]
          (d/transact (:conn ours) [[:db/add a :line/next c]])
          (d/transact (:conn theirs) [[:db/retract a :line/next b]])
          (let [conflict (->> (p/conflicts ours (p/snapshot-id ours)
                                           (p/snapshot-id theirs))
                              (filter #(= :line/next (:attr %)))
                              first)]
            (is (= [:yggdrasil/base-eid a] (:entity conflict)))
            (is (= [:yggdrasil/base-eid b] (:base conflict)))
            (is (= [:yggdrasil/base-eid c] (:ours conflict)))
            (is (nil? (:theirs conflict)))))))))

(deftest new-reference-conflicts-with-concurrent-referent-deletion
  (testing "an incoming edge cannot resurrect its deleted base referent as an empty entity"
    (let [sys (dha/create *conn* {:system-name "t"})]
      (d/transact *conn* document-schema)
      (d/transact *conn* [{:document/id "doc"
                           :document/lines [{:line/text "target"}]}])
      (let [target (line-eid @*conn* "doc" "target")]
        (p/branch! sys :add-reference)
        (p/branch! sys :delete-referent)
        (let [adding (p/checkout sys :add-reference)
              deleting (p/checkout sys :delete-referent)]
          (d/transact (:conn adding)
                      [[:db/add [:document/id "doc"] :document/link target]])
          (d/transact (:conn deleting) [[:db/retractEntity target]])
          (let [forward (p/conflicts adding (p/snapshot-id adding)
                                     (p/snapshot-id deleting))
                reverse (p/conflicts deleting (p/snapshot-id deleting)
                                     (p/snapshot-id adding))
                expected-referent [:yggdrasil/base-eid target]]
            (is (= [{:entity [:document/id "doc"]
                     :attr :document/link
                     :base nil
                     :ours expected-referent
                     :theirs nil
                     :reason :deleted-referent
                     :referent expected-referent}]
                   (filterv #(= :deleted-referent (:reason %)) forward)))
            (is (= [{:entity [:document/id "doc"]
                     :attr :document/link
                     :base nil
                     :ours nil
                     :theirs expected-referent
                     :reason :deleted-referent
                     :referent expected-referent}]
                   (filterv #(= :deleted-referent (:reason %)) reverse)))))))))

(deftest sibling-created-anonymous-components-do-not-collide
  (testing "equal branch-local numeric eids never identify new anonymous values"
    (let [sys (dha/create *conn* {:system-name "t"})]
      (d/transact *conn* document-schema)
      (d/transact *conn* [{:document/id "doc"}])
      (p/branch! sys :left)
      (p/branch! sys :right)
      (let [left (p/checkout sys :left)
            right (p/checkout sys :right)]
        (d/transact (:conn left) [{:document/id "doc"
                                   :document/lines [{:line/text "left"}]}])
        (d/transact (:conn right) [{:document/id "doc"
                                    :document/lines [{:line/text "right"}]}])
        (p/merge! sys :left)
        (p/merge! sys :right)
        (is (= #{"left" "right"} (line-texts @*conn* "doc"))
            "both sibling-created components survive")))))

(deftest merge-ignores-schema-attrs-added-in-fork
  (testing "a fork that registers a new SCHEMA attribute (a tool input schema) must
            not abort the merge — :db/* datoms are schema, not data, and upserting
            them as data resolves a tempid to two schema entities and rolls back"
    (let [sys (dha/create *conn* {:system-name "t"})]
      (d/transact *conn* [{:db/ident :note/id :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                          {:db/ident :note/text :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}])
      (d/transact *conn* [{:note/id "base" :note/text "base"}])
      (p/branch! sys :feat)
      (let [fsys (p/checkout sys :feat)]
        ;; the fork registers a NEW attribute AND writes a note (data)
        (d/transact (:conn fsys) [{:db/ident :note/tag :db/valueType :db.type/string
                                   :db/cardinality :db.cardinality/one}])
        (d/transact (:conn fsys) [{:note/id "n1" :note/text "hi" :note/tag "x"}])
        (p/merge! sys :feat)            ; must not throw
        (let [db @*conn*]
          (is (= #{"base" "n1"} (set (d/q '[:find [?id ...] :where [_ :note/id ?id]] db)))
              "the data note merged despite the fork-added schema attr"))))))

(deftest conflicts-detects-3way-field-clash
  (testing "two branches changing the SAME cardinality-one attr to DIFFERENT
            values = a conflict; one-sided changes are not"
    (let [sys (dha/create *conn* {:system-name "t"})]
      (d/transact *conn* [{:db/ident :note/id   :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                          {:db/ident :note/text :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}])
      (d/transact *conn* [{:note/id "n" :note/text "base"} {:note/id "m" :note/text "m-base"}])
      (p/branch! sys :ours)
      (p/branch! sys :theirs)
      (let [osys (p/checkout sys :ours)
            tsys (p/checkout sys :theirs)]
        ;; both change n's text differently (CONFLICT); only ours changes m (no conflict)
        (d/transact (:conn osys) [{:note/id "n" :note/text "ours-val"}
                                  {:note/id "m" :note/text "m-ours"}])
        (d/transact (:conn tsys) [{:note/id "n" :note/text "theirs-val"}])
        (let [confs (p/conflicts osys (p/snapshot-id osys) (p/snapshot-id tsys))]
          (is (= 1 (count confs)) "exactly one conflict (n's text), not m")
          (let [c (first confs)]
            (is (= [:note/id "n"] (:entity c)))
            (is (= :note/text (:attr c)))
            (is (= "base" (:base c)))
            (is (= "ours-val" (:ours c)))
            (is (= "theirs-val" (:theirs c)))))))))

(deftest identified-entities-use-the-same-three-way-rules
  (testing "target-only changes survive and identity delete-vs-edit conflicts"
    (let [sys (dha/create *conn* {:system-name "t"})]
      (d/transact *conn* [{:db/ident :note/id
                           :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one
                           :db/unique :db.unique/identity}
                          {:db/ident :note/text
                           :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}])
      (d/transact *conn* [{:note/id "target-only" :note/text "base"}
                          {:note/id "delete-edit" :note/text "base-delete"}])
      (p/branch! sys :identity-no-op)
      (let [source (p/checkout sys :identity-no-op)]
        (d/transact (:conn source) [{:note/id "source-unrelated"}])
        (d/transact *conn* [{:note/id "target-only" :note/text "target"}])
        (p/merge! sys :identity-no-op)
        (is (= "target"
               (d/q '[:find ?text .
                      :where [?e :note/id "target-only"]
                      [?e :note/text ?text]] @*conn*))))
      (p/branch! sys :identity-delete)
      (p/branch! sys :identity-edit)
      (let [deleting (p/checkout sys :identity-delete)
            editing (p/checkout sys :identity-edit)
            eid (d/q '[:find ?e . :where [?e :note/id "delete-edit"]]
                     @(:conn deleting))]
        (d/transact (:conn deleting) [[:db/retractEntity eid]])
        (d/transact (:conn editing) [{:note/id "delete-edit"
                                      :note/text "edited"}])
        (is (= [{:entity [:note/id "delete-edit"]
                 :attr :note/text
                 :base "base-delete"
                 :ours nil
                 :theirs "edited"}]
               (filterv #(= :note/text (:attr %))
                        (p/conflicts deleting (p/snapshot-id deleting)
                                     (p/snapshot-id editing)))))))))

(deftest identified-entity-recreation-is-a-semantic-update
  (testing "recreating one identity at a new eid does not retract that identity"
    (let [sys (dha/create *conn* {:system-name "t"})]
      (d/transact *conn* [{:db/ident :note/id
                           :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one
                           :db/unique :db.unique/identity}
                          {:db/ident :note/text
                           :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}])
      (d/transact *conn* [{:note/id "n" :note/text "base"}])
      (p/branch! sys :recreate)
      (let [source (p/checkout sys :recreate)
            old-eid (d/q '[:find ?e . :where [?e :note/id "n"]]
                         @(:conn source))]
        (d/transact (:conn source) [[:db/retractEntity old-eid]])
        (d/transact (:conn source) [{:note/id "n" :note/text "recreated"}])
        (p/merge! sys :recreate)
        (is (= #{["n" "recreated"]}
               (d/q '[:find ?id ?text
                      :where
                      [?e :note/id ?id]
                      [?e :note/text ?text]] @*conn*))
            "semantic lookup remains intact after merge")))))

(deftest split-unique-identities-are-a-structural-conflict
  (testing "one source entity cannot silently merge into two target entities"
    (let [sys (dha/create *conn* {:system-name "t"})]
      (d/transact *conn* [{:db/ident :item/id
                           :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one
                           :db/unique :db.unique/identity}
                          {:db/ident :item/slug
                           :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one
                           :db/unique :db.unique/identity}
                          {:db/ident :item/text
                           :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}])
      (p/branch! sys :unified)
      (p/branch! sys :split)
      (let [unified (p/checkout sys :unified)
            split (p/checkout sys :split)]
        (d/transact (:conn unified)
                    [{:item/id "i" :item/slug "s" :item/text "source"}])
        (d/transact (:conn split)
                    [{:item/id "i"} {:item/slug "s"}])
        (let [forward (p/conflicts unified (p/snapshot-id unified)
                                   (p/snapshot-id split))
              reverse (p/conflicts split (p/snapshot-id split)
                                   (p/snapshot-id unified))
              identity-set #{[:item/id "i"] [:item/slug "s"]}]
          (is (= 1 (count (filter #(= :split-identity (:reason %)) forward))))
          (is (= identity-set
                 (set (:identities
                       (first (filter #(= :split-identity (:reason %))
                                      forward))))))
          (is (= 1 (count (filter #(= :split-identity (:reason %)) reverse))))
          (is (= [identity-set]
                 (:theirs
                  (first (filter #(= :split-identity (:reason %))
                                 reverse))))))))))

(deftest one-sided-additional-identity-is-preserved
  (testing "an unclaimed identity joins the already identified target entity"
    (let [sys (dha/create *conn* {:system-name "t"})]
      (d/transact *conn* [{:db/ident :item/id
                           :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one
                           :db/unique :db.unique/identity}
                          {:db/ident :item/slug
                           :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one
                           :db/unique :db.unique/identity}
                          {:db/ident :item/text
                           :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}])
      (p/branch! sys :source)
      (p/branch! sys :target)
      (let [source (p/checkout sys :source)
            target (p/checkout sys :target)]
        (d/transact (:conn source)
                    [{:item/id "i" :item/slug "s" :item/text "source"}])
        (d/transact (:conn target) [{:item/id "i"}])
        (is (empty? (p/conflicts target (p/snapshot-id target)
                                 (p/snapshot-id source))))
        (p/merge! target :source)
        (is (= {:item/id "i" :item/slug "s" :item/text "source"}
               (d/pull @(:conn target)
                       [:item/id :item/slug :item/text]
                       [:item/id "i"])))))))

(deftest entity-deletion-conflicts-with-cardinality-many-edit
  (testing "delete-vs-many modification cannot leave an orphaned remainder"
    (let [sys (dha/create *conn* {:system-name "t"})]
      (d/transact *conn* [{:db/ident :note/id
                           :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one
                           :db/unique :db.unique/identity}
                          {:db/ident :note/tags
                           :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/many}])
      (d/transact *conn* [{:note/id "n" :note/tags #{"base"}}])
      (p/branch! sys :delete-note)
      (p/branch! sys :edit-tags)
      (let [deleting (p/checkout sys :delete-note)
            editing (p/checkout sys :edit-tags)
            eid (d/q '[:find ?e . :where [?e :note/id "n"]]
                     @(:conn deleting))]
        (d/transact (:conn deleting) [[:db/retractEntity eid]])
        (d/transact (:conn editing) [[:db/add [:note/id "n"]
                                      :note/tags "added"]])
        (is (= [{:entity [:note/id "n"]
                 :attr :note/tags
                 :base #{"base"}
                 :ours nil
                 :theirs #{"base" "added"}}]
               (filterv #(= :note/tags (:attr %))
                        (p/conflicts deleting (p/snapshot-id deleting)
                                     (p/snapshot-id editing)))))))))

(deftest identity-acquisition-does-not-change-an-inherited-ref
  (testing "base identity wins over a unique identity added in one descendant"
    (let [sys (dha/create *conn* {:system-name "t"})]
      (d/transact *conn* [{:db/ident :doc/id
                           :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one
                           :db/unique :db.unique/identity}
                          {:db/ident :doc/link
                           :db/valueType :db.type/ref
                           :db/cardinality :db.cardinality/one}
                          {:db/ident :line/id
                           :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one
                           :db/unique :db.unique/identity}
                          {:db/ident :line/text
                           :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}])
      (let [tx (d/transact *conn* [{:db/id "b" :line/text "b"}
                                   {:db/id "c" :line/text "c"}
                                   {:doc/id "d" :doc/link "b"}])
            b (get (:tempids tx) "b")
            c (get (:tempids tx) "c")]
        (p/branch! sys :gain-identity)
        (p/branch! sys :change-ref)
        (let [ours (p/checkout sys :gain-identity)
              theirs (p/checkout sys :change-ref)]
          (d/transact (:conn ours) [[:db/add b :line/id "B"]])
          (d/transact (:conn theirs) [[:db/add [:doc/id "d"] :doc/link c]])
          (is (empty? (filter #(= :doc/link (:attr %))
                              (p/conflicts ours (p/snapshot-id ours)
                                           (p/snapshot-id theirs))))
              "only the ref-changing branch differs from base"))))))

(deftest common-ancestor-resolves-merge-base
  (testing "common-ancestor finds the fork point across a branch + divergence"
    (let [sys (dha/create *conn* {:system-name "test-db"})]
      ;; two commits on the base branch
      (d/transact *conn* [{:note/text "a"}])
      (d/transact *conn* [{:note/text "b"}])
      (let [base-snap (p/snapshot-id sys)]
        ;; branch off, commit on the branch
        (p/branch! sys :feature)
        (let [fsys (p/checkout sys :feature)]
          (d/transact (:conn fsys) [{:note/text "c-on-feature"}])
          ;; advance the base branch independently (so neither head is the other's ancestor)
          (d/transact *conn* [{:note/text "d-on-base"}])
          (let [parent-snap (p/snapshot-id sys)
                fork-snap   (p/snapshot-id fsys)
                ca          (p/common-ancestor fsys parent-snap fork-snap)]
            (is (string? ca) "common-ancestor returns a string snapshot-id, not nil")
            (is (not= parent-snap fork-snap) "branches actually diverged")
            (is (p/ancestor? fsys ca fork-snap)   "merge-base is an ancestor of the fork")
            (is (p/ancestor? fsys ca parent-snap) "merge-base is an ancestor of the parent")
            ;; the fork point is the base branch's head at branch time (base-snap),
            ;; or an ancestor of it — never a post-fork commit.
            (is (or (= ca base-snap) (p/ancestor? fsys ca base-snap))
                "merge-base is the fork point (or earlier), not a post-fork commit")))))))

(deftest conflicts-survives-gc-of-merge-base
  (testing "when retention GC reclaims the merge-base, conflict detection must NOT
            silently return [] — it falls back to a conservative 2-way check so a
            divergent stale fork still surfaces (never blind-merges)."
    ;; FILE backend: gc-storage needs a flushed index (memory leaves it unflushed).
    (let [dir (str (System/getProperty "java.io.tmpdir") "/ygg-gc-base-" (random-uuid))
          cfg {:store {:backend :file :path dir :id (random-uuid)}
               :keep-history? true :schema-flexibility :read}]
      (d/create-database cfg)
      (let [conn (d/connect cfg)]
        (try
          (let [sys (dha/create conn {:system-name "t"})]
            (d/transact conn [{:db/ident :note/id   :db/valueType :db.type/string
                               :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                              {:db/ident :note/text :db/valueType :db.type/string
                               :db/cardinality :db.cardinality/one}])
            ;; pad history so the fork point is an OLD intermediate commit
            (dotimes [i 30] (d/transact conn [{:note/id "n" :note/text (str "v" i)}]))
            (p/branch! sys :ours)
            (p/branch! sys :theirs)
            (let [osys (p/checkout sys :ours)
                  tsys (p/checkout sys :theirs)]
              (d/transact (:conn osys) [{:note/id "n" :note/text "ours-val"}])
              (d/transact (:conn tsys) [{:note/id "n" :note/text "theirs-val"}])
              ;; base present → precise 3-way = exactly the n clash
              (is (= 1 (count (p/conflicts osys (p/snapshot-id osys) (p/snapshot-id tsys))))
                  "3-way with base present finds exactly the n clash")
              ;; reclaim everything before now (collapses old snapshots incl. fork point)
              @(d/gc-storage conn (java.util.Date.))
              (let [base  (p/common-ancestor osys (p/snapshot-id osys) (p/snapshot-id tsys))
                    confs (p/conflicts osys (p/snapshot-id osys) (p/snapshot-id tsys))]
                (println :BASE-AFTER-GC base :N-CONFS (count confs) :CONFS confs)
                ;; THE INVARIANT (the whole point): the divergence is ALWAYS surfaced —
                ;; never a silent [] that would let the merge gate blind-merge.
                (is (seq confs) "divergence must surface even if the merge-base was GC'd")
                (is (some #(= [:note/id "n"] (:entity %)) confs) "n's clash is flagged"))))
          (finally (d/release conn) (d/delete-database cfg)))))))

(deftest baseless-conflicts-over-flag-conservatively
  (testing "the baseless fallback (used when the merge-base is unavailable) flags
            EVERY card-one attr that differs between the heads — including a
            one-sided change it can't prove is safe — so the merge gate escalates
            rather than blind-merges. Deterministically exercises the path the GC
            test can't (gc-storage keeps live branches' merge-base)."
    (let [sys (dha/create *conn* {:system-name "t"})]
      (d/transact *conn* [{:db/ident :note/id   :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                          {:db/ident :note/text :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}])
      (d/transact *conn* [{:note/id "n" :note/text "base"} {:note/id "m" :note/text "m-base"}])
      (p/branch! sys :ours)
      (p/branch! sys :theirs)
      (let [osys (p/checkout sys :ours)
            tsys (p/checkout sys :theirs)]
        ;; n: both change differently (true clash). m: only ours changes (one-sided).
        (d/transact (:conn osys) [{:note/id "n" :note/text "ours"} {:note/id "m" :note/text "m-ours"}])
        (d/transact (:conn tsys) [{:note/id "n" :note/text "theirs"}])
        (let [baseless (deref #'dha/compute-conflicts-baseless)
              confs    (baseless @(:conn osys) @(:conn tsys))]
          ;; over-flags: BOTH n (real) AND m (one-sided, can't prove safe w/o base)
          (is (= #{[:note/id "n"] [:note/id "m"]} (set (map :entity confs)))
              "flags the real clash AND conservatively the one-sided change")
          (is (every? #(= :unavailable (:base %)) confs)
              "entries tagged :base :unavailable (distinguishable from 3-way)"))))))

(deftest overlay-isolate-and-merge-down
  (testing "datahike overlay = a native branch fork; mutate it in isolation;
            merge-down! 3-way-merges it back into the parent branch"
    (let [sys (dha/create *conn* {:system-name "t"})]
      (d/transact *conn* [{:db/ident :note/id   :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                          {:db/ident :note/text :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}])
      (d/transact *conn* [{:note/id "n1" :note/text "base"}])
      (let [ov     (p/overlay sys {})
            forked (ovl/overlay-system ov)
            fconn  (:conn forked)
            ids    (fn [conn] (set (map first (d/q '[:find ?id :where [?e :note/id ?id]] @conn))))]
        (d/transact fconn [{:note/id "n2" :note/text "fork-only"}])
        (is (= #{"n1"}      (ids (:conn sys))) "parent branch untouched while overlay is open")
        (is (= #{"n1" "n2"} (ids fconn))       "fork branch has the isolated write")
        (let [merged (p/merge-down! ov)]
          (is (= #{"n1" "n2"} (ids (:conn merged)))
              "merge-down! 3-way-merged the fork's n2 into the parent branch"))
        (is (true? (:overlayable (p/capabilities sys))) "datahike advertises :overlayable")))))

(deftest merge-selects-by-identity-not-entity-id
  (testing "a fork's datom must not be dropped because the TARGET happens to hold
            the byte-identical datom for an UNRELATED entity.

            Two branches diverging from one base allocate new entity-ids from the
            SAME counter, so `new entity 8` on the fork and `new entity 8` on
            trunk are different things. Selecting the merge set with
            `(not [$target ?e ?a ?v])` compares those ids across the two dbs, so a
            fork datom silently vanishes whenever the numbers coincide and the
            value is low-cardinality — `:block/order \"a0\"`, a ref to eid 7, an
            amount of 42. merge! still reports :ok.

            The addressing was already identity-based; only the SELECTION was not."
    (let [sys (dha/create *conn* {:system-name "t"})]
      (d/transact *conn* [{:db/ident :leg/id     :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                          {:db/ident :leg/parent :db/valueType :db.type/ref
                           :db/cardinality :db.cardinality/one}
                          {:db/ident :leg/order  :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}
                          {:db/ident :tx/id      :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}])
      (d/transact *conn* [{:tx/id "base"}])
      (p/branch! sys :fork)
      (let [fsys (p/checkout sys :fork)]
        ;; FORK: a parent row and two legs under it, both with the same order key
        (d/transact (:conn fsys) [{:tx/id "F"}])
        (d/transact (:conn fsys) [{:leg/id "F-1" :leg/parent [:tx/id "F"] :leg/order "a0"}
                                  {:leg/id "F-2" :leg/parent [:tx/id "F"] :leg/order "a0"}])
        ;; TRUNK advances concurrently, allocating eids from the same counter and
        ;; writing the same low-cardinality values
        (d/transact *conn* [{:tx/id "T"}])
        (d/transact *conn* [{:leg/id "T-1" :leg/parent [:tx/id "T"] :leg/order "a0"}
                            {:leg/id "T-2" :leg/parent [:tx/id "T"] :leg/order "a0"}])
        (p/merge! sys :fork)
        (let [db  @*conn*
              legs (fn [tx] (set (d/q '[:find [?lid ...] :in $ ?tx :where
                                        [?t :tx/id ?tx] [?l :leg/parent ?t] [?l :leg/id ?lid]]
                                      db tx)))]
          (is (= #{"F" "T" "base"} (set (d/q '[:find [?id ...] :where [_ :tx/id ?id]] db)))
              "both parents present")
          (is (= #{"F-1" "F-2"} (legs "F"))
              "BOTH fork legs kept their parent link — neither dropped by an eid collision")
          (is (= #{"T-1" "T-2"} (legs "T"))
              "trunk's own legs untouched")
          (is (empty? (d/q '[:find [?lid ...] :where
                             [?l :leg/id ?lid] (not [?l :leg/parent _])] db))
              "no orphan legs — a dropped :leg/parent leaves the row unreachable
               from its transaction, invisible to any join-based report"))))))

;; ---------------------------------------------------------------------------
;; A merge costs what the branch changed, not what the database holds.

(def ^:private note-schema
  [{:db/ident :note/id   :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
   {:db/ident :note/text :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one}])

(deftest eav-delta-is-what-two-db-values-do-not-share
  (d/transact *conn* note-schema)
  (d/transact *conn* (mapv (fn [i] {:note/id (str "n" i) :note/text (str "t" i)}) (range 200)))
  (let [base @*conn*
        e7   (d/q '[:find ?e . :where [?e :note/id "n7"]] base)
        e9   (d/q '[:find ?e . :where [?e :note/id "n9"]] base)
        fork (d/db-with base [{:note/id "new" :note/text "added"}
                              {:note/id "n7" :note/text "edited"}
                              [:db/retractEntity e9]])
        strip (fn [xs] (set (remove #(= :db/txInstant (second %)) xs)))
        {:keys [only-a only-b]} (#'dha/eav-delta fork base)]
    (testing "only the fork holds: the new entity, and the edited value"
      (is (some #(= [:note/id "new"] (subvec % 1)) only-a))
      (is (some #(= [:note/text "added"] (subvec % 1)) only-a))
      (is (contains? (strip only-a) [e7 :note/text "edited"]))
      (is (= 3 (count (strip only-a))) "two datoms of the new note, one edited value"))
    (testing "only the base holds: the edited value's old one, and the retracted entity"
      (is (= #{[e7 :note/text "t7"] [e9 :note/id "n9"] [e9 :note/text "t9"]} (strip only-b))))
    (testing "two equal db values share everything"
      (is (= {:only-a [] :only-b []} (#'dha/eav-delta base base))))))

(deftest merge-inspects-what-the-branch-changed
  ;; The identity-aware tests of a merge cost a query or an entity per datom.
  ;; Run over every datom of a database they made a one-row merge take seconds;
  ;; they run over the branch's delta.
  (let [sys (dha/create *conn* {:system-name "t"})]
    (d/transact *conn* note-schema)
    (d/transact *conn* (mapv (fn [i] {:note/id (str "n" i) :note/text (str "t" i)}) (range 500)))
    (p/branch! sys :work)
    (let [wsys (p/checkout sys :work)
          n3   (d/q '[:find ?e . :where [?e :note/id "n3"]] @(:conn wsys))]
      (d/transact (:conn wsys) [{:note/id "new" :note/text "added"}
                                {:note/id "n1" :note/text "edited"}
                                [:db/retractEntity n3]])
      (let [queries (atom 0)
            entities (atom 0)
            q d/q
            entity d/entity]
        (with-redefs [d/q (fn [& args] (swap! queries inc) (apply q args))
                      d/entity (fn [& args] (swap! entities inc) (apply entity args))]
          (p/merge! sys :work))
        (is (< @queries 40) (str @queries " queries for a three-change merge of 500 rows"))
        (is (< @entities 40) (str @entities " entities for a three-change merge of 500 rows")))
      (let [db @*conn*]
        (is (= "added" (d/q '[:find ?t . :where [?e :note/id "new"] [?e :note/text ?t]] db)))
        (is (= "edited" (d/q '[:find ?t . :where [?e :note/id "n1"] [?e :note/text ?t]] db)))
        (is (nil? (d/q '[:find ?e . :where [?e :note/id "n3"]] db)) "the branch's deletion landed")
        (is (= 500 (count (d/q '[:find [?id ...] :where [_ :note/id ?id]] db))))))))

(deftest a-caller-can-supply-the-merge
  (let [sys (dha/create *conn* {:system-name "t"})
        seen (atom nil)]
    (d/transact *conn* note-schema)
    (d/transact *conn* [{:note/id "base" :note/text "base"}])
    (p/branch! sys :work)
    (let [wsys (p/checkout sys :work)]
      (d/transact (:conn wsys) [{:note/id "a" :note/text "from the branch"}
                                {:note/id "b" :note/text "also from the branch"}])
      ;; a merge policy of the caller's: adopt only note "a", rewritten
      (p/merge! sys :work
                {:merge-fn (fn [{:keys [source-db target-db base-db delta] :as ctx}]
                             (reset! seen {:keys (set (keys ctx))
                                           :only-source (set (map #(nth % 2) (:only-source delta)))})
                             (is (some? base-db))
                             (is (some? (d/q '[:find ?e . :where [?e :note/id "a"]] source-db)))
                             (is (nil? (d/q '[:find ?e . :where [?e :note/id "a"]] target-db)))
                             [{:note/id "a" :note/text "adopted by policy"}])})
      (is (= #{:source-db :target-db :base-db :delta} (:keys @seen)))
      (is (every? (:only-source @seen) ["a" "b" "from the branch"]))
      (let [db @*conn*]
        (is (= "adopted by policy" (d/q '[:find ?t . :where [?e :note/id "a"] [?e :note/text ?t]] db)))
        (is (nil? (d/q '[:find ?e . :where [?e :note/id "b"]] db)) "the policy left b out")))))

(def ^:private doc-schema
  [{:db/ident :doc/id :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
   {:db/ident :doc/alias :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
   {:db/ident :doc/title :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
   {:db/ident :doc/tags :db/valueType :db.type/string :db/cardinality :db.cardinality/many}
   {:db/ident :doc/parent :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}
   {:db/ident :doc/lines :db/valueType :db.type/ref :db/cardinality :db.cardinality/many
    :db/isComponent true}
   {:db/ident :line/text :db/valueType :db.type/string :db/cardinality :db.cardinality/one}])

(defn- random-edits
  "A few edits a branch might make to `db`: retitle, retag, reparent, add or
   drop an alias, rewrite or drop an anonymous line, delete a doc, add one."
  [^java.util.Random rng db side]
  (let [ids   (vec (sort (d/q '[:find [?id ...] :where [_ :doc/id ?id]] db)))
        pick  (fn [] (nth ids (.nextInt rng (count ids))))
        lines (vec (sort (d/q '[:find [?l ...] :where [_ :doc/lines ?l]] db)))]
    (vec
     (for [i (range (+ 1 (.nextInt rng 4)))]
       (case (.nextInt rng 9)
         0 {:doc/id (pick) :doc/title (str side "-title-" i)}
         1 {:doc/id (pick) :doc/tags (str side "-tag-" i)}
         2 {:doc/id (pick) :doc/parent [:doc/id (pick)]}
         3 {:doc/id (pick) :doc/alias (str "alias-" (.nextInt rng 3))}
         4 (if (seq lines)
             {:db/id (nth lines (.nextInt rng (count lines))) :line/text (str side "-line-" i)}
             {:doc/id (pick) :doc/title (str side "-t")})
         5 (if (seq lines)
             [:db/retractEntity (nth lines (.nextInt rng (count lines)))]
             {:doc/id (pick) :doc/title (str side "-t2")})
         6 [:db/retractEntity [:doc/id (pick)]]
         7 {:doc/id (str side "-new-" i) :doc/title "new" :doc/parent [:doc/id (pick)]}
         8 {:doc/id (str "shared-new-" (.nextInt rng 2)) :doc/title (str side "-made")})))))

(deftest scoped-conflicts-are-the-exhaustive-ones
  ;; `compute-conflicts` looks where a conflict can arise (what each descendant
  ;; changed). Its `:exhaustive` mode evaluates the same rules over every entity
  ;; and is the specification; they must agree, conflicts and none alike.
  (d/transact *conn* doc-schema)
  (d/transact *conn* (mapv (fn [i] {:doc/id (str "d" i) :doc/title (str "title " i)
                                    :doc/tags ["a" "b"]
                                    :doc/lines [{:line/text (str "l" i "-0")} {:line/text (str "l" i "-1")}]})
                           (range 12)))
  (d/transact *conn* [{:doc/id "d1" :doc/parent [:doc/id "d0"]}
                      {:doc/id "d2" :doc/parent [:doc/id "d0"]}])
  (let [base @*conn*
        canon (fn [cs] (frequencies (map #(update % :identities vec) cs)))
        with-conflicts (atom 0)]
    (doseq [seed (range 120)]
      (let [rng (java.util.Random. seed)
            try-with (fn [db side] (try (d/db-with db (random-edits rng db side))
                                        (catch Exception _ db)))
            ours (try-with base "ours")
            theirs (try-with base "theirs")
            scoped (#'dha/compute-conflicts base ours theirs)
            full   (#'dha/compute-conflicts base ours theirs :exhaustive)]
        (when (seq full) (swap! with-conflicts inc))
        (is (= (canon full) (canon scoped)) (str "seed " seed))))
    (is (< 10 @with-conflicts) "the generator does produce conflicts to agree on")))

(deftest the-gate-and-the-merge-share-the-branchs-delta
  ;; spindel asks `conflicts` before every `merge!`: the same two immutable
  ;; snapshots, the same question. One pass over the indexes answers both, and
  ;; a parent that did not move since the fork needs none.
  (let [sys (dha/create *conn* {:system-name "t"})]
    (d/transact *conn* note-schema)
    (d/transact *conn* (mapv (fn [i] {:note/id (str "n" i) :note/text (str "t" i)}) (range 50)))
    (let [passes (atom 0)
          eav-delta @#'dha/eav-delta
          counted (fn [f] (reset! passes 0)
                    (with-redefs [dha/eav-delta (fn [& args] (swap! passes inc) (apply eav-delta args))]
                      (f))
                    @passes)]
      (testing "the parent did not move: one pass for the gate and the merge together"
        (p/branch! sys :one)
        (d/transact (:conn (p/checkout sys :one)) [{:note/id "a" :note/text "from one"}])
        (is (= 1 (counted (fn []
                            (is (= [] (p/conflicts sys (p/snapshot-id sys)
                                                   (p/snapshot-id (p/checkout sys :one)))))
                            (p/merge! sys :one))))))
      (testing "the parent moved: its own delta, once, and the branch's, once"
        (p/branch! sys :two)
        (d/transact (:conn (p/checkout sys :two)) [{:note/id "b" :note/text "from two"}])
        (d/transact *conn* [{:note/id "c" :note/text "on the parent"}])
        (is (= 2 (counted (fn []
                            (is (= [] (p/conflicts sys (p/snapshot-id sys)
                                                   (p/snapshot-id (p/checkout sys :two)))))
                            (p/merge! sys :two))))))
      (is (= #{"a" "b" "c"}
             (set (d/q '[:find [?id ...] :where [_ :note/id ?id] [(re-matches #"[abc]" ?id)]] @*conn*)))))))

(deftest external-snapshot-pin-survives-history-truncation
  (let [cfg {:store {:backend :file :id (random-uuid)
                     :path (str (System/getProperty "java.io.tmpdir") "/ygg-pin-" (random-uuid))}
             :writer {:backend :self :writer-ownership :exclusive}
             :keep-history? true :schema-flexibility :read}]
    (d/create-database cfg)
    (let [conn (d/connect cfg)
          sys (dha/create conn)]
      (try
        (d/transact conn [{:db/ident :note/number :db/valueType :db.type/long
                           :db/cardinality :db.cardinality/one}])
        (let [[old held head] (mapv (fn [n]
                                      (d/transact conn [{:note/number n}])
                                      (p/snapshot-id sys)) (range 3))
              outcome (promise)]
          ((p/gc-sweep! sys #{held} {:candidate-ids #{old} :remove-before (java.util.Date.)})
           #(deliver outcome %) #(deliver outcome %))
          (let [report (deref outcome 15000 ::timeout)]
            (is (= #{old} (:deleted-snapshot-ids report)))
            (is (nil? (p/snapshot-meta sys old)))
            (is (some? (p/snapshot-meta sys held)))
            (is (some? (p/snapshot-meta sys head)))))
        (finally (d/release conn) (d/delete-database cfg))))))

(deftest merge-base-is-the-lowest-common-ancestor-after-a-sibling-merge
  (testing "a sibling forked EARLIER and merged first puts its older fork point
            into the parent's history (as the merge commit's other parent). The
            merge base of a sibling forked LATER is still its own fork point, not
            that older commit: an older base makes the later sibling's merge
            replay rows it merely inherited over the parent's newer edits"
    (let [sys (dha/create *conn* {:system-name "t"})]
      (d/transact *conn* [{:db/ident :job/id :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                          {:db/ident :job/status :db/valueType :db.type/keyword
                           :db/cardinality :db.cardinality/one}])
      ;; sibling A forks before the job exists and changes nothing
      (p/branch! sys :sib-a)
      (d/transact *conn* [{:job/id "a" :job/status :running}])
      ;; sibling B forks after: it inherits the job as :running
      (let [b-fork-point (p/snapshot-id sys)]
        (p/branch! sys :sib-b)
        (d/transact *conn* [{:job/id "b" :job/status :running}])
        (p/merge! sys :sib-a)
        (d/transact *conn* [{:job/id "a" :job/status :completed}])
        (is (= b-fork-point (p/common-ancestor sys :sib-b (p/current-branch sys)))
            "the merge base is B's fork point")
        (p/merge! sys :sib-b)
        (is (= :completed (:job/status (d/entity @*conn* [:job/id "a"])))
            "B's merge does not revert the parent's edit of a row B only inherited")
        (is (= :running (:job/status (d/entity @*conn* [:job/id "b"]))))))))

(deftest merge-base-prefers-the-lowest-of-several-common-ancestors
  (testing "with several common ancestors on different paths, the one that is no
            ancestor of another is the merge base, whatever the walk meets first"
    (let [sys (dha/create *conn* {:system-name "t"})]
      (d/transact *conn* [{:note/text "0"}])
      (p/branch! sys :old)
      (dotimes [i 3] (d/transact *conn* [{:note/text (str "main-" i)}]))
      (let [fork-point (p/snapshot-id sys)]
        (p/branch! sys :young)
        (let [ysys (p/checkout sys :young)]
          (d/transact (:conn ysys) [{:note/text "young"}])
          (dotimes [i 4] (d/transact *conn* [{:note/text (str "later-" i)}]))
          (p/merge! sys :old)
          (is (= fork-point (p/common-ancestor sys :young (p/current-branch sys))))
          (is (= fork-point (p/common-ancestor sys (p/current-branch sys) :young))
              "the merge base does not depend on the argument order"))))))

(deftest branch-from-snapshot-id-after-parent-advances
  (seed-historical-notes!)
  (let [sys (dha/create *conn*)
        a (p/snapshot-id sys)]
    (d/transact *conn* [{:historical/id "B"}])
    (let [branches (p/branches sys)]
      (is (thrown? Exception (p/branch! sys :missing (str (random-uuid)))))
      (is (= branches (p/branches sys))))
    (p/branch! sys :old a)
    (try
      (let [child (p/checkout sys :old)]
        (try
          (is (= a (p/snapshot-id child)))
          (is (= #{"A"} (historical-note-ids (:conn child))))
          (is (= #{"A" "B"} (historical-note-ids *conn*)))
          (finally (d/release (:conn child) true))))
      (finally (p/delete-branch! sys :old)))))
