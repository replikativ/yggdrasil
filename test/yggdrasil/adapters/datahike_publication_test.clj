(ns yggdrasil.adapters.datahike-publication-test
  (:require [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [geschichte.repo :as repo]
            [yggdrasil.adapters.datahike :as dh]
            [yggdrasil.adapters.geschichte :as gs]
            [yggdrasil.protocols :as p]))

(defn- failure [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e (ex-data e))))

(defn- with-db [f]
  (let [config {:store {:backend :memory :id (random-uuid)}
                :schema-flexibility :read :keep-history? false}]
    (d/create-database config)
    (let [conn (d/connect config)]
      (try (f conn)
           (finally (d/release conn true)
                    (d/delete-database config))))))

(def ^:private guard (ns-resolve 'datahike.versioning 'compare-and-fast-forward!))

(deftest publication-needs-a-configured-fenced-writer
  (with-db
    (fn [conn]
      (let [raw (dh/create conn)
            head (d/commit-id @conn)]
        (is (false? (p/supports-conditional-publication? raw)))
        (is (= ::p/unsupported (:type (failure #(p/publish! raw head head)))))
        (when (p/supports-checkpoints? raw)
          (let [system (p/with-checkpoints raw)]
            (is (= (boolean guard) (p/supports-conditional-publication? system)))
            (if guard
              (with-redefs-fn {(ns-resolve 'konserve.core 'conditional-write-domain) (constantly nil)}
                (fn []
                  (let [unfenced (p/with-checkpoints raw)]
                    (is (false? (p/supports-conditional-publication? unfenced)))
                    (is (= ::p/unsupported (:type (failure #(p/publish! unfenced head head))))))))
              (is (= ::p/unsupported (:type (failure #(p/publish! system head head))))))))
        (is (= head (d/commit-id @conn)))))))

(deftest publish-only-the-reviewed-commit
  (when guard
    (with-db
      (fn [conn]
        (let [system (p/with-checkpoints (dh/create conn))
              a (p/checkpoint-id system)
              [b] (p/write-at! system "B" a #(do (d/transact % [{:n 2}]) nil))
              [c] (p/write-at! system "C" b #(do (d/transact % [{:n 3}]) nil))]
          (is (= b (p/publish! system a b)))
          (is (= {:type ::p/stale-head :expected a :actual b :prepared c}
                 (failure #(p/publish! system a c))))
          (is (= ::p/version-gone (:type (failure #(p/publish! system b :db)))))
          (is (= ::p/version-gone (:type (failure #(p/publish! system b (random-uuid))))))
          (is (= :fast-forward/diverged (:type (failure #(p/publish! system b a)))))
          (is (= b (p/checkpoint-id system)))
          (testing "unknown publication outcomes remain uncertain"
            (with-redefs-fn {guard (fn [& _]
                                     (throw (ex-info "lost reply" {:type :fast-forward/outcome-unknown}
                                                     (ex-info "nested" {:type :fast-forward/stale-head}))))}
              #(is (= :fast-forward/outcome-unknown
                      (:type (failure (fn [] (p/publish! system b c))))))))
          (is (= c (p/publish! system b c) (p/checkpoint-id system)))
          (is (p/includes-checkpoint? system c b))
          (is (p/includes-checkpoint? system c c))
          (is (false? (p/includes-checkpoint? system b c)))
          (is (= ::p/version-gone (:type (failure #(p/includes-checkpoint? system c (random-uuid))))))
          (is (= #{"B" "C"} (p/root-names system)))
          (p/release! system ["B" "C"])
          (is (= c (p/checkpoint-id system))))))))

(deftest publish-physical-geschichte-workspace
  (when guard
    (with-db
      (fn [conn]
        (repo/init! conn)
        (let [files (p/with-checkpoints (gs/create conn))
              db (p/with-checkpoints (dh/create conn))
              logical (p/snapshot-id files)
              base (p/checkpoint-id files)
              [prepared] (p/write-at! files "files" base
                                      #(do (repo/write! % "dirty" (.getBytes "draft" "UTF-8")) nil))]
          (is (p/supports-conditional-publication? files))
          (is (not= base prepared))
          (is (= base (p/checkpoint-id db)))
          (is (= prepared (p/publish! files base prepared) (p/checkpoint-id db)))
          (is (= logical (p/snapshot-id files)))
          (is (p/includes-checkpoint? files prepared base))
          (is (false? (p/includes-checkpoint? files base prepared)))
          (is (= "draft" (String. ^bytes (repo/read conn "dirty") "UTF-8")))
          (p/release! files ["files"]))))))
