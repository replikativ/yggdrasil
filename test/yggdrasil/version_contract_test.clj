(ns yggdrasil.version-contract-test
  (:require [clojure.test :refer [deftest is testing]]
            [yggdrasil.compliance :as compliance]
            [yggdrasil.protocols :as p]
            [yggdrasil.test-support.checkpoints :as fixtures]))

(defn- failure-type [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e (:type (ex-data e)))))

(defn exercise-adapters [exercise]
  (let [profile (cond
                  (Boolean/getBoolean "yggdrasil.test.guarded-writer") :guarded
                  (Boolean/getBoolean "yggdrasil.test.world-versions") :private
                  :else :legacy)]
    (fixtures/exercise
     profile
     (fn [{:keys [id expected system opts read-value put]}]
       (testing (name id)
         (is (not (p/supports-conditional-publication? system)))
         (if (= :unsupported expected)
           (do
             (is (not (p/supports-isolated-writes? system)))
             (is (= ::p/unsupported (failure-type #(p/with-checkpoints system opts)))))
           (let [configured (p/with-checkpoints system opts)]
             (is (p/supports-isolated-writes? system))
             (is (= (= :publish expected) (p/supports-conditional-publication? configured)))
             (exercise configured read-value put))))))))

(deftest missing-fixture-is-an-error
  (with-redefs [fixtures/expectations (constantly {:absent :private})]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Incomplete checkpoint fixture coverage"
                          (fixtures/exercise :private identity)))))

(deftest scoped-writes-and-retention
  (exercise-adapters compliance/test-checkpoint-contract))

(deftest admission
  (is (= ::p/unsupported (failure-type #(p/with-checkpoints {:branchable true}))))
  (doseq [bad [nil :name "" "../x" "a/b" "a b" "a\nb" (apply str (repeat 121 "a"))]]
    (is (= ::p/invalid-root (failure-type #(p/check-root! bad))))))
