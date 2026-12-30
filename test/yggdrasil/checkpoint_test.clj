(ns yggdrasil.checkpoint-test
  "The optional capability is independent of legacy snapshot overlays."
  (:require [clojure.test :refer [deftest is]]
            [yggdrasil.convergent.lwwr :as reg]
            [yggdrasil.protocols :as p]))

(defrecord Legacy [branch]
  p/SystemIdentity
  (system-id [_] "legacy")
  (system-type [_] :legacy)
  (capabilities [_] {:snapshotable true :snapshot-overlay true :checkpoints true})
  p/Snapshotable
  (snapshot-id [_] "content")
  (parent-ids [_] #{})
  (as-of [_ id] id)
  (as-of [_ id _opts] id)
  (snapshot-meta [_ _] {})
  (snapshot-meta [_ _ _] {}))

(defrecord Reader [branch]
  p/SystemIdentity
  (system-id [_] "reader")
  (system-type [_] :reader)
  (capabilities [_] {:snapshotable true :checkpoints true})
  p/Snapshotable
  (snapshot-id [_] "content")
  (parent-ids [_] #{})
  (as-of [_ id] id)
  (as-of [_ id _opts] id)
  (snapshot-meta [_ _] {})
  (snapshot-meta [_ _ _] {})
  p/Checkpointable
  (-checkpoint-config [_ _] {:ref branch})
  (checkpoint-key [this] (:ref (p/checkpoint-config this)))
  (checkpoint-id [this] [(p/checkpoint-key this) "content"])
  (with-checkpoint [this id f] (if (= id (p/checkpoint-id this)) (f id) (throw (p/gone id)))))

(defn- error-type [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e (:type (ex-data e)))))

(deftest positive-admission
  (let [old (->Legacy :a)
        sys (->Reader :a)
        bound (p/with-checkpoints sys)]
    (is (= "content" (p/snapshot-id old)))
    (is (false? (p/supports-checkpoints? old)))
    (is (= ::p/unsupported (error-type #(p/with-checkpoints old))))
    (is (true? (p/supports-checkpoints? sys)))
    (is (false? (p/supports-isolated-writes? sys)))
    (is (= (type sys) (type bound)))
    (is (= "content" (p/snapshot-id bound)))
    (is (= [:a "content"] (p/with-checkpoint bound (p/checkpoint-id bound) identity)))
    (is (= ::p/unsupported (error-type #(p/checkpoint-key sys))))
    (is (= ::p/unsupported (error-type #(p/checkpoint-key (assoc bound :branch :b)))))
    (is (= :b (p/checkpoint-key (p/with-checkpoints (assoc bound :branch :b)))))))

(deftest native-register
  (let [system (reg/lwwr "register" {:init :base})
        s (p/with-checkpoints system {:ephemeral true})
        a (p/checkpoint-id s)
        [b result] (p/write-at! s "attempt" a (fn [w] (swap! w reg/set-register :b) :ok))]
    (is (= (type system) (type s)))
    (is (p/supports-isolated-writes? s))
    (is (= :ok result))
    (p/retain! s "review" b)
    (p/release! s ["attempt"])
    (is (= [:base :b] (mapv #(p/with-checkpoint s % reg/value) [a b])))
    (p/release! s ["review"])
    (is (= ::p/version-gone (error-type #(p/with-checkpoint s b reg/value))))))
