(ns yggdrasil.convergent.versions-test
  (:require #?(:clj [clojure.test :refer [deftest is]]
               :cljs [cljs.test :refer-macros [deftest is]])
            [yggdrasil.convergent.lwwr :as l]
            [yggdrasil.convergent.versions :as memory]
            [yggdrasil.protocols :as p]
            [yggdrasil.versions :as v]))

(defn- error-type [f]
  (try (f) nil (catch #?(:clj Exception :cljs :default) e (:type (ex-data e)))))

(defn- open []
  (v/for-system (l/lwwr "register" {:init :base}) {:ephemeral true}))

(defn- assign [s name base value]
  (v/write! s name base (fn [writer]
                          (let [before (l/value @writer)]
                            (swap! writer l/set-register value)
                            before))))

(deftest memory-is-explicit-and-store-local
  (let [system (l/lwwr "register")
        a (open)
        b (open)]
    (is (= ::v/unsupported (error-type #(v/for-system system))))
    (is (= ::v/unsupported (error-type #(v/for-system system {:ephemeral false}))))
    (is (not= (v/store-key a) (v/store-key b)))
    (is (= ::v/version-gone (error-type #(v/view b (v/head a) l/value))))
    (is (= ::v/version-gone (error-type #(v/retain! b "hold" (v/head a)))))
    (is (= ::v/version-gone (error-type #(assign b "missing" (v/head a) :bad))))
    (is (empty? (v/root-names b)))))

(deftest sibling-and-nested-values
  (let [s (open)
        a (v/head s)
        [b base] (assign s "left" a :b)
        [c sibling] (assign s "right" a :c)
        [d parent] (assign s "nested" b :d)]
    (is (= [:base :base :b] [base sibling parent]))
    (is (= [:base :b :c :d] (mapv #(v/view s % l/value) [a b c d])))
    (is (= a (v/head s)))
    (v/retain! s "review" d)
    (v/release! s ["left" "right" "nested" "left" "absent"])
    (is (= #{"review"} (v/root-names s)))
    (is (= ::v/version-gone (error-type #(v/view s c l/value))))
    (is (= :d (v/view s d l/value)))
    (is (= :b (v/view s b l/value)) "retaining a descendant protects the base")
    (is (= [d :ok] (v/write! s "noop" d (constantly :ok))))
    (v/release! s ["review" "noop"])
    (is (empty? (v/root-names s)))
    (doseq [id [b c d]]
      (is (= ::v/version-gone (error-type #(v/view s id l/value)))))
    (is (= :base (v/view s a l/value)))))

(deftest attempt-isolation-and-failure
  (let [s (open)
        a (v/head s)
        callback-count (atom 0)
        [b] (v/write! s "active" a
                      (fn [writer]
                        (swap! callback-count inc)
                        (swap! writer l/set-register :private)
                        (is (= :base (v/view s a l/value)))
                        (is (= ::memory/writing (error-type #(v/release! s ["active"]))))
                        (is (= ::v/root-exists (error-type #(v/retain! s "active" a))))
                        nil))]
    (is (= ::v/root-exists
           (error-type #(v/write! s "active" a (fn [_] (swap! callback-count inc))))))
    (is (= 1 @callback-count))
    (is (= ::v/invalid-root (error-type #(v/retain! s "../bad" b))))
    (is (= ::failed
           (error-type #(v/write! s "fails" b
                                  (fn [writer]
                                    (swap! writer l/set-register :partial)
                                    (throw (ex-info "failed" {:type ::failed})))))))
    (doseq [change [(constantly (l/lwwr "another"))
                    #(p/checkout % :missing)
                    #(p/delete-branch! % :main)]]
      (is (= ::v/incomplete
             (error-type #(v/write! s "bad" b (fn [writer] (swap! writer change)))))))
    (is (= ::memory/callback-failed
           (error-type #(v/write! s "nested" b
                                  (fn [_] (throw (ex-info "Nested" {:type ::v/root-exists})))))))
    (is (= #{"active"} (v/root-names s)))
    (is (= :private (v/view s b l/value)))
    (v/release! s ["active"])))

#?(:clj
   (deftest simultaneous-reservation
     (let [s (open)
           a (v/head s)
           started (promise)
           release (promise)
           running (future
                     (v/write! s "shared" a
                               (fn [writer]
                                 (deliver started true)
                                 (when-not (deref release 5000 nil)
                                   (throw (ex-info "timed out" {})))
                                 (swap! writer l/set-register :first)
                                 nil)))]
       (try
         (is (true? (deref started 5000 nil)))
         (is (= ::v/root-exists (error-type #(assign s "shared" a :second))))
         (let [[c] (assign s "other" a :other)]
           (is (= :other (v/view s c l/value))))
         (finally (deliver release true)))
       (let [[b] (deref running 5000 nil)]
         (is (= :first (v/view s b l/value))))
       (v/release! s ["shared" "other"])
       (is (empty? (v/root-names s))))))
