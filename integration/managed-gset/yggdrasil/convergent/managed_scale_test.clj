(ns yggdrasil.convergent.managed-scale-test
  "Count actual storage calls, graph visits and tag checks. Wall clock
   thresholds would depend on the CI machine and its filesystem."
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [konserve.core :as k]
            [yggdrasil.convergent.durable :as d]
            [yggdrasil.convergent.gset :as g]
            [yggdrasil.convergent.managed-gset :as mg]
            [yggdrasil.convergent.managed-ormap :as mm]
            [yggdrasil.convergent.managed-orset :as mo]
            [yggdrasil.convergent.managed-twopset :as mt]
            [yggdrasil.convergent.ormap :as m]
            [yggdrasil.convergent.orset :as o]
            [yggdrasil.convergent.twopset :as t]
            [yggdrasil.protocols :as p])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(def ^:private cases
  [[:gset mg/create! mg/reopen! mg/collect! g/conj]
   [:twopset mt/create! mt/reopen! mt/collect! t/conj]
   [:orset mo/create! mo/reopen! mo/collect! o/conj]
   [:ormap mm/create! mm/reopen! mm/collect! #(m/assoc %1 %2 %2)]])

(defn- measured [f]
  (let [reads (atom 0) edges (atom 0)
        get* k/get follow d/follow-addresses]
    (with-redefs [k/get (fn [& args] (swap! reads inc) (apply get* args))
                  d/follow-addresses (fn [node] (swap! edges inc) (follow node))]
      (let [result (f)]
        [result @reads @edges]))))

(defn- chain! [s edit base offset n]
  (reduce (fn [parent i]
            (let [name (str "edit" i)
                  [tip] (p/write-at! s name parent #(do (swap! % edit i) nil))]
              (when (pos? i) (p/release! s [(str "edit" (dec i))]))
              tip))
          base (range offset (+ offset n))))

(defn- instrumented [owner tags]
  (p/with-checkpoints
    (cond-> owner (:tag-of owner)
            (update :tag-of (fn [tag] (fn [entry] (swap! tags inc) (tag entry)))))
    {:exclusive? true}))

(defn- trial [[kind create reopen collect edit] n]
  (let [tmp (.toFile (Files/createTempDirectory "managed-scale" (make-array FileAttribute 0)))
        path (str (io/file tmp "store"))
        epoch (random-uuid)
        tags (atom 0)
        expected (if (= kind :ormap)
                   (into {} (map (fn [i] [i #{i}]) (range n)))
                   (set (range n)))]
    (try
      (with-open [owner (create path epoch)]
        (let [s (instrumented owner tags)
              base (p/checkpoint-id s)
              half (quot n 2)
              [mid early] (measured #(chain! s edit base 0 half))
              [tip late nodes] (measured #(chain! s edit mid half (- n half)))
              [_ holds visits] (measured #(do (p/retain! s "middle" mid)
                                              (p/retain! s "alias" tip)
                                              (p/release! s ["alias"])
                                              (p/publish! s base tip)))]
          (println kind n {:early early :late late :nodes nodes :tags @tags :holds holds})
          ;; Contain both cumulative work and growth between equal windows.
          (is (<= (+ early late) (* 80 n)))
          (is (<= late (* 2 early)))
          (is (<= nodes (* 10 (- n half))))
          (is (<= @tags (* 2 n)))
          (is (<= holds 32))
          (is (zero? visits))
          (is (= half (count (p/as-of s mid))))
          (p/release! s ["middle" (str "edit" (dec n))])
          (collect s)
          (is (empty? (p/root-names s)))))
      (with-open [owner (reopen path epoch)]
        (let [s (p/with-checkpoints owner {:exclusive? true})]
          (is (= expected (p/as-of s (p/checkpoint-id s))))))
      (finally (doseq [f (reverse (file-seq tmp))] (io/delete-file f))))))

(deftest sustained-private-edits
  (doseq [[kind :as spec] cases]
    (testing (name kind)
      (trial spec (Integer/getInteger "yggdrasil.scale" 256)))))

(deftest many-writers-after-reopen
  (doseq [[kind create reopen _ edit] (drop 2 cases)]
    (testing (name kind)
      (let [tmp (.toFile (Files/createTempDirectory "managed-cold" (make-array FileAttribute 0)))
            path (str (io/file tmp "store"))
            epoch (random-uuid)
            n 1024
            tags (atom 0)]
        (try
          (with-open [owner (create path epoch)]
            (let [s (p/with-checkpoints owner {:exclusive? true})
                  a (p/checkpoint-id s)
                  [b] (p/write-at! s "seed" a
                                   (fn [w]
                                     (swap! w #(reduce (fn [v i]
                                                         (let [opts {:sync? true :flush? false}]
                                                           (if (= kind :ormap)
                                                             (m/assoc v i i opts)
                                                             (o/conj v i opts))))
                                                       % (range n)))
                                     nil))]
              (p/publish! s a b)
              (p/release! s ["seed"])))
          (with-open [owner (reopen path epoch)]
            (let [s (instrumented owner tags)
                  base (p/checkpoint-id s)
                  names (mapv #(str "peer" %) (range 16))]
              (doseq [[i slot] (map-indexed vector names)]
                (let [[tip] (p/write-at! s slot base #(do (swap! % edit (+ n i)) nil))]
                  (is (contains? (p/as-of s tip) (+ n i)))))
              (is (= (+ n (count names)) @tags))
              (is (= n (count (p/as-of s base))))
              (p/release! s names)
              (is (empty? (p/root-names s)))))
          (finally (doseq [f (reverse (file-seq tmp))] (io/delete-file f))))))))
