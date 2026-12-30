(ns yggdrasil.adapters.historical-branch-test
  "Exercise the historical branch preflight even without mounts or privileges."
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [yggdrasil.adapters.btrfs :as btrfs]
            [yggdrasil.adapters.overlayfs :as overlay]
            [yggdrasil.protocols :as p])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(defn- in-directory [f]
  (let [dir (.toFile (Files/createTempDirectory "ygg-history" (make-array FileAttribute 0)))]
    (try (f dir)
         (finally (run! io/delete-file (reverse (file-seq dir)))))))

(deftest missing-base-refuses-before-allocation
  (doseq [[adapter make-system metadata destination]
          [[:overlayfs overlay/map->OverlayFSSystem "branches/main/commits.edn" "branches/child"]
           [:btrfs btrfs/map->BtrfsSystem "branches/main/.yggdrasil/commits.edn" "snapshots/child"]]]
    (testing (name adapter)
      (in-directory
       (fn [dir]
         (let [sys (make-system {:base-path (str dir) :workspace-path (str dir) :current-branch "main"})
               log (io/file dir metadata)]
           (io/make-parents log)
           (spit log (pr-str [{:id "pruned"}]))
           (doseq [id ["unknown" "pruned"]]
             (is (nil? (p/as-of sys id)))
             (is (= ::p/snapshot-unavailable
                    (try (p/branch! sys :child id) nil
                         (catch clojure.lang.ExceptionInfo e (:type (ex-data e))))))
             (is (not (.exists (io/file dir destination)))))))))))

(deftest overlay-branches-at-the-requested-bytes
  (in-directory
   (fn [dir]
     (let [sys (overlay/init! (str dir "/base") (str dir "/ws"))
           write! (fn [v] (spit (io/file (p/working-path sys) "file") v) (p/commit! sys v))
           a (p/snapshot-id (write! "a"))
           b (p/snapshot-id (write! "b"))
           child (p/checkout (p/branch! sys :child a) :child)]
       (is (thrown? Exception (p/branch! sys :child b)))
       (is (= a (p/snapshot-id child)))
       (is (= "a" (slurp (io/file (p/working-path child) "file"))))
       (is (= b (p/snapshot-id sys)))
       (is (= "b" (slurp (io/file (p/working-path sys) "file"))))))))

(deftest failed-btrfs-snapshot-does-not-advance-head
  (in-directory
   (fn [dir]
     (let [log (io/file dir "branches/main/.yggdrasil/commits.edn")
           sys (btrfs/map->BtrfsSystem {:base-path (str dir) :current-branch "main"
                                        :branch-locks (atom {})})]
       (io/make-parents log)
       (spit log (pr-str [{:id "base"}]))
       (with-redefs [btrfs/btrfs (fn [& args]
                                   (is (= ["subvolume" "snapshot" "-r"] (take 3 args)))
                                   (throw (ex-info "snapshot failed" {})))]
         (is (thrown-with-msg? clojure.lang.ExceptionInfo #"snapshot failed"
                               (p/commit! sys "attempt"))))
       (is (= "base" (p/snapshot-id sys)))))))
