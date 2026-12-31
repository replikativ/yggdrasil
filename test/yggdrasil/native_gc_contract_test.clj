(ns yggdrasil.native-gc-contract-test
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [yggdrasil.adapters.btrfs :as btrfs]
            [yggdrasil.adapters.dolt :as dolt]
            [yggdrasil.adapters.iceberg :as iceberg]
            [yggdrasil.adapters.ipfs :as ipfs]
            [yggdrasil.adapters.lakefs :as lakefs]
            [yggdrasil.adapters.overlayfs :as overlay]
            [yggdrasil.adapters.podman :as podman]
            [yggdrasil.adapters.zfs :as zfs]
            [yggdrasil.protocols :as p]
            [yggdrasil.test-async :refer [file-cfg]]))

(def targets {:candidate-ids #{"old" "held" "head" "absent"}})

(deftest filesystem-targets
  (doseq [[type constructor snapshots commits]
          [[:btrfs btrfs/map->BtrfsSystem "snapshots/main" "branches/main/.yggdrasil/commits.edn"]
           [:overlay overlay/map->OverlayFSSystem "branches/main/snapshots" "branches/main/commits.edn"]]]
    (testing type
      (let [dir (io/file (:path (file-cfg)))
            sys (constructor {:base-path (.getPath dir) :workspace-path (.getPath dir)})
            contents #(set (.list (io/file dir snapshots)))]
        (try
          (doseq [id ["old" "held" "head" "new"]] (.mkdirs (io/file dir snapshots id)))
          (io/make-parents (io/file dir commits))
          (spit (io/file dir commits) (pr-str [{:id "head"}]))
          (with-redefs [btrfs/subvolume-exists? #(.exists (io/file %))
                        btrfs/delete-subvolume! #(io/delete-file %)]
            (is (= #{"old"} (:deleted-snapshot-ids (p/gc-sweep! sys #{"held"} targets))))
            (is (= #{"held" "head" "new"} (contents)))
            (is (empty? (:deleted-snapshot-ids (p/gc-sweep! sys #{"held"} targets)))))
          (finally (doseq [f (reverse (file-seq dir))] (io/delete-file f))))))))

(deftest zfs-targets
  (let [present (atom ["old" "held" "new" "head"])]
    (with-redefs [zfs/list-child-datasets (fn [& _] ["main"])
                  zfs/dataset-snapshots (fn [_] @present)
                  zfs/zfs (fn [op id] (is (= "destroy" op))
                            (swap! present #(vec (remove #{id} %))))]
      (is (= #{"old"} (:deleted-snapshot-ids (p/gc-sweep! (zfs/map->ZFSSystem {}) #{"held"} targets))))
      (is (= ["held" "new" "head"] @present)))))

(deftest podman-targets
  (let [dir (io/file (:path (file-cfg)))
        present (atom #{"old" "held" "new" "head"})
        commits (io/file dir "metadata/main/commits.edn")]
    (try
      (io/make-parents commits)
      (spit commits (pr-str [{:id "head"}]))
      (with-redefs [podman/image-name (fn [_ _ id] id)
                    podman/image-exists? #(contains? @present %)
                    podman/podman (fn [op id] (is (= "rmi" op)) (swap! present disj id))]
        (is (= #{"old"} (:deleted-snapshot-ids
                         (p/gc-sweep! (podman/map->PodmanSystem {:workspace-path (.getPath dir)})
                                      #{"held"} targets))))
        (is (= #{"held" "new" "head"} @present)))
      (finally (doseq [f (reverse (file-seq dir))] (io/delete-file f))))))

(deftest ipfs-retains-recursive-pins
  (let [runs (atom 0)
        sys (ipfs/map->IPFSSystem {:state-atom (atom {:branches {:main {:last-resolved-cid "head"}}})})]
    (with-redefs [ipfs/read-commit (fn [_] {:parents []})
                  ipfs/ipfs (fn [op action & args]
                              (case [op action]
                                ["pin" "ls"] {:out "head\nheld\n"}
                                ["cid" "format"] (do (is (= "old\n" (last args)))
                                                     {:out "bafkqaaa\n"})
                                ["repo" "gc"] (do (swap! runs inc) {:out "removed old\n"})))]
      (is (thrown? clojure.lang.ExceptionInfo (p/gc-sweep! sys #{"unprotected"} targets)))
      (is (zero? @runs))
      (is (= #{"old"} (:deleted-snapshot-ids
                       (p/gc-sweep! sys #{"held"} {:candidate-ids #{"old" "held" "head"}}))))
      (is (= 1 @runs)))))

(deftest native-or-server-managed-deletion
  ;; The adapter counts only canonical Dolt hashes when reporting deletion.
  (let [old (apply str (repeat 32 "a"))
        held (apply str (repeat 32 "b"))
        head (apply str (repeat 32 "c"))
        absent (apply str (repeat 32 "d"))
        present (atom #{head held old})
        tags (atom {})]
    (with-redefs [dolt/stored-commit? (fn [_ id] (contains? @present id))
                  dolt/dolt (fn [_ command & [tag id]]
                              (case command
                                "tag" (if (= tag "-d") (swap! tags dissoc id) (swap! tags assoc tag id))
                                "gc" (swap! present #(set (filter (conj (set (vals @tags)) head) %)))))]
      (is (= {:deleted-snapshot-ids #{old} :already-absent-snapshot-ids #{absent}}
             (p/gc-sweep! (dolt/map->DoltSystem {}) #{held}
                          {:candidate-ids #{old held head absent "invalid"}})))
      (is (= #{held head} @present))
      (is (empty? @tags))))
  (doseq [sys [(iceberg/map->IcebergSystem {}) (lakefs/map->LakeFSSystem {})]]
    (is (empty? (:deleted-snapshot-ids (p/gc-sweep! sys #{"held"} targets))))))
