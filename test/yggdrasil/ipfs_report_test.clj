(ns yggdrasil.ipfs-report-test
  "Report tests do not require a daemon. Set YGGDRASIL_TEST_IPFS_OFFLINE=1
   to exercise a fresh local Kubo repository as well."
  (:require [clojure.java.io :as io]
            [clojure.java.shell :as shell]
            [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [yggdrasil.adapters.ipfs :as ipfs]
            [yggdrasil.protocols :as p])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(defn- system [] (ipfs/->IPFSSystem "offline" (atom {:branches {}}) :main))

;; Two representations of the same block from a Kubo 0.39 repo gc.
(def commit "baguqeerazqrymlm4vl52jjxawislkjctwl727mjnuwpzkknff7m75mn7npuq")
(def raw "bafkreigmeodc3hfk7osknyfses2siu5s76x3clnft6kstjjp3h7ldp3l5e")
(def unrelated "bafkreibgi3zqjhark2mh7b45nbfm5nwzfx5gw2jjz4krnvu6rnl33yk6me")

(deftest report-only-observed-eligible-candidates
  (let [calls (atom [])
        removed (atom (str "removed " raw "\nremoved " raw "\n"))
        opts {:candidate-ids #{commit unrelated}}]
    (with-redefs [ipfs/ipfs
                  (fn [op action & args]
                    (swap! calls conj [op action])
                    (case [op action]
                      ["cid" "format"]
                      (let [ids (str/split-lines (last args))]
                        (is (= #{commit unrelated} (set ids)))
                        {:out (str/join "\n" (map {commit raw unrelated unrelated} ids))})
                      ["repo" "gc"] {:out @removed}))]
      (is (= #{commit} (:deleted-snapshot-ids (p/gc-sweep! (system) [] opts))))
      (is (= [["cid" "format"] ["repo" "gc"]] @calls))
      (reset! removed (str "removed " commit "\n"))
      (is (= #{commit} (:deleted-snapshot-ids (p/gc-sweep! (system) [] opts))))
      (reset! removed (str "removed " raw " extra\nskipped " unrelated "\n"))
      (is (= #{} (:deleted-snapshot-ids (p/gc-sweep! (system) [] opts))))
      (reset! calls [])
      (is (= #{} (:deleted-snapshot-ids (p/gc-sweep! (system) [] (assoc opts :dry-run? true)))))
      (is (empty? @calls))
      (is (= #{} (:deleted-snapshot-ids (p/gc-sweep! (system) []))))
      (is (= [["repo" "gc"]] @calls)))))

(deftest refuse-ambiguous-conversion-before-sweep
  (doseq [[ids output] [[#{commit unrelated} raw]
                        [#{commit} "not a CID"]
                        [#{(str commit "\n" unrelated)} raw]]]
    (let [swept (atom false)]
      (with-redefs [ipfs/ipfs (fn [op & _]
                                (when (= "repo" op) (reset! swept true))
                                {:out output})]
        (is (thrown? clojure.lang.ExceptionInfo
                     (p/gc-sweep! (system) [] {:candidate-ids ids})))
        (is (false? @swept))))))

(deftest real-offline-sweep
  (when (= "1" (System/getenv "YGGDRASIL_TEST_IPFS_OFFLINE"))
    (let [dir (.toFile (Files/createTempDirectory "ygg-ipfs-" (make-array FileAttribute 0)))
          command @#'ipfs/ipfs
          offline (fn [& args] (apply command "--offline" args))
          sys (system)]
      (try
        (shell/with-sh-env {"PATH" (System/getenv "PATH") "HOME" (str dir)
                            "IPFS_PATH" (str dir "/repo") "IPFS_TELEMETRY" "off"}
          (offline "init" "--empty-repo")
          (with-redefs-fn
            {#'ipfs/ipfs offline}
            (fn []
              (let [save (fn [msg]
                           (#'ipfs/store-commit!
                            (#'ipfs/create-commit-object {:message msg :author "offline"})))
                    old (save "old")
                    held (save "held")
                    opts {:candidate-ids #{old held}}]
                (offline "pin" "add" held)
                (is (= #{old} (:deleted-snapshot-ids (p/gc-sweep! sys [held] opts))))
                (is (= "held" (:message (p/snapshot-meta sys held))))
                (is (thrown? clojure.lang.ExceptionInfo (p/snapshot-meta sys old)))
                (is (empty? (:deleted-snapshot-ids (p/gc-sweep! sys [held] opts))))))))
        (finally (doseq [file (reverse (file-seq dir))] (io/delete-file file)))))))
