(ns ^:no-doc yggdrasil.convergent.managed-gset.file
  "Local file admission and exclusive recovery for a dedicated Konserve store."
  (:require [clojure.java.io :as io]
            [konserve.core :as k]
            [konserve.store :as ks]
            [yggdrasil.convergent.durable :as d]
            [yggdrasil.protocols :as p]
            [yggdrasil.storage :as storage])
  (:import [java.nio.channels FileChannel FileLock]
           [java.nio.file Files LinkOption OpenOption Path StandardOpenOption]
           [java.nio.file.attribute BasicFileAttributes FileAttribute]))

(defn- reject! [why] (throw (ex-info (name why) {:type why})))

(defn- directory-id [^Path dir]
  (let [a (Files/readAttributes dir BasicFileAttributes
                                (into-array LinkOption [LinkOption/NOFOLLOW_LINKS]))]
    (when-not (and (.isDirectory a) (.fileKey a)) (reject! ::invalid-directory))
    (str (.fileKey a))))

(defn- force-directory! [^Path path]
  (with-open [c (FileChannel/open path (into-array OpenOption [StandardOpenOption/READ]))]
    (.force c true)))

(defn check! [{:keys [^FileLock lease data directory]}]
  (when-not (.isValid lease) (reject! ::closed))
  (when-not (= directory (directory-id data)) (reject! ::replaced)))

(defn recover!
  "Run under exclusive ownership after validating all durable roots. A
   terminated writer may have renamed a blob before syncing its directory."
  [{:keys [data directory cleaner kv-store] :as backend}]
  (check! backend)
  (force-directory! data)
  (cleaner kv-store {:exclusive? true :directory-id directory}))

;; Opening and closing a duplicate channel in this JVM can drop the first
;; process's advisory lock. Claim the canonical path before opening it.
(defonce ^:private leases (atom #{}))

(defn close! [{:keys [kv-store store-config ^FileChannel channel path]}]
  (when (.isOpen channel)
    (try (storage/close! kv-store store-config)
         (finally
           (.close channel)
           (swap! leases disj path)))))

(defn attach! [path epoch create? initialize]
  (when-not (and (string? path) (.isAbsolute (io/file path)) (uuid? epoch)
                 (not (Files/isSymbolicLink (.toPath (io/file path)))))
    (reject! ::invalid-location))
  (let [cleaner (or (requiring-resolve 'konserve.filestore/cleanup-staging!)
                    (throw (p/unsupported :konserve "Managed GSet requires Konserve 0.9.428" {})))
        root (.toPath (.getCanonicalFile (io/file path)))
        path (str root)
        data (.resolve root "data")
        lease (.resolve root "lease")
        config {:backend :file :path (str data) :id epoch}]
    (when create? (Files/createDirectory root (make-array FileAttribute 0)))
    (locking leases
      (when (contains? @leases path) (reject! ::busy))
      (swap! leases conj path))
    (try
      (let [channel (FileChannel/open lease (into-array OpenOption
                                                        (cond-> [StandardOpenOption/WRITE LinkOption/NOFOLLOW_LINKS]
                                                          create? (conj StandardOpenOption/CREATE_NEW))))]
        (try
          (let [lock (or (.tryLock channel) (reject! ::busy))
                _ (when-not create?
                    (directory-id data)
                    (when-not (ks/store-exists? config {:sync? true}) (reject! ::missing-store)))
                {:keys [kv-store] :as opened} (d/open config)]
            (try
              (let [cfg (:config kv-store)]
                (when-not (and (= :machine (k/conditional-write-domain kv-store))
                               (true? (:lock-blob? cfg)) (true? (:sync-blob? cfg))
                               (false? (:in-place? cfg)) (not (:allow-unsafe-directory-sync? cfg)))
                  (reject! ::unsupported-storage)))
              (let [owner (initialize (assoc opened :path path :channel channel :lease lock
                                             :cleaner cleaner :directory (directory-id data) :data data))]
                (when create?
                  (force-directory! root)
                  (force-directory! (.getParent root)))
                owner)
              (catch Throwable e (storage/close! kv-store config) (throw e))))
          (catch Throwable e (.close channel) (throw e))))
      (catch Throwable e (swap! leases disj path) (throw e)))))
