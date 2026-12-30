(ns ^:deprecated yggdrasil.versions
  "Compatibility for callers of the prototype. New consumers use
   yggdrasil.protocols directly. No backend implementation lives here."
  (:require [yggdrasil.protocols :as p]))

(defprotocol VersionSource
  (open-store [system opts]
    "Bind an adapter to one canonical ref and capture scope. Refuse unsupported
     configurations before creating resources. The host owns the original system."))

(defprotocol VersionStore
  (store-key [store]
    "Stable physical store, canonical ref and capture scope identity.")
  (head [store]
    "Canonical version, or nil for an absent ref. Propagate operational failures.")
  (view [store version f]
    "Call f with a scoped read of exactly version. Return its plain result.")
  (retain! [store root version]
    "Create an independent private root at the protected version without replacing
     any existing root. This operation need not allocate a writable workspace.")
  (write! [store root base f]
    "One isolated attempt from base with a fresh root. Call f once, drain and
     close the writer. Return [protected-version plain-result] only after every
     change is included and ancestry preserved. A failed attempt can leave an
     owned root. The callback must join its work and leak no native resources.")
  (release! [store roots]
    "Release only the specified owned roots after last use. Absence is harmless.
     Surface incomplete cleanup so the caller can retry.")
  (root-names [store]
    "Inventory of private root names in the reserved scope, including leftovers.
     The host must independently establish ownership and session death."))

(defn unsupported [why message data]
  (ex-info message (assoc data :type ::unsupported :why why)))

(defn gone
  ([version] (gone version nil))
  ([version cause]
   (ex-info "The complete version is unavailable" {:type ::version-gone :version version} cause)))

(defn incomplete [why message data]
  (ex-info message (assoc data :type ::incomplete :why why)))

(defn- legacy-call [f]
  (try (f)
       (catch #?(:clj clojure.lang.ExceptionInfo :cljs :default) e
         (let [data (ex-data e)
               t (get {::p/unsupported ::unsupported
                       ::p/version-gone ::version-gone
                       ::p/root-exists ::root-exists
                       ::p/invalid-root ::invalid-root
                       ::p/incomplete ::incomplete} (:type data))]
           (if t (throw (ex-info (ex-message e) (assoc data :type t) e)) (throw e))))))

(defn check-root! [root] (legacy-call #(p/check-root! root)))

(defn- legacy-writer [f]
  (fn [handle]
    (try (f handle)
         (catch #?(:clj clojure.lang.ExceptionInfo :cljs :default) e
           (if (= ::root-exists (:type (ex-data e)))
             (throw (ex-info (ex-message e) (assoc (ex-data e) :type ::p/root-exists) e))
             (throw e))))))

(defn- legacy-store [s]
  (reify VersionStore
    (store-key [_] (p/checkpoint-key s))
    (head [_] (legacy-call #(p/checkpoint-id s)))
    (view [_ id f] (legacy-call #(p/with-checkpoint s id f)))
    (retain! [_ r id] (legacy-call #(p/retain! s r id)))
    (write! [_ r id f] (legacy-call #(p/write-at! s r id (legacy-writer f))))
    (release! [_ roots] (legacy-call #(p/release! s roots)))
    (root-names [_] (legacy-call #(p/root-names s)))))

(defn for-system
  "Compatibility entry point. Prefer p/with-checkpoints on a native system."
  ([system] (for-system system {}))
  ([system opts]
   (cond
     (p/supports-isolated-writes? system)
     (legacy-store (legacy-call #(p/with-checkpoints system opts)))

     (satisfies? VersionSource system)
     (let [store (open-store system opts)]
       (when-not (satisfies? VersionStore store)
         (throw (unsupported :configuration "Adapter did not supply a version store" {})))
       store)

     :else (throw (unsupported :adapter "No exact checkpoint support" {})))))
