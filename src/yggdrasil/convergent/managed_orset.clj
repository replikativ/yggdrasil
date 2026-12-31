(ns yggdrasil.convergent.managed-orset
  "Dedicated JVM ORSet owner. See docs/WORLD_VERSIONS.md for enrollment,
   recovery and the host's obligations. Use only via the checkpoint API."
  (:require [yggdrasil.convergent.durable :as d]
            [yggdrasil.convergent.orset :as native]
            [yggdrasil.convergent.managed :as managed]))

(defn- entry-tag [entry]
  (when (and (vector? entry) (= 2 (count entry)))
    (let [tag (second entry)]
      (when (and (uuid? tag) (= 4 (.version ^java.util.UUID tag)))
        tag))))

(def ^:private spec
  {:kind :managed-orset :layout ::managed-orset-v1 :marker ::format
   :behavior [:compare :uuid-v4] :tag-of entry-tag
   :fields [:adds :removals] :elements native/elements
   :factory #(native/map->ORSet (assoc % :dirty false :tag-fn d/default-tag))})

(defn create!
  "Create a Closeable owner at a fresh absolute path using a fresh host UUID.
   Configure with (p/with-checkpoints owner {:exclusive? true})."
  [path epoch]
  (managed/attach! path epoch true spec))

(defn reopen!
  "Reacquire ownership and verify the original store and retained history."
  [path epoch]
  (managed/attach! path epoch false spec))

(defn collect!
  "Sweep unprotected versions of a configured owner under exclusive access."
  [owner]
  (managed/collect! owner))
