(ns yggdrasil.convergent.managed-gset
  "Dedicated JVM GSet owner. See docs/WORLD_VERSIONS.md for enrollment,
   recovery and the host's obligations. Use only via the checkpoint API."
  (:require [yggdrasil.convergent.gset :as native]
            [yggdrasil.convergent.managed :as managed]))

(def ^:private spec
  {:kind :managed-gset :layout ::managed-gset-v1 :marker ::format
   :fields [:root] :elements native/elements
   :factory #(native/map->GSet (assoc % :dirty? false))})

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
