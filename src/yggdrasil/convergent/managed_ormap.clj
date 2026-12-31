(ns yggdrasil.convergent.managed-ormap
  "Dedicated JVM ORMap owner. See docs/WORLD_VERSIONS.md for enrollment,
   recovery and the host's obligations. Use only via the checkpoint API."
  (:require [hasch.core :as hasch]
            [yggdrasil.convergent.durable :as d]
            [yggdrasil.convergent.ormap :as native]
            [yggdrasil.convergent.managed :as managed]))

(defn- entry-tag [entry]
  (when (and (vector? entry) (= 4 (count entry)))
    (let [[prefix tag key] entry
          id (when (string? tag) (parse-uuid tag))]
      (when (and id (= 4 (.version ^java.util.UUID id))
                 (= tag (str id)) (= prefix (str (hasch/uuid key))))
        tag))))

(defn- elements [{:keys [adds removals]}]
  ;; Project the native multi-value map in one pass over each half.
  (let [retired (into #{} (map second) removals)]
    (reduce (fn [live [_ tag key value]]
              (if (retired tag) live (update live key (fnil conj #{}) value)))
            {} adds)))

(def ^:private spec
  {:kind :managed-ormap :layout ::managed-ormap-v1 :marker ::format
   :behavior [:ormap-entry-order :uuid-v4-string :multi-value] :tag-of entry-tag
   :comparator d/compare-ormap-entries
   :fields [:adds :removals] :elements elements
   :factory #(native/map->ORMap (assoc % :dirty false :merge-fn nil))})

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
