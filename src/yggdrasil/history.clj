(ns yggdrasil.history
  "Incremental reachability for immutable, single-parent histories.
   Each name and each distinct live child contribute one incoming reference.
   Only the first and last reference propagate to a parent.")

(def empty-index
  "Start with no roots. Adapters may associate their own namespaced keys."
  {:roots {} :refs {} :parents {} :entries {}})

(defn- acquire [index tip discover]
  (loop [state index id tip]
    (if-let [n (get (:refs state) id)]
      ;; On a single parent path, a second visit to a newly discovered
      ;; version is a cycle. A previously live node ends the traversal.
      (if (contains? (:refs index) id)
        (assoc-in state [:refs id] (inc n))
        (throw (ex-info "Cyclic version history" {:type ::cycle :id id})))
      (let [result (discover state id)]
        (when-not (and (vector? result) (= 2 (count result)))
          (throw (ex-info "Expected [parent index]" {:type ::invalid-discovery :id id})))
        (let [[parent next-state] result]
          (when-not (and (map? next-state) (map? (:entries next-state))
                         (every? #(identical? (% state) (% next-state)) [:refs :parents :roots]))
            (throw (ex-info "Discovery must preserve the history index" {:type ::invalid-discovery :id id})))
          (let [linked (-> next-state
                           (assoc-in [:refs id] 1)
                           (assoc-in [:parents id] parent))]
            (if (some? parent) (recur linked parent) linked)))))))

(defn- release [index tip]
  (loop [state index id tip]
    (let [n (get (:refs state) id)]
      (if (> n 1)
        (assoc-in state [:refs id] (dec n))
        (let [parent (get (:parents state) id)
              dropped (-> state
                          (update :refs dissoc id)
                          (update :parents dissoc id)
                          (update :entries dissoc id))]
          (if (some? parent) (recur dropped parent) dropped))))))

(defn move
  "Return a draft for replacing the slot-to-ID map before by after.
   Start with empty-index and {}. Use non-nil IDs and immutable parent links.
   For each newly live ID call (discover index id) to verify its record and
   return [parent-or-nil updated-index]. Preserve :refs, :parents and :roots.
   Optional metadata in :entries is evicted when the ID ceases to be live.
   Install new references before dropping old ones to preserve shared paths.
   The caller owns authorization, exclusive storage and durable installation."
  [index before after discover]
  (when-not (and (map? before) (= before (:roots index))
                 (map? after) (every? some? (vals after)))
    (throw (ex-info "Expected the current and proposed root maps" {:type ::invalid-roots})))
  (let [linked (reduce-kv (fn [acc slot id]
                            (if (= id (get before slot)) acc (acquire acc id discover)))
                          index after)]
    (assoc (reduce-kv (fn [acc slot id]
                        (if (= id (get after slot)) acc (release acc id)))
                      linked before)
           :roots after)))
