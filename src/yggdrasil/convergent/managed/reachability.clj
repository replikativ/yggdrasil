(ns ^:no-doc yggdrasil.convergent.managed.reachability
  "Incremental reachability for immutable, acyclic single-parent histories.
   refs[id] counts direct names plus distinct live children. parents has
   exactly the same domain. Only a first or last reference propagates.
   A draft is private to the transition until the directory CAS succeeds.")

(def empty-index {:refs {} :parents {} :payload #{} :tags {}})

(defn- acquire [index tip discover]
  (loop [state index id tip]
    (if-let [n (get (:refs state) id)]
      (assoc-in state [:refs id] (inc n))
      (let [[parent next-state] (discover state id)
            linked (-> next-state
                       (assoc-in [:refs id] 1)
                       (assoc-in [:parents id] parent))]
        (if parent (recur linked parent) linked)))))

(defn- release [index tip]
  (loop [state index id tip]
    (let [n (get (:refs state) id)]
      (if (> n 1)
        (assoc-in state [:refs id] (dec n))
        (let [parent (get (:parents state) id)
              dropped (-> state
                          (update :refs dissoc id)
                          (update :parents dissoc id)
                          (update :tags dissoc id))]
          (if parent (recur dropped parent) dropped))))))

(defn move
  "Install new references before dropping old ones so a move from a tip
   to a descendant never momentarily unlinks their shared prefix. discover
   checks the new commit and payload and returns [parent updated-index].
   Payload marks only avoid redundant reads of immutable objects. They do
   not confer ownership and must never be used to decide what to sweep."
  [index before after discover]
  (let [linked (reduce-kv (fn [acc slot id]
                            (if (= id (get before slot)) acc (acquire acc id discover)))
                          index after)]
    (reduce-kv (fn [acc slot id]
                 (if (= id (get after slot)) acc (release acc id)))
               linked before)))
