(ns ^:no-doc yggdrasil.convergent.fence
  "Local exclusion for materialization and physical sweep. Konserve's lock
   table is shared by all views of the one admitted store handle."
  (:import [java.util WeakHashMap]
           [java.util.concurrent.locks StampedLock]))

(defonce ^:private ^WeakHashMap gates (WeakHashMap.))

(defn gate ^StampedLock [store]
  (let [key (or (:locks store) store)]
    (locking gates
      (or (.get gates key)
          (let [lock (StampedLock.)]
            (.put gates key lock)
            lock)))))

(defn- busy []
  (ex-info "Checkpoint materialization and sweep cannot overlap" {:type ::busy}))

(defn materialize [store f]
  (let [lock (gate store)
        stamp (.tryReadLock lock)]
    (when (zero? stamp) (throw (busy)))
    (try (f) (finally (.unlockRead lock stamp)))))

(defn sweep [store computation]
  ;; Acquire on invocation. CPS completion can run on a different thread.
  (fn [success failure]
    (let [lock (gate store)
          stamp (.tryWriteLock lock)]
      (if (zero? stamp)
        (failure (busy))
        (let [active (atom true)
              finish (fn [k x]
                       (when (compare-and-set! active true false)
                         (.unlockWrite lock stamp)
                         (k x)))]
          (try
            (computation #(finish success %) #(finish failure %))
            (catch Throwable e
              (if @active (finish failure e) (throw e)))))))))
