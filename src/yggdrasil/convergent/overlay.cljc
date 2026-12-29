(ns ^:no-doc yggdrasil.convergent.overlay
  "`Overlayable` for convergent (CRDT) systems — the UNIFORM isolate primitive.

   `overlay` clones the system with fresh mutable state at its current value; you
   mutate the clone in isolation (its normal functional ops); `merge-down!` joins
   the clone back into the parent; `discard!` drops it. Because isolation is a
   clone (fresh atoms over the SAME content-addressed store — immutable nodes), it
   works for ANY convergent system — G-Set, 2P-Set, OR-Set — so a CRDT isolates
   WITHOUT needing the named-branch model. This is what resolves the 2P/OR-Set
   `branch!`-no-op residue.

   `branch!` (Branchable) = a durable NAMED ref (git/datahike model). `overlay`
   (this) = a transient ISOLATED WORKSPACE with a fork→merge-down/discard
   lifecycle (the spindel-fork model). Complementary, not redundant.

   ISOLATED up to the store: until `merge-down!`, nothing done in or through an overlay
   changes what reopening the parent's store gives. The overlay's system has branch
   heads of its own (`durable/isolate`): `flush!`, `commit!`, `branch!`, `checkout`,
   `merge!` work on those, in memory, and go away with the overlay. Only the parent can
   run a GC; run through the handle the overlay was taken from, it spares what live
   overlays hold.

   `mode :frozen` (isolate at the current value) is the proven path. The
   live-tracking modes `:following`/`:gated` are thin here — `advance!` re-joins
   the parent's current state into the overlay; the sequence-lock/gated machinery
   is deferred until an agent-tracking case needs it."
  (:refer-clojure :exclude [await])
  (:require [yggdrasil.protocols :as p]
            [yggdrasil.types :as t]
            [yggdrasil.convergent :as c]
            [yggdrasil.convergent.durable :as d]
            #?(:clj  [is.simm.partial-cps.async :refer [async await]]
               :cljs [is.simm.partial-cps.async :refer [await]])
            #?(:clj [yggdrasil.macros :refer [async+sync]]))
  #?(:cljs (:require-macros [yggdrasil.macros :refer [async+sync]]
                            [is.simm.partial-cps.async :refer [async]])))

(defn overlay?
  "True if `x` is an Overlay (convergent `t/Overlay`, `DatahikeOverlay`, or
   `GitOverlay`) rather than a plain system. All three overlay records carry
   `:parent` + `:local-writes` + `:mode`; no system does — so this distinguishes a
   forked overlay value from a root system value (the spindel ygg-signal deref
   seam relies on it to unwrap)."
  [x]
  (and (record? x)
       (contains? x :local-writes)
       (contains? x :parent)
       (contains? x :mode)))

(defn overlay-system
  "The Overlay's isolated, WRITABLE system — mutate it with the parent's normal
   ops. For `:frozen` it's a clone (snapshot + own writes); for `:following` it's
   an empty DELTA holding only the overlay's own writes (read the effective value
   with `overlay-value`, which joins it with the live parent). Uniform across all
   overlay kinds (convergent / datahike / git) — each holds its writable system in
   the `:local-writes` atom."
  [overlay]
  @(:local-writes overlay))

(defn- seat
  "What the overlay `ov`, now holding `current`, holds for `system`: a convergent one
   gets the overlay's isolation if it was not derived from `current`. The other overlay
   kinds hold a system on a branch of its own, which is isolated already."
  [ov system current]
  (if (instance? #?(:clj yggdrasil.types.Overlay :cljs t/Overlay) ov)
    (d/isolate-like system current)
    system))

(defn reseat-overlay!
  "Replace the overlay's isolated writable system with `system` — a DIRECT re-seat
   (no mutator). Supported API for callers that have ALREADY computed the new
   writable value (e.g. after folding parent state into a child overlay); use
   `overlay-swap!` when you instead have a value-semantic mutator. Isolates callers
   from the `:local-writes` field shape — do NOT `(reset! (:local-writes ov) …)`
   directly. Returns the overlay."
  [overlay system]
  (swap! (:local-writes overlay) #(seat overlay system %))
  overlay)

(defn overlay-swap!
  "Apply value-semantic mutator `f` (system → new-system, possibly async) to the
   overlay's isolated writable system and RE-SEAT the result in `:local-writes`.
   Returns the overlay. (async+sync — `f` may return an async value.)

   Use this instead of mutating `(overlay-system ov)` in place: a value-semantic
   CRDT op returns a NEW system, so the overlay (a conn over `:local-writes`) must
   adopt it.

   Seated by compare-and-set against the system `f` was given: when another
   writer (a concurrent swap, a merge or advance joining into the overlay)
   changed it meanwhile, `f` runs again on the new system, so no write is
   lost. `f` must therefore be free of side effects beyond its result."
  [ov f]
  ;; the parent no longer carries a runtime mode → platform default.
  (async+sync (:sync? c/default-opts)
              (async
               (let [cell (:local-writes ov)]
                 (loop []
                   (let [cur @cell
                         new (seat ov (await (f cur)) cur)]
                     (if (compare-and-set! cell cur new)
                       ov
                       (recur))))))))

(defn convergent-overlay
  "Build an Overlay over a convergent `parent`. `local-writes-system` is the
   isolated writable system the caller built for the mode:
     :frozen    a CLONE of the parent (snapshot-at-fork + own writes) — does NOT
                see the parent's later evolution.
     :following an EMPTY delta (own writes only); `overlay-value` joins it with
                the LIVE parent on read, so the overlay TRACKS the parent's
                concurrent evolution (the spindel OverlayBackend semantics)."
  [parent mode local-writes-system]
  (t/->Overlay (str (random-uuid)) parent (or mode :frozen) nil
               (d/track-overlay! parent (atom (d/isolate local-writes-system))) (t/now-ms)))

(defn overlay-value
  "The overlay's current EFFECTIVE system (read its value with the parent's
   normal ops, e.g. `elements`):
     :frozen    → the isolated clone (snapshot at fork + own writes).
     :following → the parent's LIVE state JOINED with the overlay's delta — so it
                  reflects the parent's concurrent evolution AND the overlay's own
                  writes (convergent, so the join can't conflict).
   (async+sync — the `:following` join is async on cljs.)"
  [ov]
  (let [parent (:parent ov)]
    (async+sync (:sync? c/default-opts)
                (async
                 (if (= :following (:mode ov))
                   ;; a READ: joined on an isolated view of the parent and not flushed, so
                   ;; neither it nor a write on its result moves the parent's durable head
                   (await (c/-join (d/isolate parent) @(:local-writes ov)
                                   (assoc c/default-opts :flush? false)))
                   @(:local-writes ov))))))

;; The overlay-SIDE methods are generic — they only use the parent's convergent
;; `-join` and the cloned system held in `:local-writes`.
(extend-type #?(:clj yggdrasil.types.Overlay :cljs t/Overlay)
  p/Overlayable
  (base-ref [ov] (:base-snapshot ov))

  (peek-parent
    ([ov] (:parent ov))
    ([ov _opts] (:parent ov)))

  ;; the isolated clone embodies the overlay's writes — diff it against the
  ;; parent for the element-level delta.
  (overlay-writes [ov] @(:local-writes ov))

  ;; :following/:gated — re-join the parent's CURRENT state into the overlay so it
  ;; picks up the parent's advances (thin; no gated sequence-lock yet).
  (advance!
    ([ov] (p/advance! ov c/default-opts))
    ([ov opts]
     ;; a caller may pass a MERGE-OPTIONS map (`:strategy`/`:message`…) with no
     ;; `:sync?`; default it to the platform mode so `async+sync` returns a VALUE
     ;; (not a CPS fn) on the JVM instead of silently seating a continuation.
     (let [opts   (merge c/default-opts opts)
           parent (:parent ov)]
       (async+sync (:sync? opts)
                   (async
                    ;; compare-and-set, as `overlay-swap!`: a write landing
                    ;; during the join is kept
                    (let [cell (:local-writes ov)]
                      (loop []
                        (let [cur @cell
                              joined (await (c/-join cur parent opts))]
                          (when-not (compare-and-set! cell cur joined)
                            (recur)))))
                    ov)))))

  ;; push the overlay's isolated state back into the parent: a convergent join of the
  ;; overlay, the parent value it was taken from, and what the parent's branch durably
  ;; holds by now (`durable/merge-overlay!`). Returns the merged parent (value-semantic).
  (merge-down!
    ([ov] (p/merge-down! ov c/default-opts))
    ([ov opts]
     ;; default `:sync?` (see `advance!`) — the bridge's `merge-to-parent!` calls
     ;; this with a merge-options map lacking `:sync?`; without the default the JVM
     ;; async branch returns a CPS fn that gets seated as the parent's value.
     (let [opts   (merge c/default-opts opts)
           parent (:parent ov)]
       (async+sync (:sync? opts)
                   (async (await (d/merge-overlay! parent @(:local-writes ov) opts)))))))

  ;; abandon the overlay — no head refers to its nodes, so GC reclaims them.
  (discard!
    ([ov] (p/discard! ov nil))
    ([ov _opts] (d/untrack-overlay! (:parent ov) (:local-writes ov)))))
