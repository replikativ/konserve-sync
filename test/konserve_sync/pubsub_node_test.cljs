(ns konserve-sync.pubsub-node-test
  (:require [cljs.core.async :refer [<!]]
            [cljs.test :refer-macros [async deftest is]]
            [kabel.pubsub.protocol :as proto]
            [konserve.core :as k]
            [konserve.memory :refer [new-mem-store]]
            [konserve-sync.pubsub :as pubsub])
  (:require-macros [cljs.core.async.macros :refer [go]]))

(defn- stored-bytes [store key]
  (k/bget store key
          (fn [{:keys [input-stream]}]
            (go input-stream))))

(deftest binary-handshake-roundtrip
  (async done
         (go
           (let [source (<! (new-mem-store))
                 target (<! (new-mem-store))
                 expected (js/Uint8Array. #js [0 1 127 128 255])
                 _ (<! (k/bassoc source :blob expected))
                 item (<! (proto/-handshake-items
                           (pubsub/server-store-strategy source {}) {}))
                 result (<! (proto/-apply-handshake-item
                             (pubsub/store-sync-strategy target {}) item))
                 actual (<! (stored-bytes target :blob))]
             (is (:binary? item))
             (is (= {:ok true} result))
             (is (= [0 1 127 128 255]
                    (vec (js/Array.from actual))))
             (done)))))

(deftest assoc-in-publish-replays-and-skips-without-crashing
  (async done
         (go
           (let [store (<! (new-mem-store))
                 strategy (pubsub/store-sync-strategy store {})]
             (<! (k/assoc store :root {:a 1}))
             (is (= {:ok true} (<! (proto/-apply-publish
                                    strategy {:key :root :key-vec [:root :b]
                                              :value 2 :operation :assoc-in}))))
             (is (= {:a 1 :b 2} (<! (k/get store :root))))
             ;; under a scalar, assoc-in would throw inside the memory store's
             ;; own go block and end the process; the replay is skipped
             (<! (k/assoc store :scalar 9))
             (is (= {:ok true} (<! (proto/-apply-publish
                                    strategy {:key :scalar :key-vec [:scalar :c]
                                              :value 3 :operation :assoc-in}))))
             (is (= 9 (<! (k/get store :scalar))))
             (done)))))
