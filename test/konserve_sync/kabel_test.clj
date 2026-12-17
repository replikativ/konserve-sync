(ns konserve-sync.kabel-test
  (:require [clojure.core.async :as a]
            [clojure.test :refer [deftest is]]
            [konserve.binary :as binary]
            [konserve.core :as k]
            [konserve.memory :as mem]
            [konserve-sync.kabel :as wire]
            [konserve-sync.pull :as pull]))

(def opts {:sync? true})

(defn take!! [ch]
  (let [[value port] (a/alts!! [ch (a/timeout 5000)])]
    (if (= port ch) value (throw (ex-info "test timed out" {})))))

(deftest shared-socket
  (let [store (a/<!! (mem/new-mem-store))
        [blob edn missing] (repeatedly 3 random-uuid)
        payload (byte-array (inc (* 8 65536)) (byte 83))
        requests (a/chan 8 (map #(assoc % :kabel/principal :user)))
        replies (a/chan 8)
        {:keys [middleware fetch!]} (wire/client)
        remote (pull/store fetch!)
        allow (fn [p key] (when (= p :user) ({blob :binary edn :edn missing :binary} key)))
        [_ _ [pass]] ((wire/serve store allow) [nil nil [requests replies]])]
    (middleware [nil nil [replies requests]])
    (try
      (k/bassoc store blob payload opts)
      (k/assoc store edn {:a 42 :v false :n nil} opts)
      (let [result (k/bget remote blob (binary/to-bytes))]
        (is (= 42 (k/get-in remote [edn :a] nil opts)))
        (is (false? (k/get-in remote [edn :v] :absent opts)))
        (is (nil? (k/get-in remote [edn :n] :absent opts)))
        (is (= :edn (:type (take!! (k/get-meta remote edn)))))
        (is (true? (k/exists? remote edn opts)))
        (is (thrown? Exception (k/assoc remote edn 0 opts)))
        (is (thrown? Exception (k/get remote blob nil opts)))
        (is (thrown? Exception (k/get remote (random-uuid) nil opts)))
        (is (java.util.Arrays/equals payload ^bytes (take!! result))))
      (is (java.util.Arrays/equals payload ^bytes (k/bget remote blob (binary/to-bytes opts) opts)))
      (is (nil? (take!! (fetch! :binary missing {}))))
      (is (= ::wire/denied (:type (ex-data (take!! (fetch! :binary edn {}))))))
      (a/>!! requests {:type :ping})
      (is (= :ping (:type (take!! pass))))
      (finally (a/close! requests) (a/close! replies)))))

(deftest credit-and-revocation
  (let [store (a/<!! (mem/new-mem-store))
        key (random-uuid) id (random-uuid)
        grant (atom :binary)
        requests (a/chan 8) replies (a/chan 8)]
    (k/bassoc store key (byte-array (* 8 65536)) opts)
    ((wire/serve store (fn [_ _] @grant)) [nil nil [requests replies]])
    (try
      (a/>!! requests {:type ::wire/read :kind :binary :key key :id id :kabel/principal :reader})
      (is (= [0 1 2] (mapv (fn [_] (:seq (take!! replies))) (range 3))))
      (is (nil? (a/poll! replies)))
      (reset! grant nil)
      (a/>!! requests {:type ::wire/ack :id id :seq 0 :kabel/principal :reader})
      (is (= ::wire/denied (:error (take!! replies))))
      (finally (a/close! requests) (a/close! replies)))))

(deftest cancellation-and-disconnect
  (let [{:keys [middleware fetch!]} (wire/client)
        in (a/chan) out (a/chan 4) cancel (a/chan)]
    (middleware [nil nil [in out]])
    (let [result (fetch! :binary (random-uuid) {:cancel-ch cancel})
          request (take!! out)]
      (a/close! cancel)
      (is (= ::wire/cancelled (:type (ex-data (take!! result)))))
      (is (= {:type ::wire/cancel :id (:id request)} (take!! out))))
    (let [result (fetch! :edn (random-uuid) {})]
      (take!! out)
      (a/close! in)
      (is (= ::wire/disconnected (:type (ex-data (take!! result))))))
    (a/close! out)
    (let [new-in (a/chan 2) new-out (a/chan 2)]
      (middleware [nil nil [new-in new-out]])
      (let [result (fetch! :binary (random-uuid) {})
            id (:id (take!! new-out))]
        (a/>!! new-in {:type ::wire/part :id id :seq 1 :last? true :bytes (byte-array 0)})
        (is (= ::wire/invalid-frame (:type (ex-data (take!! result))))))
      (a/close! new-in)
      (a/close! new-out))))

(deftest bulk-reads-share-credit-and-leave-control-traffic-live
  (let [store (a/<!! (mem/new-mem-store))
        [first-key second-key first-id second-id] (repeatedly 4 random-uuid)
        in (a/chan 8) out (a/chan 8)
        [_ _ [pass]] ((wire/serve store (fn [_ _] :binary)) [nil nil [in out]])
        request (fn [id key] (a/>!! in {:type ::wire/read :id id :key key
                                        :kind :binary :kabel/principal :reader}))]
    (try
      (doseq [key [first-key second-key]]
        (k/bassoc store key (byte-array (* 8 65536)) opts))
      (request first-id first-key)
      (dotimes [_ 3] (is (= first-id (:id (take!! out)))))
      (request second-id second-key)
      (a/>!! in {:type :ping})
      (is (= :ping (:type (take!! pass))))
      (is (nil? (a/poll! out)))
      (a/>!! in {:type ::wire/cancel :id first-id})
      (is (= second-id (:id (take!! out))))
      (finally (a/close! in) (a/close! out)))))
