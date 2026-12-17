(ns konserve-sync.pull-test
  (:require [clojure.core.async :refer [<!! thread]]
            [clojure.test :refer [deftest is]]
            [konserve.binary :as binary]
            [konserve.core :as k]
            [konserve.memory :as mem]
            [konserve-sync.http :as http]
            [konserve-sync.pull :as pull]))

(def sync-opts {:sync? true})

(deftest scoped-reads
  (let [source (<!! (mem/new-mem-store))
        [id blob missing] (repeatedly 3 random-uuid)
        grants {id :edn blob :binary missing :edn}
        read! (fn [op key]
                (let [{:keys [status body]} (http/response source grants (str "/" (name op) "/" key))]
                  (case status 200 body 404 nil (throw (ex-info "Denied" {:status status})))))
        remote (pull/store (fn [op key opts]
                             (if (:sync? opts) (read! op key) (thread (read! op key)))))]
    (k/assoc source id {:v false :n nil} sync-opts)
    (k/bassoc source blob (byte-array [1 2 3]) sync-opts)
    (is (false? (k/get-in remote [id :v] :absent sync-opts)))
    (is (nil? (k/get-in remote [id :n] :absent sync-opts)))
    (is (= :absent (<!! (k/get remote missing :absent))))
    (is (= :edn (:type (<!! (k/get-meta remote id)))))
    (is (true? (k/exists? remote id sync-opts)))
    (is (= [1 2 3] (vec (k/bget remote blob (binary/to-bytes sync-opts) sync-opts))))
    (is (= [1 2 3] (vec (<!! (k/bget remote blob (binary/to-bytes))))))
    (is (thrown? Exception (k/assoc remote id 0 sync-opts)))
    (is (thrown? Exception (k/get remote blob nil sync-opts)))
    (is (thrown? Exception (k/get remote (random-uuid) nil sync-opts)))
    (is (= 403 (:status (http/response source grants "/edn/../../invalid"))))
    (let [calls (atom 0)]
      (is (= 403 (:status (http/response source (fn [_] (when (= 1 (swap! calls inc)) :edn))
                                         (str "/edn/" id))))))))
