(ns konserve-sync.pull
  "Read-only access to individually authorized Konserve objects."
  (:require [clojure.core.async :refer [go]]
            [konserve.protocols :as p]
            [konserve.serializers :as ser]
            [konserve.utils :refer [#?(:clj async+sync) *default-sync-translation*]
             #?@(:cljs [:refer-macros [async+sync]])]
            [superv.async :refer [go-try- <?-]]))

(defn- unsupported []
  (throw (ex-info "Remote store supports reads without revisions only" {:type ::unsupported})))

(defn- decode [serializers bytes]
  (p/-deserialize (:FressianSerializer serializers) (atom {})
                  #?(:clj (java.io.ByteArrayInputStream. bytes) :cljs bytes)))

(defrecord RemoteStore [fetch! serializers locks]
  p/PAssocSerializers
  (-assoc-serializers [this codecs] (assoc this :serializers codecs))

  p/PEDNKeyValueStore
  (-exists? [this key opts]
    (async+sync (:sync? opts) *default-sync-translation*
                (go-try- (some? (<?- (p/-get-meta this key opts))))))
  (-get-meta [_ key opts]
    (async+sync (:sync? opts) *default-sync-translation*
                (go-try- (when-let [bytes (<?- (fetch! :meta key opts))]
                           (decode serializers bytes)))))
  (-get-in [_ path not-found opts]
    (async+sync (:sync? opts) *default-sync-translation*
                (go-try-
                 (when (:with-revision? opts) (unsupported))
                 (if-let [bytes (<?- (fetch! :edn (first path) opts))]
                   (get-in (decode serializers bytes) (rest path) not-found)
                   not-found))))
  (-update-in [_ _ _ _ _] (unsupported))
  (-assoc-in [_ _ _ _ _] (unsupported))
  (-dissoc [_ _ _] (unsupported))

  p/PBinaryKeyValueStore
  (-bget [_ key cb opts]
    (async+sync (:sync? opts) *default-sync-translation*
                (go-try-
                 (when-let [bytes (<?- (fetch! :binary key opts))]
                   (<?- (cb #?(:clj {:blob bytes :input-stream (java.io.ByteArrayInputStream. bytes)
                                     :size (alength ^bytes bytes)}
                               :cljs {:blob bytes :size (.-length bytes)})))))))
  (-bassoc [_ _ _ _ _] (unsupported)))

(defn store
  "fetch! takes [kind key opts]. Return Fressian (:edn, :meta) or raw
  (:binary) bytes, nil for missing. In async mode return a channel, with
  exceptions delivered as values. Only connect to trusted publishers."
  [fetch!]
  (->RemoteStore fetch! {:FressianSerializer (ser/fressian-serializer)} (atom {})))
