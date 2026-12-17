(ns konserve-sync.http
  "HTTP transport for bounded, immutable UUID objects. Mount under a
  host-authenticated prefix, on a store with compatible Fressian handlers."
  (:require [clojure.core.async :as a]
            #?(:clj [konserve.binary :as binary])
            #?(:clj [konserve.core :as k])
            #?(:clj [konserve.protocols :as p])
            #?(:clj [konserve.serializers :as ser]))
  #?(:clj (:import [java.net URI]
                   [java.net.http HttpClient HttpRequest HttpResponse$BodyHandlers]
                   [java.time Duration]
                   [java.io ByteArrayOutputStream])))

#?(:clj
   (defn- encode [store value]
     (let [out (ByteArrayOutputStream.)]
       (p/-serialize (or (get-in store [:serializers :FressianSerializer])
                         (ser/fressian-serializer)) out (atom {}) value)
       (.toByteArray out))))

#?(:clj
   (defn response
     "Ring response for a GET suffix /kind/uuid. authorize must return
     :edn or :binary for an exposed immutable object, nil otherwise. Bind
     it to the authenticated request and snapshot. Runs on a blocking thread."
     [store authorize suffix]
     (let [[_ op id] (re-matches #"/(meta|edn|binary)/([a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12})" suffix)
           key (some-> id parse-uuid)
           kind (when key (authorize key))
           reply (fn [status body]
                   {:status status :headers {"Cache-Control" "no-store"
                                             "Content-Type" "application/octet-stream"}
                    :body body})
           opts {:sync? true}
           absent (Object.)]
       (if-not (and (#{:binary :edn} kind) (or (= "meta" op) (= op (name kind))))
         (reply 403 nil)
         (let [bytes (case op
                       "meta" (some->> (k/get-meta store key nil opts) (encode store))
                       "edn" (let [value (k/get store key absent opts)]
                               (when-not (identical? absent value) (encode store value)))
                       "binary" (k/bget store key (binary/to-bytes opts) opts))]
           (cond
             (not= kind (authorize key)) (reply 403 nil)
             (nil? bytes) (reply 404 nil)
             :else (reply 200 bytes)))))))

(defn- failure [status]
  (ex-info "Remote Konserve read failed" {:status status}))

#?(:cljs
   (defn- request [url]
     (let [ch (a/promise-chan)]
       (-> (js/fetch url #js {:redirect "error" :cache "no-store"})
           (.then (fn [r]
                    (case (.-status r)
                      200 (.arrayBuffer r)
                      404 nil
                      (throw (failure (.-status r))))))
           (.then #(if % (a/put! ch (js/Uint8Array. %)) (a/close! ch)))
           (.catch #(a/put! ch %)))
       ch))
   :clj
   (defn- request [^HttpClient client url]
     (let [req (-> (HttpRequest/newBuilder (URI/create url))
                   (.timeout (Duration/ofSeconds 30)) .GET .build)
           r (.send client req (HttpResponse$BodyHandlers/ofByteArray))]
       (case (.statusCode r)
         200 (.body r)
         404 nil
         (throw (failure (.statusCode r)))))))

(defn fetcher
  "Create a pull/store fetch function. Base URL excludes trailing slash.
  Browser uses same-origin cookies. JVM callers may supply an HttpClient."
  [base & [client]]
  (let [client #?(:clj (or client (HttpClient/newHttpClient)) :cljs client)]
    (fn [kind key {:keys [sync?]}]
      (when-not (and (uuid? key) (#{:binary :edn :meta} kind))
        (throw (ex-info "Expected object kind and UUID" {:kind kind})))
      (let [url (str base "/" (name kind) "/" key)]
        #?(:clj (if sync? (request client url)
                    (a/thread (try (request client url) (catch Exception e e))))
           :cljs (if sync? (throw (js/Error. "Browser reads require async mode"))
                     (request url)))))))
