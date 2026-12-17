(ns konserve-sync.kabel
  "Connection-local immutable reads. Install inside Kabel authentication.
  Messages share the existing socket with ordinary RPC and pub/sub traffic."
  (:require [clojure.core.async :as a :refer [go go-loop <! >! alts!]]
            #?(:clj [konserve.core :as k])
            #?(:clj [konserve.protocols :as p])
            #?(:clj [konserve.serializers :as ser]))
  #?(:clj (:import [java.io ByteArrayInputStream ByteArrayOutputStream InputStream])))

(def ^:private frame-size 65536)
(def ^:private window 3)
(def ^:private max-reads 8)
(def ^:private timeout-ms 15000)
(def ^:private object-limit (* 32 1024 1024))

(defn- error [reason]
  (ex-info "Kabel object read failed" {:type reason}))

#?(:clj
   (defn- encoded [store value]
     (let [out (ByteArrayOutputStream.)]
       (p/-serialize (or (get-in store [:serializers :FressianSerializer])
                         (ser/fressian-serializer)) out (atom {}) value)
       (ByteArrayInputStream. (.toByteArray out)))))

#?(:clj
   (defn- send-object! [store authorize out {:keys [id key kind] :as request} ack stop credits]
     (let [principal (:kabel/principal request)
           allowed #(when (and principal (uuid? key)) (authorize principal key))
           expected (allowed)
           send! (fn [message]
                   (when-not (= expected (allowed)) (throw (error ::denied)))
                   (let [[sent port] (a/alts!! [stop [out (assoc message :type ::part :id id)]
                                                (a/timeout timeout-ms)] :priority true)]
                     (when-not (and (= port out) sent) (throw (error ::cancelled)))))
           stream! (fn [^InputStream in]
                     ;; Only this worker owns its outstanding credits. Return
                     ;; them on every exit, including cancellation and failure.
                     (let [held (volatile! 0)]
                       (try
                         (loop [n 0]
                           (let [[v port] (a/alts!! [stop ack credits (a/timeout timeout-ms)] :priority true)]
                             (cond
                               (= port ack)
                               (do
                                 (when-not (and (pos? @held) (= v (- n @held)))
                                   (throw (error ::invalid-frame)))
                                 (vswap! held dec)
                                 (a/offer! credits true)
                                 (recur n))

                               (= port credits)
                               (do
                                 (vswap! held inc)
                                 (let [chunk (.readNBytes in frame-size)
                                       size (alength chunk)]
                                   (when (> (+ (* n frame-size) size) object-limit)
                                     (throw (error ::too-large)))
                                   (send! {:seq n :bytes chunk :last? (< size frame-size)})
                                   (if (= size frame-size) (recur (inc n)) :sent)))

                               :else (throw (error ::cancelled)))))
                         (finally (dotimes [_ @held] (a/offer! credits true))))))
           opts {:sync? true}
           absent (Object.)]
       (when-not (and (#{:binary :edn} expected) (or (= kind :meta) (= expected kind)))
         (throw (error ::denied)))
       (case kind
         :binary (when-not (k/bget store key
                                   (fn [{:keys [input-stream blob]}]
                                     (when (or blob input-stream)
                                       (stream! (if (bytes? blob) (ByteArrayInputStream. blob) input-stream))))
                                   opts)
                   (send! {:missing? true}))
         (:edn :meta)
         (let [value (if (= :meta kind) (k/get-meta store key absent opts) (k/get store key absent opts))]
           (if (identical? absent value)
             (send! {:missing? true})
             (stream! (encoded store value))))))))

#?(:clj
   (defn serve
     "JVM middleware for a pinned store. authorize must return :edn or :binary
     for the authenticated principal and UUID, nil otherwise. Check current
     grants on every call. Run behind validate-middleware."
     [store authorize]
     (fn [[S peer [in out]]]
       (let [pass (a/chan)
             active (atom {})
             credits (a/chan window)]
         (dotimes [_ window] (a/offer! credits true))
         (go-loop []
           (if-let [{:keys [type id] :as m} (<! in)]
             (let [{:keys [ack stop principal]} (@active id)]
               (case type
                 ::read
                 (if (or stop (not (uuid? id)) (>= (count @active) max-reads))
                   (>! out {:type ::part :id id :error ::busy})
                   (let [ack (a/chan window) stop (a/chan)]
                     (swap! active assoc id {:ack ack :stop stop :principal (:kabel/principal m)})
                     (a/thread
                       (try
                         (send-object! store authorize out m ack stop credits)
                         (catch Exception e
                           (let [reason (:type (ex-data e))]
                             (a/alts!! [stop [out {:type ::part :id id
                                                   :error (if (#{::denied ::too-large} reason) reason ::failed)}]
                                        (a/timeout timeout-ms)] :priority true)))
                         (finally (swap! active dissoc id) (a/close! stop))))))
                 ::ack (when (and stop (or (not= principal (:kabel/principal m))
                                           (not (integer? (:seq m))) (not (a/offer! ack (:seq m)))))
                         (a/close! stop))
                 ::cancel (when stop (a/close! stop))
                 (>! pass m))
               (recur))
             (do (doseq [{:keys [stop]} (vals @active)] (a/close! stop)) (a/close! pass))))
         [S peer [pass out]]))))

(defn- assemble [chunks size]
  (let [result #?(:clj (byte-array size) :cljs (js/Uint8Array. size))]
    (doseq [[i chunk] (map-indexed vector chunks)]
      #?(:clj (System/arraycopy chunk 0 result (* i frame-size) (alength ^bytes chunk))
         :cljs (.set result chunk (* i frame-size))))
    result))

(defn- receive [out id inbox cancel]
  (go
    (try
      (loop [chunks []]
        (let [[m port] (alts! (cond-> [] cancel (conj cancel) true (conj inbox (a/timeout timeout-ms))) :priority true)
              {:keys [bytes last? missing?]} m
              n (count chunks)]
          (cond
            (not= port inbox) (throw (error (if (= port cancel) ::cancelled ::timeout)))
            (nil? m) (throw (error ::disconnected))
            (:error m) (throw (error (:error m)))
            (and missing? (zero? n)) nil
            :else
            (let [length (when #?(:clj (bytes? bytes) :cljs (or (instance? js/Uint8Array bytes) (instance? js/Int8Array bytes)))
                           (alength bytes))]
              (when-not (and (= n (:seq m)) length (if last? (< length frame-size) (= length frame-size))
                             (<= (+ (* n frame-size) length) object-limit))
                (throw (error ::invalid-frame)))
              (if last?
                (assemble (conj chunks bytes) (+ (* n frame-size) length))
                (let [[sent p] (alts! [[out {:type ::ack :id id :seq n}] (a/timeout timeout-ms)])]
                  (when-not sent (throw (error (if (= p out) ::disconnected ::timeout))))
                  (recur (conj chunks bytes))))))))
      (catch #?(:clj Throwable :cljs :default) e e))))

(defn client
  "One client per dial target. Install :middleware on the peer and pass
  :fetch! to pull/store. Close :cancel-ch to abandon an outstanding read."
  []
  (let [connection (atom nil)]
    {:middleware
     (fn [[S peer [in out]]]
       (let [pass (a/chan) pending (atom {}) session {:out out :pending pending}]
         (reset! connection session)
         (go-loop []
           (if-let [m (<! in)]
             (do (if (= ::part (:type m))
                   (when-let [ch (@pending (:id m))]
                     (when-not (a/offer! ch m) (a/close! ch)))
                   (>! pass m))
                 (recur))
             (do (compare-and-set! connection session nil)
                 (doseq [ch (vals @pending)] (a/close! ch))
                 (a/close! pass))))
         [S peer [pass out]]))
     :fetch!
     (fn [kind key {:keys [sync? cancel-ch]}]
       #?(:cljs (when sync? (throw (error ::async-only))))
       (let [{:keys [out pending] :as session} @connection
             result (go
                      (if-not session
                        (error ::disconnected)
                        (let [id (random-uuid) ch (a/chan window)]
                          (try
                            (swap! pending assoc id ch)
                            (cond
                              (not (identical? session @connection)) (error ::disconnected)
                              (> (count @pending) max-reads) (error ::busy)
                              :else
                              (let [[ok port] (alts! [[out {:type ::read :id id :kind kind :key key}]
                                                      (a/timeout timeout-ms)])
                                    v (cond
                                        (not= port out) (error ::timeout)
                                        (not ok) (error ::disconnected)
                                        :else (<! (receive out id ch cancel-ch)))]
                                (when (instance? #?(:clj Throwable :cljs js/Error) v)
                                  (alts! [[out {:type ::cancel :id id}] (a/timeout timeout-ms)]))
                                v))
                            (finally (swap! pending dissoc id) (a/close! ch))))))]
         #?(:cljs result
            :clj (if sync?
                   (let [v (a/<!! result)] (if (instance? Throwable v) (throw v) v))
                   result))))}))
