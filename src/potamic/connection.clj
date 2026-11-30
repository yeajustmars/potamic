(ns potamic.connection
  "Wraps `taoensso.carmine` connections for custom data backends (e.g. Kvrocks)."
  (:require [clojure.string :as string]
            [taoensso.encore :as enc]
            [taoensso.carmine :as car]
            [taoensso.carmine
             (protocol    :as protocol)
             (connections :as conns)])
  (:import [java.io EOFException Writer]
           [java.net SocketException SocketTimeoutException]
           [org.apache.commons.pool2.impl GenericKeyedObjectPool]))

(def ^:const default-socket-timeout-ms
  "Default socket SO_TIMEOUT read timeout (60s) applied by `pcar` when neither
   `:timeout-ms` nor `:read-timeout-ms` is explicitly set in `:spec`."
  60000)

(defmethod print-method taoensso.carmine.connections.ConnectionPool
  [p ^Writer w]
  (let [raw-pool (:pool p)
        closed?  (when (instance? GenericKeyedObjectPool raw-pool)
                   (.isClosed ^GenericKeyedObjectPool raw-pool))]
    (.write w (str "#potamic/ConnectionPool{:closed? " (boolean closed?) "}"))))

(def pool-boolean-aliases
  {"block-when-exhausted"  :block-when-exhausted?
   "block-when-exhausted?" :block-when-exhausted?
   "lifo"                  :lifo?
   "lifo?"                 :lifo?
   "test-on-borrow"        :test-on-borrow?
   "test-on-borrow?"       :test-on-borrow?
   "test-on-return"        :test-on-return?
   "test-on-return?"       :test-on-return?
   "test-while-idle"       :test-while-idle?
   "test-while-idle?"      :test-while-idle?})

(def pool-numeric-keys
  #{:max-total-multiplier
    :max-idle-multiplier
    :min-idle
    :max-total
    :max-total-per-key
    :max-idle-per-key
    :min-idle-per-key
    :max-wait-ms
    :time-between-eviction-runs-ms
    :num-tests-per-eviction-run
    :min-evictable-idle-time-ms
    :soft-min-evictable-idle-time-ms})

(def spec-numeric-keys
  #{:timeout-ms
    :conn-timeout-ms
    :read-timeout-ms
    :max-retries
    :retry-sleep-ms})

(defn coerce-scalar
  [v]
  (cond
    (not (string? v)) v
    (= "true" (string/lower-case v)) true
    (= "false" (string/lower-case v)) false
    (re-matches #"-?\d+" v) (Long/parseLong v)
    (re-matches #"-?\d+\.\d+" v) (Double/parseDouble v)
    :else v))

(defn normalize-pool-opts
  "Normalizes pool options (from Clojure maps or URI query params) into
   exact keys/types accepted by Carmine 3.5.0's `set-pool-option`."
  [m]
  (reduce-kv
    (fn [acc k v]
      (let [k-str   (-> (name k) string/lower-case (string/replace #"_" "-"))
            norm-k  (or (get pool-boolean-aliases k-str)
                        (keyword k-str))
            coerced (coerce-scalar v)
            final-v (if (and (contains? pool-numeric-keys norm-k)
                             (integer? coerced))
                      (int coerced)
                      coerced)]
        (assoc acc norm-k final-v)))
    {}
    m))

(defn extract-uri-tuning-opts
  "Extracts `:pool-opts`, `:spec-opts`, and `:clean-uri` from a URI string."
  [uri-str]
  (if-not (and (string? uri-str) (string/includes? uri-str "?"))
    {:clean-uri uri-str :pool-opts {} :spec-opts {}}
    (let [[base-uri raw-query] (string/split uri-str #"\?" 2)
          pairs (for [part (string/split raw-query #"&")
                      :when (seq part)]
                  (string/split part #"=" 2))]
      (reduce
        (fn [acc [raw-k raw-v]]
          (let [k-str (-> raw-k string/lower-case (string/replace #"_" "-"))
                k-kw  (keyword k-str)
                val   (coerce-scalar (or raw-v ""))]
            (cond
              (= k-str "mode")
              acc

              (or (contains? pool-boolean-aliases k-str)
                  (contains? pool-numeric-keys k-kw))
              (update acc :pool-opts merge (normalize-pool-opts {k-str val}))

              (contains? spec-numeric-keys k-kw)
              (assoc-in acc [:spec-opts k-kw] (int val))

              :else
              (update acc :kept-params (fnil conj [])
                      (if raw-v (str raw-k "=" raw-v) raw-k)))))
        {:clean-uri base-uri :pool-opts {} :spec-opts {}}
        pairs))))

(defn finalize-clean-uri
  [{:keys [clean-uri kept-params]}]
  (if (seq kept-params)
    (str clean-uri "?" (string/join "&" kept-params))
    clean-uri))

(defn make-connection-pool
  "Makes a self-healing Apache Commons Pool 2 connection pool.
   Accepts keyword args OR a single options map, forwarding all Carmine 3.5.0
   GenericKeyedObjectPool options directly to `car/connection-pool`."
  [& args]
  (let [raw-opts        (cond
                          (and (= 1 (count args)) (map? (first args))) (first args)
                          (empty? args) {}
                          :else (apply hash-map args))
        opts            (normalize-pool-opts raw-opts)
        cpu-cores       (.availableProcessors (Runtime/getRuntime))
        mult            (get opts :max-total-multiplier 8)
        idle-mult       (get opts :max-idle-multiplier 0.75)
        max-total       (or (:max-total-per-key opts) (* cpu-cores mult))
        max-idle        (or (:max-idle-per-key opts) (int (* max-total idle-mult)))
        min-idle        (or (:min-idle-per-key opts) (:min-idle opts) 0)
        defaults        {:max-total-per-key             max-total
                         :max-idle-per-key              max-idle
                         :min-idle-per-key              min-idle
                         :max-wait-ms                   10000
                         :test-on-borrow?               true
                         :test-while-idle?              true
                         :time-between-eviction-runs-ms 30000
                         :min-evictable-idle-time-ms    120000
                         :num-tests-per-eviction-run    -1}
        extra-pool-opts (dissoc opts
                                :max-total-multiplier
                                :max-idle-multiplier
                                :min-idle)]
    (car/connection-pool (merge defaults extra-pool-opts))))

(defn retryable-conn-error?
  "Returns true if `t` is a broken/stale socket error or transient READONLY
   replica error during failover. Excludes SocketTimeoutException."
  [^Throwable t]
  (boolean
    (when t
      (let [^Throwable cause (or (ex-cause t) t)
            msg              (or (.getMessage t) "")
            cmsg             (or (.getMessage cause) "")]
        (and (not (instance? SocketTimeoutException t))
             (not (instance? SocketTimeoutException cause))
             (or (= "taoensso.carmine.connections" (:ns (ex-data t)))
                 (instance? EOFException t)
                 (instance? EOFException cause)
                 (instance? SocketException t)
                 (instance? SocketException cause)
                 (string/starts-with? msg "READONLY")
                 (string/starts-with? cmsg "READONLY")
                 (string/includes? msg "Broken pipe")
                 (string/includes? cmsg "Broken pipe")
                 (string/includes? msg "Connection reset")
                 (string/includes? cmsg "Connection reset")))))))

(defn -with-default-timeout
  "Injects `:read-timeout-ms` (60s) at execution time only when neither
   `:timeout-ms` nor `:read-timeout-ms` is set—keeping Carmine's 4s TCP connect
   timeout intact while preventing infinite socket read hangs."
  [conn-opts]
  (if (and (map? conn-opts)
           (map? (:spec conn-opts))
           (nil? (get-in conn-opts [:spec :timeout-ms]))
           (nil? (get-in conn-opts [:spec :read-timeout-ms])))
    (assoc-in conn-opts [:spec :read-timeout-ms] default-socket-timeout-ms)
    conn-opts))

#_:clj-kondo/ignore
(enc/defalias parse protocol/parse)
#_:clj-kondo/ignore
(enc/defalias return protocol/return)

(defn -run-pcar*
  [conn-opts kvrocks-fn redis-fn & [opts]]
  (let [effective-opts (-with-default-timeout conn-opts)
        spec           (:spec effective-opts)
        max-retries    (or (:max-retries opts) (:max-retries spec) 1)
        retry-sleep-ms (or (:retry-sleep-ms opts) (:retry-sleep-ms spec) 150)
        nested?        (some? protocol/*context*)
        attempt-fn     (fn []
                         (let [[pool conn] (conns/pooled-conn effective-opts)
                               backend     (get-in conn [:spec :backend])
                               db          (or (get-in conn [:spec :db]) 0)
                               ?stashed    (when protocol/*context*
                                             (protocol/execute-requests :get-replies :as-pipeline))]
                           (try
                             (let [resp (if (= backend :kvrocks)
                                          (kvrocks-fn conn db)
                                          (redis-fn conn))]
                               (conns/release-conn pool conn)
                               resp)
                             (catch Throwable t
                               (conns/release-conn pool conn t)
                               (throw t))
                             (finally
                               (when ?stashed
                                 (parse nil (enc/run! return ?stashed)))))))]
    (loop [attempt 0]
      (let [[ok? res] (try
                        [true (attempt-fn)]
                        (catch Throwable t
                          [false t]))]
        (if ok?
          res
          (if (and (not nested?)
                   (< attempt max-retries)
                   (retryable-conn-error? res))
            (do
              (when (pos? retry-sleep-ms)
                (Thread/sleep retry-sleep-ms))
              (recur (inc attempt)))
            (throw res)))))))

(defmacro pcar
  "Implements `taoensso.carmine/wcar` supporting both Redis and Kvrocks backends,
   with default socket read timeout and configurable retry on stale sockets / READONLY failover."
  [conn-opts & args]
  (let [pipeline? (= :as-pipeline (first args))
        cmds      (if pipeline? (rest args) args)
        cmd-count (count cmds)
        g-conn    (gensym "conn")
        g-db      (gensym "db")
        g-raw     (gensym "raw")
        g-trimmed (gensym "trimmed")
        args*     (if pipeline?
                    `(:as-pipeline (car/auth (str ~g-db)) ~@cmds)
                    `((car/auth (str ~g-db)) ~@cmds))]
    `(-run-pcar*
       ~conn-opts
       (fn [~g-conn ~g-db]
         (let [~g-raw (protocol/with-context ~g-conn
                        (protocol/with-replies ~@args*))]
           (if (vector? ~g-raw)
             (let [~g-trimmed (subvec ~g-raw 1)]
               ~(if (and (not pipeline?) (= cmd-count 1))
                  `(first ~g-trimmed)
                  g-trimmed))
             ~g-raw)))
       (fn [~g-conn]
         (protocol/with-context ~g-conn
           (protocol/with-replies ~@args))))))
