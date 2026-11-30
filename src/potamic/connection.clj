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
  "Default socket read/connect timeout (60s) applied by `pcar` when `:timeout-ms`
   is not explicitly set in `:spec`."
  60000)

(defmethod print-method taoensso.carmine.connections.ConnectionPool
  [p ^Writer w]
  (let [raw-pool (:pool p)
        closed?  (when (instance? GenericKeyedObjectPool raw-pool)
                   (.isClosed ^GenericKeyedObjectPool raw-pool))]
    (.write w (str "#potamic/ConnectionPool{:closed? " (boolean closed?) "}"))))

(defn make-connection-pool
  "Makes a self-healing Apache Commons Pool 2 connection pool based on CPU cores.

  Defaults to:
  - max-total-per-key             = CPU cores * 8
  - max-idle-per-key              = int(max-total * 0.75)
  - min-idle-per-key              = 0
  - max-wait-ms                   = 10000
  - test-on-borrow?               = true
  - test-while-idle?              = true
  - time-between-eviction-runs-ms = 30000
  - min-evictable-idle-time-ms    = 120000"
  [& {:keys [max-total-multiplier max-idle-multiplier min-idle max-wait-ms
             test-on-borrow? test-while-idle?
             time-between-eviction-runs-ms min-evictable-idle-time-ms
             num-tests-per-eviction-run]
      :or {max-total-multiplier          8
           max-idle-multiplier           0.75
           min-idle                      0
           max-wait-ms                   10000
           test-on-borrow?               true
           test-while-idle?              true
           time-between-eviction-runs-ms 30000
           min-evictable-idle-time-ms    120000
           num-tests-per-eviction-run    -1}}]
  (let [cpu-cores (.availableProcessors (Runtime/getRuntime))
        max-total (* cpu-cores max-total-multiplier)
        max-idle  (int (* max-total max-idle-multiplier))]
    (car/connection-pool
      {:max-total-per-key             max-total
       :max-idle-per-key              max-idle
       :min-idle-per-key              min-idle
       :max-wait-ms                   max-wait-ms
       :test-on-borrow?               test-on-borrow?
       :test-while-idle?              test-while-idle?
       :time-between-eviction-runs-ms time-between-eviction-runs-ms
       :min-evictable-idle-time-ms    min-evictable-idle-time-ms
       :num-tests-per-eviction-run    num-tests-per-eviction-run})))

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
  [conn-opts]
  (if (and (map? conn-opts)
           (map? (:spec conn-opts))
           (nil? (get-in conn-opts [:spec :timeout-ms])))
    (assoc-in conn-opts [:spec :timeout-ms] default-socket-timeout-ms)
    conn-opts))

#_:clj-kondo/ignore
(enc/defalias parse protocol/parse)
#_:clj-kondo/ignore
(enc/defalias return protocol/return)

(defn -run-pcar*
  [conn-opts kvrocks-fn redis-fn & [{:keys [retry-sleep-ms] :or {retry-sleep-ms 150}}]]
  (let [effective-opts (-with-default-timeout conn-opts)
        nested?        (some? protocol/*context*)
        attempt        (fn []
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
    (try
      (attempt)
      (catch Throwable t
        (if (and (not nested?) (retryable-conn-error? t))
          (do
            (when (pos? retry-sleep-ms)
              (Thread/sleep retry-sleep-ms))
            (attempt))
          (throw t))))))

(defmacro pcar
  "Implements `taoensso.carmine/wcar` supporting both Redis and Kvrocks backends,
   with default socket timeout and single-retry recovery on stale sockets / READONLY failover."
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
