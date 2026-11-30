(ns potamic.connection-test
  (:require [clojure.core.async :as async :refer [<!!]]
            [clojure.string :as string]
            [clojure.test :as t :refer [deftest is testing use-fixtures]]
            [malli.core :as malli]
            [potamic.connection :as conn :refer [pcar]]
            [potamic.db :as db]
            [potamic.db.validation :as dbv]
            [potamic.queue :as q]
            [potamic.sentinel :as s]
            [potamic.test-util :as tu]
            [taoensso.carmine :as car]
            [taoensso.carmine.connections :as conns]
            [taoensso.carmine.protocol :as proto])
  (:import [org.apache.commons.pool2.impl GenericKeyedObjectPool]))

(use-fixtures :each
              tu/fx-make-conns
              tu/fx-prime-db)

(deftest test__make-connection-pool-defaults-and-overrides
  (testing "potamic.connection/make-connection-pool configures GenericKeyedObjectPool for HAProxy"
    (let [pool-wrapper (conn/make-connection-pool)
          ^GenericKeyedObjectPool raw (:pool pool-wrapper)
          cpu-cores (.availableProcessors (Runtime/getRuntime))]
      (is (true? (.getTestOnBorrow raw)))
      (is (true? (.getTestWhileIdle raw)))
      (is (= 0 (.getMinIdlePerKey raw)))
      (is (= (* cpu-cores 8) (.getMaxTotalPerKey raw)))
      (is (= (int (* cpu-cores 8 0.75)) (.getMaxIdlePerKey raw)))
      (is (= 10000 (.toMillis (.getMaxWaitDuration raw))))
      (is (= 30000 (.toMillis (.getDurationBetweenEvictionRuns raw))))
      (is (= 120000 (.toMillis (.getMinEvictableIdleDuration raw))))
      (is (= -1 (.getNumTestsPerEvictionRun raw))))

    (testing "| custom overrides"
      (let [pool-wrapper (conn/make-connection-pool :min-idle 3
                                                    :max-wait-ms 4000
                                                    :test-on-borrow? false
                                                    :min-evictable-idle-time-ms 60000)
            ^GenericKeyedObjectPool raw (:pool pool-wrapper)]
        (is (= 3 (.getMinIdlePerKey raw)))
        (is (= 4000 (.toMillis (.getMaxWaitDuration raw))))
        (is (false? (.getTestOnBorrow raw)))
        (is (= 60000 (.toMillis (.getMinEvictableIdleDuration raw))))))))

(deftest test__connection-pool-print-method-redaction
  (testing "pr-str on Potamic connection pool never leaks creationStackTrace or passwords"
    (let [c (db/make-conn :uri "kvrocks://topsecret@127.0.0.1:6669/7?mode=redis" :skip-checks? true)
          printed (pr-str (:pool c))]
      (is (= "#potamic/ConnectionPool{:closed? false}" printed))
      (is (not (string/includes? printed "creationStackTrace")))
      (is (not (string/includes? printed "topsecret"))))))

(deftest test__timeout-ms-validation-and-enforcement
  (testing "Optional :timeout-ms passes closed Malli schemas, preserves default spec shape when nil, and enforces socket SO_TIMEOUT"
    ;; 1. Omitted :timeout-ms keeps exact legacy spec shape
    (let [c-default (db/make-conn :uri "redis://default:secret@localhost:6379/0" :skip-checks? true)]
      (is (= {:backend :redis :uri "redis://default:secret@localhost:6379/0"}
             (:spec c-default)))
      (is (true? (malli/validate dbv/Conn c-default))))

    ;; 2. Explicit :timeout-ms passes Malli validation for UriSpec, MapSpec (?mode=redis), and :kvrocks
    (let [c-uri     (db/make-conn :uri "redis://default:secret@localhost:6379/0"
                                  :timeout-ms 250
                                  :skip-checks? true)
          c-unpacked (db/make-conn :uri "kvrocks://secret@127.0.0.1:6666/7?mode=redis"
                                   :timeout-ms 5000
                                   :skip-checks? true)
          c-kvrocks  (db/make-conn :uri "kvrocks://secret@127.0.0.1:6666/0"
                                   :backend :kvrocks
                                   :timeout-ms 5000
                                   :skip-checks? true)]
      (is (true? (malli/validate dbv/Conn c-uri)))
      (is (true? (malli/validate dbv/Conn c-unpacked)))
      (is (true? (malli/validate dbv/Conn c-kvrocks)))
      (is (= 250 (get-in c-uri [:spec :timeout-ms])))
      (is (= 5000 (get-in c-unpacked [:spec :timeout-ms])))
      ;; Invalid non-positive timeout-ms is rejected by Malli
      (is (false? (malli/validate dbv/MakeConnArgs
                                  {:uri "redis://localhost:6379/0" :timeout-ms -10})))
      (is (false? (malli/validate dbv/MakeConnArgs
                                  {:uri "redis://localhost:6379/0" :timeout-ms 0})))
      ;; Live enforcement: 250ms socket timeout trips on 2s blocking BLPOP without retrying
      (is (thrown? java.net.SocketTimeoutException
                   (pcar c-uri (car/blpop "potamic:nonexistent:timeout-key" 2)))))))

(deftest test__retryable-error-and-pcar-retry-semantics
  (testing "-run-pcar* retries once on stale socket / READONLY, never retries SocketTimeoutException or nested contexts"
    (testing "| recovers when first pooled-conn attempt throws Carmine connection error"
      (let [attempts (atom 0)
            orig-pooled conns/pooled-conn]
        (with-redefs [conns/pooled-conn
                      (fn [opts]
                        ;; Verify default 60s timeout was injected at execution time
                        (is (= conn/default-socket-timeout-ms (get-in opts [:spec :timeout-ms])))
                        (if (= 1 (swap! attempts inc))
                          (throw (ex-info "Carmine connection error"
                                          {:ns "taoensso.carmine.connections" :coords [283 9]}
                                          (java.io.EOFException. "EOF")))
                          (orig-pooled opts)))]
          (is (= "PONG" (conn/-run-pcar*
                          tu/conn-redis-standalone
                          (fn [_ _] nil)
                          (fn [c] (proto/with-context c (proto/with-replies (car/ping))))
                          {:retry-sleep-ms 1})))
          (is (= 2 @attempts)))))

    (testing "| never retries SocketTimeoutException"
      (let [attempts (atom 0)]
        (with-redefs [conns/pooled-conn
                      (fn [_]
                        (swap! attempts inc)
                        (throw (java.net.SocketTimeoutException. "Read timed out")))]
          (is (thrown? java.net.SocketTimeoutException
                       (conn/-run-pcar*
                         tu/conn-redis-standalone
                         (fn [_ _] nil)
                         (fn [_] "OK")
                         {:retry-sleep-ms 1})))
          (is (= 1 @attempts)))))))

(deftest test__live-server-kill-self-healing
  (testing "pcar and potamic.queue self-heal transparently when server kills pooled connections"
    (doseq [[label c] [["Redis standalone" tu/conn-redis-standalone]
                       ["Kvrocks standalone" tu/conn-kvrocks-standalone]
                       ["Kvrocks cluster" tu/conn-kvrocks-cluster]]]
      (testing (str "| " label)
        (let [qname (keyword "heal" (str (hash label)))]
          (q/destroy-queue! qname c :unsafe true)
          (is (= :created-with-new-stream (first (q/create-queue! qname c))))
          ;; Sever all normal client sockets from the server side
          (car/wcar (assoc c :pool :none)
                    (car/redis-call ["CLIENT" "KILL" "TYPE" "normal"]))
          ;; Queue put + read-next! must heal without returning an error
          (let [[ids ?put-err]  (q/put qname {:ok true})
                [msgs ?read-err] (q/read-next! 1 :from qname :as :worker-1)]
            (is (nil? ?put-err))
            (is (= 1 (count ids)))
            (is (nil? ?read-err))
            (is (= {:ok true} (:msg (first msgs)))))
          (q/destroy-queue! qname c :unsafe true))))))

(deftest test__sentinel-survives-uncaught-handler-exception
  (testing "potamic.sentinel go-loop logs and survives transient uncaught handler exceptions"
    (let [runs (atom 0)
          sen  (s/create-sentinel
                 {:queue-uri tu/uri-redis-standalone
                  :queue-name :heal/sentinel-survival
                  :queue-group :heal/sentinel-survival-group
                  :frequency 50
                  :handler (fn [this]
                             (let [n (swap! runs inc)]
                               (when (= n 1)
                                 (throw (RuntimeException. "Simulated transient crash")))
                               (s/set-attr this :recovered-on-run n)))})]
      (try
        (s/start-sentinel! sen)
        (<!! (async/timeout 250))
        (is (true? (s/get-attr sen :started?)))
        (is (>= @runs 2))
        (is (>= (or (s/get-attr sen :recovered-on-run) 0) 2))
        (finally
          (s/stop-sentinel! sen)
          (<!! (async/timeout 100)))))))
