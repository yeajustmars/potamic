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

    (testing "| custom overrides (kwargs and map)"
      (let [pool-wrapper (conn/make-connection-pool
                           {:max-total                       96
                            :max-total-per-key               24
                            :max-idle-per-key                12
                            :min-idle-per-key                3
                            :max-wait-ms                     4000
                            :lifo?                           false
                            :block-when-exhausted?           false
                            :test-on-borrow?                 false
                            :test-on-return?                 true
                            :test-while-idle?                false
                            :time-between-eviction-runs-ms   15000
                            :min-evictable-idle-time-ms      60000
                            :soft-min-evictable-idle-time-ms 30000
                            :num-tests-per-eviction-run      4})
            ^GenericKeyedObjectPool raw (:pool pool-wrapper)]
        (is (= 96 (.getMaxTotal raw)))
        (is (= 24 (.getMaxTotalPerKey raw)))
        (is (= 12 (.getMaxIdlePerKey raw)))
        (is (= 3 (.getMinIdlePerKey raw)))
        (is (= 4000 (.toMillis (.getMaxWaitDuration raw))))
        (is (false? (.getLifo raw)))
        (is (false? (.getBlockWhenExhausted raw)))
        (is (false? (.getTestOnBorrow raw)))
        (is (true? (.getTestOnReturn raw)))
        (is (false? (.getTestWhileIdle raw)))
        (is (= 15000 (.toMillis (.getDurationBetweenEvictionRuns raw))))
        (is (= 60000 (.toMillis (.getMinEvictableIdleDuration raw))))
        (is (= 30000 (.toMillis (.getSoftMinEvictableIdleDuration raw))))
        (is (= 4 (.getNumTestsPerEvictionRun raw)))))))

(deftest test__connection-pool-print-method-redaction
  (testing "pr-str on Potamic connection pool never leaks creationStackTrace or passwords"
    (let [c (db/make-conn :uri "kvrocks://topsecret@127.0.0.1:6669/7?mode=redis" :skip-checks? true)
          printed (pr-str (:pool c))]
      (is (= "#potamic/ConnectionPool{:closed? false}" printed))
      (is (not (string/includes? printed "creationStackTrace")))
      (is (not (string/includes? printed "topsecret"))))))

(deftest test__timeout-ms-validation-and-enforcement
  (testing "Carmine timeout/spec options pass closed Malli schemas, preserve default spec shape when nil, and enforce SO_TIMEOUT"
    (let [c-default (db/make-conn :uri "redis://default:secret@localhost:6379/0" :skip-checks? true)]
      (is (= {:backend :redis :uri "redis://default:secret@localhost:6379/0"}
             (:spec c-default)))
      (is (true? (malli/validate dbv/Conn c-default))))

    (let [c-uri      (db/make-conn :uri "redis://default:secret@localhost:6379/0"
                                   :timeout-ms 250
                                   :skip-checks? true)
          c-unpacked (db/make-conn :uri "kvrocks://secret@127.0.0.1:6666/7?mode=redis"
                                   :conn-timeout-ms 2000
                                   :read-timeout-ms 5000
                                   :max-retries 2
                                   :retry-sleep-ms 50
                                   :skip-checks? true)
          c-kvrocks  (db/make-conn :uri "kvrocks://secret@127.0.0.1:6666/0"
                                   :backend :kvrocks
                                   :timeout-ms 5000
                                   :skip-checks? true)]
      (is (true? (malli/validate dbv/Conn c-uri)))
      (is (true? (malli/validate dbv/Conn c-unpacked)))
      (is (true? (malli/validate dbv/Conn c-kvrocks)))
      (is (= 250 (get-in c-uri [:spec :timeout-ms])))
      (is (= 2000 (get-in c-unpacked [:spec :conn-timeout-ms])))
      (is (= 5000 (get-in c-unpacked [:spec :read-timeout-ms])))
      (is (= 2 (get-in c-unpacked [:spec :max-retries])))
      (is (false? (malli/validate dbv/MakeConnArgs
                                  {:uri "redis://localhost:6379/0" :timeout-ms -10})))
      (is (false? (malli/validate dbv/MakeConnArgs
                                  {:uri "redis://localhost:6379/0" :timeout-ms 0})))
      (is (thrown? java.net.SocketTimeoutException
                   (pcar c-uri (car/blpop "potamic:nonexistent:timeout-key" 2)))))))

(deftest test__declarative-pool-spec-and-uri-tuning
  (testing "queue-uri query params and :pool-opts/:spec-opts declaratively configure both GenericKeyedObjectPool and Carmine :spec"
    (let [uri "kvrocks://secret@127.0.0.1:6666/7?mode=redis&conn-timeout-ms=3000&read-timeout-ms=25000&max-retries=3&retry-sleep-ms=75&max-wait-ms=4200&min-idle=2&test-on-borrow=false&lifo=false"
          c   (db/make-conn :uri uri :skip-checks? true)
          ^GenericKeyedObjectPool raw (get-in c [:pool :pool])]
      (is (true? (malli/validate dbv/Conn c)))
      (is (= {:backend         :redis
              :host            "127.0.0.1"
              :port            6666
              :password        "secret"
              :user            nil
              :db              7
              :conn-timeout-ms 3000
              :read-timeout-ms 25000
              :max-retries     3
              :retry-sleep-ms  75}
             (:spec c)))
      (is (= 4200 (.toMillis (.getMaxWaitDuration raw))))
      (is (= 2 (.getMinIdlePerKey raw)))
      (is (false? (.getTestOnBorrow raw)))
      (is (false? (.getLifo raw))))

    (testing "| create-sentinel accepts both URI query params and :pool-opts/:spec-opts"
      (let [sen (s/create-sentinel
                  {:queue-uri   "kvrocks://secret@127.0.0.1:6666/7?mode=redis&max-wait-ms=5500"
                   :queue-name  :tune/sentinel-q
                   :queue-group :tune/sentinel-g
                   :frequency   1000
                   :pool-opts   {:min-idle-per-key 1}
                   :spec-opts   {:read-timeout-ms 35000}
                   :handler     (fn [_] nil)})
            qconn (s/get-queue-conn sen)
            ^GenericKeyedObjectPool raw (get-in qconn [:pool :pool])]
        (is (= 35000 (get-in qconn [:spec :read-timeout-ms])))
        (is (= 5500 (.toMillis (.getMaxWaitDuration raw))))
        (is (= 1 (.getMinIdlePerKey raw)))))))

(deftest test__retryable-error-and-pcar-retry-semantics
  (testing "retryable-conn-error? classification"
    (is (true? (conn/retryable-conn-error?
                 (ex-info "Carmine connection error"
                          {:ns "taoensso.carmine.connections" :coords [283 9]}
                          (java.io.EOFException. "EOF")))))
    (is (true? (conn/retryable-conn-error? (java.net.SocketException. "Broken pipe"))))
    (is (true? (conn/retryable-conn-error? (ex-info "READONLY You can't write against a read only replica." {}))))
    (is (false? (conn/retryable-conn-error? (java.net.SocketTimeoutException. "Read timed out"))))
    (is (false? (conn/retryable-conn-error? (ex-info "ERR invalid password" {}))))
    (is (false? (conn/retryable-conn-error? nil))))

  (testing "-run-pcar* retries on stale socket / READONLY, respects :max-retries, and never retries SocketTimeoutException"
    (testing "| recovers when first pooled-conn attempt throws Carmine connection error"
      (let [attempts (atom 0)
            orig-pooled conns/pooled-conn]
        (with-redefs [conns/pooled-conn
                      (fn [opts]
                        (is (= conn/default-socket-timeout-ms (get-in opts [:spec :read-timeout-ms])))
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

    (testing "| respects declarative :max-retries 0 on :spec"
      (let [attempts (atom 0)]
        (with-redefs [conns/pooled-conn
                      (fn [_]
                        (swap! attempts inc)
                        (throw (java.net.SocketException. "Broken pipe")))]
          (is (thrown? java.net.SocketException
                       (conn/-run-pcar*
                         (assoc-in tu/conn-redis-standalone [:spec :max-retries] 0)
                         (fn [_ _] nil)
                         (fn [_] "OK")
                         {:retry-sleep-ms 1})))
          (is (= 1 @attempts)))))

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
        (let [qname (keyword "heal" (str "q-" (Math/abs (hash label))))]
          (q/destroy-queue! qname c :unsafe true)
          (is (= :created-with-new-stream (first (q/create-queue! qname c))))
          (car/wcar (assoc c :pool :none)
                    (car/redis-call ["CLIENT" "KILL" "TYPE" "normal"]))
          (let [[ids ?put-err]   (q/put qname {:ok true})
                [msgs ?read-err] (q/read-next! 1 :from qname :as :worker-1)]
            (is (nil? ?put-err))
            (is (= 1 (count ids)))
            (is (nil? ?read-err))
            (is (= {:ok true} (:msg (first msgs)))))
          (q/destroy-queue! qname c :unsafe true))))))
