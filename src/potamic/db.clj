(ns potamic.db
  "Key-value store functionality."
  (:require [potamic.connection :as conn :refer [pcar]]
            [potamic.db.validation :as dbv]
            [potamic.errors :as e]
            [potamic.util :as pu]
            [potamic.validation :as v]
            [taoensso.carmine :as car :refer [wcar]]
            [taoensso.timbre :as log]))

(def ^:private passthrough-spec-keys
  [:timeout-ms :conn-timeout-ms :read-timeout-ms
   :max-retries :retry-sleep-ms
   :ssl-fn :conn-setup-fn :instrument])

(defn- -merge-spec-opts
  [base-spec uri-spec-opts explicit-spec-opts top-args]
  (let [top-spec-opts (into {}
                            (keep (fn [k]
                                    (when (some? (get top-args k))
                                      [k (get top-args k)])))
                            passthrough-spec-keys)]
    (merge base-spec uri-spec-opts explicit-spec-opts top-spec-opts)))

(defn- -make-redis-conn
  [clean-uri parsed-uri pool merged-spec-opts skip-checks?]
  (let [base-spec (if (= "redis" (:scheme parsed-uri))
                    {:backend :redis :uri clean-uri}
                    (-> (select-keys parsed-uri [:host :port :password :db :user])
                        (assoc :backend :redis)))
        spec      (merge base-spec merged-spec-opts)
        conn      {:pool pool :spec spec}]
    (if skip-checks?
      conn
      (try
        (pcar conn (car/ping))
        conn
        (catch Exception e
          (let [err (e/error {:potamic/err-type :potamic/db-err
                              :potamic/err-fatal? true
                              :potamic/err-data {::err (Throwable->map e)}
                              :potamic/err-msg (str "Can't make Redis connection: "
                                                    (.getMessage e))})]
            (log/error err)
            (throw e)))))))

(def kvrocks-namespaces_
  "Tracks created Kvrocks Namespaces for side-effect purposes."
  (atom #{}))

(defn reset-kvrocks-namespaces!
  "Clears cached Kvrocks namespace registrations (useful after container restarts)."
  []
  (reset! kvrocks-namespaces_ #{}))

(defn- -make-kvrocks-conn
  [parsed-uri pool merged-spec-opts skip-checks?]
  (let [base-spec (-> (select-keys parsed-uri [:host :port :password :db])
                      (assoc :backend :kvrocks))
        spec      (merge base-spec merged-spec-opts)
        conn      {:pool pool :spec spec}]
    (if skip-checks?
      conn
      (let [db     (:db spec)
            pw     (:password spec)
            ns-cmd ["NAMESPACE" "ADD" (str db) (str db)]]
        (when-not (contains? @kvrocks-namespaces_ db)
          (try
            (if (seq pw)
              (wcar conn
                    (car/auth pw)
                    (car/redis-call ns-cmd))
              (wcar conn
                    :as-pipeline
                    (car/redis-call ns-cmd)))
            (swap! kvrocks-namespaces_ conj db)
            conn
            (catch Exception e
              (let [err (e/error {:potamic/err-type :potamic/db-err
                                  :potamic/err-fatal? true
                                  :potamic/err-msg (str "Can't make Kvrocks connection: "
                                                        "Can't connect or create Kvrocks "
                                                        "namespace: " (.getMessage e))
                                  :potamic/err-data {::err (Throwable->map e)}})]
                (log/error err)
                (throw e)))))))
    conn))

(defn make-conn
  "Creates a connection for Redis or Kvrocks. Supports dynamic pool and Carmine
   socket/retry options via `:pool-opts`, `:spec-opts`, direct keyword args,
   or URI query parameters (e.g. `?mode=redis&read-timeout-ms=30000&max-wait-ms=5000`)."
  [& {:keys [backend kvrocks-mode uri pool pool-opts spec-opts skip-checks?] :as args}]
  (if-let [args-err (v/invalidate dbv/MakeConnArgs args)]
    (let [err (e/error {:potamic/err-type :potamic/args-err
                        :potamic/err-fatal? true
                        :potamic/err-msg (str "Invalid args provided to "
                                              "potamic.db/make-conn")
                        :potamic/err-data {:args args :err args-err}})]
      (e/throw-potamic-error err))
    (let [uri-tuning       (conn/extract-uri-tuning-opts uri)
          clean-uri        (conn/finalize-clean-uri uri-tuning)
          merged-pool-opts (merge (:pool-opts uri-tuning)
                                  (when (map? pool-opts)
                                    (conn/normalize-pool-opts pool-opts)))
          resolved-pool    (or pool (conn/make-connection-pool merged-pool-opts))
          merged-spec-opts (-merge-spec-opts {} (:spec-opts uri-tuning) spec-opts args)
          parsed-uri       (pu/parse-redis-uri uri)
          scheme-backend   (when (= "kvrocks" (:scheme parsed-uri)) :kvrocks)
          uri-mode         (get-in parsed-uri [:query "mode"])
          mode             (or kvrocks-mode (when (= uri-mode "redis") :redis) :namespace)
          resolved-backend (if (and (or (= scheme-backend :kvrocks) (= backend :kvrocks))
                                    (= mode :redis))
                             :redis
                             (or scheme-backend backend :redis))]
      (case resolved-backend
        :kvrocks (-make-kvrocks-conn parsed-uri resolved-pool merged-spec-opts skip-checks?)
        (-make-redis-conn clean-uri parsed-uri resolved-pool merged-spec-opts skip-checks?)))))

(defn key-exists?
  "Returns boolean after checking if key exists in DB."
  [k conn]
  (> (pcar conn (car/exists (pu/->str k))) 0))
