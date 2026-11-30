(ns potamic.db.validation
  (:require [malli.core :as malli]
            [potamic.validation :as v]))

(def OptionalBackend
  [:backend {:optional true :default :redis} [:maybe [:enum :redis :kvrocks]]])

(def OptionalKvrocksMode
  [:kvrocks-mode {:optional true :default :namespace} [:maybe [:enum :redis :namespace]]])

(def CarmineSpecOpts
  [[:timeout-ms      {:optional true} [:maybe pos-int?]]
   [:conn-timeout-ms {:optional true} [:maybe pos-int?]]
   [:read-timeout-ms {:optional true} [:maybe pos-int?]]
   [:max-retries     {:optional true} [:maybe nat-int?]]
   [:retry-sleep-ms  {:optional true} [:maybe nat-int?]]
   [:ssl-fn          {:optional true} [:maybe [:or keyword? (v/f fn? "ssl-fn must be a function or keyword")]]]
   [:conn-setup-fn   {:optional true} [:maybe (v/f fn? "conn-setup-fn must be a function")]]
   [:instrument      {:optional true} [:maybe map?]]])

(def UriSpec
  (into [:map {:closed true}
         [:uri (v/f v/valid-redis-uri? "Invalid Redis URI")]
         OptionalBackend
         OptionalKvrocksMode]
        CarmineSpecOpts))

(def MapSpec
  (into [:map {:closed true}
         [:host [:string {:min 1 :max 1024}]]
         [:port [:int {:min 1 :max 65535}]]
         [:user {:optional true} [:maybe [:string {:min 1 :max 1024}]]]
         [:username {:optional true} [:maybe [:string {:min 1 :max 1024}]]]
         [:password {:optional true} [:maybe [:string {:min 1 :max 1024}]]]
         [:db [:int {:min 0 :max 64}]]
         OptionalBackend
         OptionalKvrocksMode]
        CarmineSpecOpts))

(def Conn
  (malli/schema
    [:map
     [:spec [:or UriSpec MapSpec]]
     [:pool {:optional true} map?]]))

(def MakeConnArgs
  (into [:map
         OptionalBackend
         OptionalKvrocksMode
         [:uri (v/f v/valid-redis-uri? "Invalid Redis URI")]
         [:pool {:optional true} map?]
         [:pool-opts {:optional true} [:maybe map?]]
         [:spec-opts {:optional true} [:maybe map?]]
         [:skip-checks? {:optional true} [:maybe :boolean]]]
        CarmineSpecOpts))
