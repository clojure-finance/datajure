(ns datajure.core-test
  (:require [clojure.test :refer [deftest is testing]]
            [tech.v3.dataset :as ds]
            [tech.v3.dataset.column :as ds-col]
            [tech.v3.datatype :as dtype]
            [datajure.core :as core]
            [datajure.row :as row]
            [datajure.math :as math]))

(def ^:private penguins
  (ds/->dataset {:species ["Adelie" "Adelie" "Gentoo" "Gentoo" "Chinstrap"]
                 :mass [3750 3800 5000 4800 3500]
                 :year [2007 2008 2007 2008 2007]}))

;; ---------------------------------------------------------------------------
;; Regression: boolean mask vs row-index interpretation in ds/select-rows
;;
;; Raw boolean-array is treated by ds/select-rows as row *indices* (false=0,
;; true=1), not a boolean mask. All boolean results from #dt/e expressions must
;; return a tech.v3 typed reader (dtype/make-reader :boolean ...) so that
;; select-rows interprets them correctly as masks.
;; ---------------------------------------------------------------------------

(deftest in-returns-correct-rows
  (testing ":in selects matching rows, not row indices"
    (let [result (core/dt penguins :where #dt/e (in :species #{"Gentoo" "Chinstrap"}))]
      (is (= 3 (ds/row-count result)))
      (is (= #{"Gentoo" "Chinstrap"} (set (vec (result :species))))))))

(deftest in-nil-set-returns-zero-rows
  (testing ":in with nil set returns 0 rows (nil-safety)"
    (let [result (core/dt penguins :where #dt/e (in :species nil))]
      (is (= 0 (ds/row-count result))))))

(deftest nil-safety-comparison-returns-zero-rows
  (testing "comparison with nil literal returns 0 rows, not all rows"
    (let [result (core/dt penguins :where #dt/e (> :mass nil))]
      (is (= 0 (ds/row-count result))))))

(deftest between-nil-bound-returns-zero-rows
  (testing ":between? with nil bound returns 0 rows (nil-safety)"
    (is (= 0 (ds/row-count (core/dt penguins :where #dt/e (between? :mass nil 5000)))))
    (is (= 0 (ds/row-count (core/dt penguins :where #dt/e (between? :mass 3700 nil)))))))

;; ---------------------------------------------------------------------------
;; :in and :between? correctness
;; ---------------------------------------------------------------------------

(deftest in-correctness
  (testing ":in matches expected rows"
    (let [result (core/dt penguins :where #dt/e (in :species #{"Adelie"}))]
      (is (= 2 (ds/row-count result)))
      (is (every? #{"Adelie"} (vec (result :species)))))))

(deftest between-correctness
  (testing ":between? is inclusive on both bounds"
    (let [result (core/dt penguins :where #dt/e (between? :mass 3750 4800))]
      (is (= 3 (ds/row-count result)))
      (is (= #{3750 3800 4800} (set (vec (result :mass))))))))

(deftest in-combined-with-and
  (testing ":in composes correctly with :and and :between?"
    (let [result (core/dt penguins
                          :where #dt/e (and (in :species #{"Gentoo" "Adelie"})
                                            (between? :mass 3700 4900)))]
      (is (= 3 (ds/row-count result)))
      (is (every? #{"Gentoo" "Adelie"} (vec (result :species)))))))

(deftest variadic-and-or
  ;; dfn/and and dfn/or are binary-only; #dt/e folds so (and a b c ...) and
  ;; (or a b c ...) take any number of predicates.
  (let [d (ds/->dataset {:a [1 5 5 5] :b [9 5 1 5] :c [9 5 9 5]})]
    (testing "and/or with 3+ arguments filter correctly"
      (is (= 2 (ds/row-count (core/dt d :where #dt/e (and (> :a 2) (> :b 2) (> :c 2))))))
      (is (= 2 (ds/row-count (core/dt d :where #dt/e (and (> :a 2) (> :b 2) (> :c 2) (< :a 100))))))
      (is (= 4 (ds/row-count (core/dt d :where #dt/e (or (> :a 4) (> :b 8) (> :c 8)))))))
    (testing "variadic and as a boolean column in :set"
      (is (= [true true true true]
             (vec ((core/dt d :set {:f #dt/e (and (> :a 0) (> :b 0) (> :c 0))}) :f)))))
    (testing "single-arg and/or is the identity of its predicate"
      (is (= 3 (ds/row-count (core/dt d :where #dt/e (and (> :a 4))))))
      (is (= 3 (ds/row-count (core/dt d :where #dt/e (or (> :a 4)))))))
    (testing "3-arg or nested inside a 3-arg and"
      (is (= 1 (ds/row-count
                (core/dt d :where #dt/e (and (or (> :a 10) (> :b 8) (> :c 100))
                                             (> :b 2)
                                             (> :c 2)))))))
    (testing "zero-arity and/or is rejected at read time with :wrong-arity"
      (let [and0 (try (read-string "#dt/e (and)") nil (catch clojure.lang.ExceptionInfo e (ex-data e)))
            or0  (try (read-string "#dt/e (or)")  nil (catch clojure.lang.ExceptionInfo e (ex-data e)))]
        (is (= :wrong-arity (:dt/error and0)))
        (is (= :wrong-arity (:dt/error or0)))))))

(deftest group-agg-basic
  (testing ":by + :agg produces correct group summaries"
    (let [result (core/dt penguins :by [:species] :agg {:n core/N :avg #dt/e (mn :mass)})]
      (is (= 3 (ds/row-count result)))
      (is (= #{:species :n :avg} (set (ds/column-names result))))
      (let [gentoo (first (ds/mapseq-reader (core/dt result :where #dt/e (= :species "Gentoo"))))]
        (is (= 2 (:n gentoo)))
        (is (= 4900.0 (:avg gentoo))))))
  (testing ":by with computed fn produces correct group summaries"
    (let [result (core/dt penguins
                          :by (fn [row] {:heavy? (> (:mass row) 4000)})
                          :agg {:n core/N})]
      (is (= 2 (ds/row-count result)))
      (is (= #{:heavy? :n} (set (ds/column-names result))))))
  (testing ":by with computed fn in window mode keeps all rows"
    (let [result (core/dt penguins
                          :by (fn [row] {:heavy? (> (:mass row) 4000)})
                          :set {:mean-mass #dt/e (mn :mass)})]
      (is (= (ds/row-count penguins) (ds/row-count result)))
      (is (contains? (set (ds/column-names result)) :mean-mass)))))

(deftest group-agg-multi-column-by
  (testing ":by with multiple columns"
    (let [result (core/dt penguins :by [:species :year] :agg {:n core/N})]
      (is (= 5 (ds/row-count result)))
      (is (every? #(= 1 %) (vec (result :n)))))))

(deftest group-set-window-mode
  (testing ":by + :set preserves all rows and adds group-level column"
    (let [result (core/dt penguins :by [:species] :set {:mean-mass #dt/e (mn :mass)})]
      (is (= 5 (ds/row-count result)))
      (is (contains? (set (ds/column-names result)) :mean-mass))))
  (testing ":within-order orders the per-group computation; output keeps original row order"
    (let [ds (ds/->dataset {:species ["A" "A" "A" "B" "B"]
                            :mass [3800.0 3500.0 4000.0 5000.0 4600.0]})
          result (core/dt ds
                          :by [:species]
                          :within-order [(core/desc :mass)]
                          :set {:prev #dt/e (win/lag :mass 1)})]
      (is (= 5 (ds/row-count result)))
      ;; rows stay in ORIGINAL order, not sorted by :mass
      (is (= [3800.0 3500.0 4000.0 5000.0 4600.0] (vec (result :mass))))
      ;; lag is computed in DESC :mass order within each group, then scattered back:
      ;; A desc [4000 3800 3500] → lag [nil 4000 3800] at original rows 2,0,1
      (is (= [4000.0 3800.0 nil] (take 3 (vec (result :prev)))))
      ;; B desc [5000 4600] → lag [nil 5000] at original rows 3,4
      (is (= [nil 5000.0] (vec (drop 3 (vec (result :prev))))))))
  (testing ":without-order produces same result as omitting :within-order"
    (let [ds (ds/->dataset {:species ["A" "A"] :mass [3800.0 3500.0]})
          r1 (core/dt ds :by [:species] :set {:x #dt/e (mn :mass)})
          r2 (core/dt ds :by [:species] :set {:x #dt/e (mn :mass)} :within-order [(core/asc :mass)])]
      (is (= (set (map :x (ds/mapseq-reader r1)))
             (set (map :x (ds/mapseq-reader r2))))))))

(deftest group-set-sequential-demean
  (testing ":by + :set sequential derivation (demean within group)"
    (let [result (core/dt penguins :by [:species]
                          :set [[:mean-mass #dt/e (mn :mass)]
                                [:diff #dt/e (- :mass :mean-mass)]])
          adelie-diffs (->> (ds/mapseq-reader result)
                            (filter #(= "Adelie" (:species %)))
                            (map :diff))]
      (is (= 5 (ds/row-count result)))
      (is (= -25.0 (first adelie-diffs)))
      (is (= 25.0 (second adelie-diffs))))))

(deftest order-by-desc
  (testing ":order-by descending sorts correctly"
    (let [result (core/dt penguins :order-by [(core/desc :mass)])]
      (is (= [5000 4800 3800 3750 3500] (vec (result :mass)))))))

(deftest order-by-multi-key
  (testing ":order-by with multiple keys and bare keyword"
    (let [result (core/dt penguins :order-by [(core/asc :year) (core/desc :mass)])]
      (is (= [2007 2007 2007 2008 2008] (vec (result :year))))
      (is (= [5000 3750 3500 4800 3800] (vec (result :mass)))))))

(deftest order-by-nils-and-stability
  ;; Index-permutation sort must reproduce clojure.core/compare semantics:
  ;; nils sort first ascending / last descending, and ties keep original order.
  (let [d (ds/->dataset {:k [1 1 2 nil 2] :id [0 1 2 3 4]})]
    (testing "nils first ascending"
      (is (= [3 0 1 2 4] (vec ((core/dt d :order-by [(core/asc :k)]) :id)))))
    (testing "nils last descending"
      (is (= [2 4 0 1 3] (vec ((core/dt d :order-by [(core/desc :k)]) :id))))))
  (testing "equal keys preserve original row order (stable sort)"
    (let [d (ds/->dataset {:k [1 1 2 1] :id [0 1 2 3]})]
      (is (= [0 1 3 2] (vec ((core/dt d :order-by [(core/asc :k)]) :id)))))))

(deftest order-by-packed-date-column
  ;; Date columns are stored packed; the sort must compare decoded values
  ;; (and treat missing as nil), not raw packed longs.
  (let [d (ds/->dataset {:date [(java.time.LocalDate/of 2020 1 3)
                                (java.time.LocalDate/of 2020 1 1)
                                nil
                                (java.time.LocalDate/of 2020 1 2)]
                         :id   [0 1 2 3]})]
    (testing "ascending date order with a missing value sorting first"
      (is (= [2 1 3 0] (vec ((core/dt d :order-by [(core/asc :date)]) :id)))))))

(deftest order-by-unknown-column-errors
  (testing ":order-by with an unknown column throws structured :unknown-column with suggestion"
    (let [e (try (core/dt penguins :order-by [(core/asc :maas)]) nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (some? e))
      (is (= :unknown-column (:dt/error (ex-data e))))
      (is (= :order-by (:dt/context (ex-data e))))
      (is (= #{:maas} (:dt/columns (ex-data e))))
      (is (= [:mass] (get (:dt/closest (ex-data e)) :maas)))))
  (testing "bare-keyword :order-by validates the column too"
    (let [e (try (core/dt penguins :order-by [:nope]) nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (= :unknown-column (:dt/error (ex-data e))))
      (is (= :order-by (:dt/context (ex-data e))))))
  (testing ":order-by validates against the post-transform dataset"
    ;; a :set-derived column is sortable; an unselected column is not
    (is (ds/dataset? (core/dt penguins :set [[:m2 #dt/e (+ :mass 1)]]
                              :order-by [(core/asc :m2)])))
    (let [e (try (core/dt penguins :select [:species] :order-by [(core/asc :mass)]) nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (= :unknown-column (:dt/error (ex-data e))))
      (is (= :order-by (:dt/context (ex-data e)))))))

(deftest within-order-unknown-column-errors
  (testing ":within-order with an unknown column throws :unknown-column tagged :within-order"
    (let [e (try (core/dt penguins :by [:species] :set {:x #dt/e (mn :mass)}
                          :within-order [(core/asc :maas)]) nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (= :unknown-column (:dt/error (ex-data e))))
      (is (= :within-order (:dt/context (ex-data e)))))))

(deftest order-by-invalid-spec-errors
  (testing "a malformed order map throws :invalid-order-spec"
    (let [e (try (core/dt penguins :order-by [{:col :mass :order :up}]) nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (= :invalid-order-spec (:dt/error (ex-data e))))
      (is (= :order-by (:dt/context (ex-data e))))))
  (testing "a spec with no :col throws :invalid-order-spec"
    (let [e (try (core/dt penguins :order-by [{:order :asc}]) nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (= :invalid-order-spec (:dt/error (ex-data e)))))))

(deftest take-row-limit
  (let [d (ds/->dataset {:i [0 1 2 3 4] :v [10 40 20 50 30]})]
    (testing "positive :take keeps the first n rows (head)"
      (is (= [0 1] (vec ((core/dt d :take 2) :i)))))
    (testing "negative :take keeps the last |n| rows (tail)"
      (is (= [3 4] (vec ((core/dt d :take -2) :i)))))
    (testing ":take 0 yields no rows"
      (is (= 0 (ds/row-count (core/dt d :take 0)))))
    (testing "|n| beyond the row count returns all rows"
      (is (= [0 1 2 3 4] (vec ((core/dt d :take 99) :i))))
      (is (= [0 1 2 3 4] (vec ((core/dt d :take -99) :i)))))
    (testing ":take runs after :order-by — \"last 2 by v\""
      (is (= [40 50] (vec ((core/dt d :order-by [(core/asc :v)] :take -2) :v)))))
    (testing "non-integer :take throws :invalid-take"
      (let [e (try (core/dt d :take 2.5) nil
                   (catch clojure.lang.ExceptionInfo e e))]
        (is (= :invalid-take (:dt/error (ex-data e))))))))

(deftest select-vector
  (testing ":select with vector of keywords"
    (is (= [:species :mass] (vec (ds/column-names (core/dt penguins :select [:species :mass])))))))

(deftest select-single-keyword
  (testing ":select with single keyword"
    (is (= [:species] (vec (ds/column-names (core/dt penguins :select :species)))))))

(deftest select-not
  (testing ":select with [:not ...] exclusion"
    (is (= #{:species :mass} (set (ds/column-names (core/dt penguins :select [:not :year])))))))

(deftest select-regex
  (testing ":select with regex"
    (is (= [:mass] (vec (ds/column-names (core/dt penguins :select #"mass.*")))))))

(deftest select-predicate
  (testing ":select with predicate fn"
    (is (= #{:species :mass} (set (ds/column-names (core/dt penguins :select #(not= % :year))))))))

(deftest select-rename-map
  (testing ":select with map for rename-on-select"
    (is (= #{:sp :m} (set (ds/column-names (core/dt penguins :select {:species :sp :mass :m}))))))
  (testing ":select :type/numerical keeps only numeric columns"
    (let [result (core/dt penguins :select :type/numerical)
          cols (set (ds/column-names result))]
      (is (contains? cols :mass))
      (is (contains? cols :year))
      (is (not (contains? cols :species)))))
  (testing ":select :!type/numerical keeps only non-numeric columns"
    (let [result (core/dt penguins :select :!type/numerical)
          cols (set (ds/column-names result))]
      (is (contains? cols :species))
      (is (not (contains? cols :mass)))
      (is (not (contains? cols :year))))))

(deftest select-unknown-column-errors
  (testing ":select with single unknown keyword throws structured error"
    (let [e (try (core/dt penguins :select :maas) nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (some? e))
      (is (= :unknown-column (:dt/error (ex-data e))))
      (is (= :select (:dt/context (ex-data e))))
      (is (= #{:maas} (:dt/columns (ex-data e))))
      (is (= [:mass] (get (:dt/closest (ex-data e)) :maas)))))
  (testing ":select with vector containing unknown column"
    (let [e (try (core/dt penguins :select [:species :maas]) nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (= :unknown-column (:dt/error (ex-data e))))
      (is (= #{:maas} (:dt/columns (ex-data e))))))
  (testing ":select with map containing unknown column"
    (let [e (try (core/dt penguins :select {:maas :weight}) nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (= :unknown-column (:dt/error (ex-data e))))
      (is (= #{:maas} (:dt/columns (ex-data e))))))
  (testing ":select with [:not ...] containing unknown column"
    (let [e (try (core/dt penguins :select [:not :maas]) nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (= :unknown-column (:dt/error (ex-data e))))
      (is (= #{:maas} (:dt/columns (ex-data e)))))))

(deftest select-col-range
  (testing ":select with col-range — basic forward range"
    (let [ds (ds/->dataset {:a [1] :b [2] :c [3] :d [4] :e [5]})]
      (is (= [:b :c :d] (vec (ds/column-names (core/dt ds :select (core/col-range :b :d))))))))
  (testing ":select with col-range — full range"
    (let [ds (ds/->dataset {:a [1] :b [2] :c [3]})]
      (is (= [:a :b :c] (vec (ds/column-names (core/dt ds :select (core/col-range :a :c))))))))
  (testing ":select with col-range — single column (start = end)"
    (let [ds (ds/->dataset {:a [1] :b [2] :c [3]})]
      (is (= [:b] (vec (ds/column-names (core/dt ds :select (core/col-range :b :b))))))))
  (testing ":select with col-range — reversed endpoints selects same columns"
    (let [ds (ds/->dataset {:a [1] :b [2] :c [3] :d [4]})]
      (is (= [:b :c] (vec (ds/column-names (core/dt ds :select (core/col-range :c :b))))))))
  (testing ":select with col-range — unknown start column throws"
    (let [ds (ds/->dataset {:a [1] :b [2]})
          e (try (core/dt ds :select (core/col-range :z :b)) nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (= :unknown-column (:dt/error (ex-data e))))))
  (testing ":select with col-range — unknown end column throws"
    (let [ds (ds/->dataset {:a [1] :b [2]})
          e (try (core/dt ds :select (core/col-range :a :z)) nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (= :unknown-column (:dt/error (ex-data e)))))))

(deftest select-col-range-pipeline
  (testing ":select with col-range composes with :where and preserves row data"
    (let [d (ds/->dataset {:id [1 2 3] :a [10 20 30] :b [40 50 60] :c [70 80 90]})
          result (core/dt d :where #dt/e (> :a 10) :select (core/col-range :a :b))]
      (is (= [:a :b] (vec (ds/column-names result))))
      (is (= 2 (ds/row-count result)))
      (is (= [20 30] (vec (result :a)))))))

(deftest plain-fn-where
  (testing "plain fn predicate in :where"
    (let [result (core/dt penguins :where #(> (:mass %) 4000))]
      (is (= 2 (ds/row-count result)))
      (is (every? #(> % 4000) (vec (result :mass)))))))

(deftest plain-fn-set
  (testing "plain fn in :set derives column from row map"
    (let [result (core/dt penguins :set {:mass-kg #(/ (:mass %) 1000.0)})]
      (is (= 5 (ds/row-count result)))
      (is (= 3.75 (first (vec (result :mass-kg))))))))

(deftest plain-fn-agg
  (testing "plain fn in :agg receives group dataset"
    (let [result (core/dt penguins :by [:species]
                          :agg {:avg #(tech.v3.datatype.functional/mean (:mass %))})]
      (is (= 3 (ds/row-count result)))
      (is (contains? (set (ds/column-names result)) :avg)))))

(deftest set-agg-conflict
  (testing ":set + :agg in same call throws"
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Cannot combine"
                          (core/dt penguins :set {:x #dt/e (/ :mass 1000)} :agg {:n core/N}))))
  (testing ":within-order with neither :set nor :agg throws"
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #":within-order requires :set or :agg"
                          (core/dt penguins :within-order [(core/desc :mass)]))))
  (testing ":within-order with :agg is accepted (new in 2.0.6 — order-sensitive aggregation)"
    (core/reset-notes!)
    (is (ds/dataset? (core/dt penguins :by [:species] :agg {:n core/N}
                              :within-order [(core/desc :mass)]))))
  (testing ":within-order with :set (no :by) is accepted"
    (core/reset-notes!)
    (is (ds/dataset? (core/dt penguins :set {:x #dt/e (+ :mass 1)} :within-order [(core/desc :mass)]))))
  (testing ":within-order with :by + :set is accepted"
    (core/reset-notes!)
    (is (ds/dataset? (core/dt penguins :by [:species] :set {:x #dt/e (+ :mass 1)} :within-order [(core/desc :mass)])))))

(deftest map-set-simultaneous-semantics
  (testing "map :set cross-reference throws :map-set-cross-reference error"
    (let [e (try (core/dt penguins :set {:mass-k #dt/e (/ :mass 1000)
                                         :mass-2k #dt/e (* :mass-k 2)})
                 nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (some? e))
      (is (= :map-set-cross-reference (-> e ex-data :dt/error)))
      (is (= :mass-2k (-> e ex-data :dt/column)))
      (is (= #{:mass-k} (-> e ex-data :dt/sibling-refs)))))
  (testing "map :set with independent expressions succeeds"
    (let [result (core/dt penguins :set {:mass-k #dt/e (/ :mass 1000)
                                         :yr2 #dt/e (* :year 2)})]
      (is (contains? (set (ds/column-names result)) :mass-k))
      (is (contains? (set (ds/column-names result)) :yr2)))))

(deftest vector-set-sequential-semantics
  (testing "vector-of-pairs :set allows referencing earlier columns"
    (let [result (core/dt penguins :set [[:a #dt/e (/ :mass 1000)]
                                         [:b #dt/e (* :a 2)]])]
      (is (= 5 (ds/row-count result)))
      (is (contains? (set (ds/column-names result)) :b)))))

(deftest whole-table-agg
  (testing "whole-table :agg without :by"
    (let [result (core/dt penguins :agg {:n core/N :total #dt/e (sm :mass)})]
      (is (= 1 (ds/row-count result)))
      (is (= 5 (first (vec (result :n)))))
      (is (= 20850 (first (vec (result :total))))))))

(deftest threading-pipeline
  (testing "threaded pipeline with HAVING equivalent"
    (let [result (-> penguins
                     (core/dt :by [:species] :agg {:n core/N :avg #dt/e (mn :mass)})
                     (core/dt :where #dt/e (>= :n 2))
                     (core/dt :order-by [(core/desc :avg)]))]
      (is (= 2 (ds/row-count result)))
      (is (= "Gentoo" (first (vec (result :species))))))))

(deftest unknown-column-validation
  (testing "missing column in #dt/e throws with :dt/error :unknown-column"
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Unknown column"
                          (core/dt penguins :where #dt/e (> :nonexistent 100))))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Unknown column"
                          (core/dt penguins :set {:x #dt/e (+ :nonexistent 1)})))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Unknown column"
                          (core/dt penguins :agg {:avg #dt/e (mn :nonexistent)}))))
  (testing "typo in column name suggests closest match"
    (let [err (try (core/dt penguins :where #dt/e (> :maas 4000))
                   nil
                   (catch clojure.lang.ExceptionInfo e (ex-data e)))]
      (is (= :unknown-column (:dt/error err)))
      (is (= [:mass] (get-in err [:dt/closest :maas])))))
  (testing "distant typo produces no suggestion"
    (let [err (try (core/dt penguins :where #dt/e (> :zzzzz 4000))
                   nil
                   (catch clojure.lang.ExceptionInfo e (ex-data e)))]
      (is (nil? (get-in err [:dt/closest :zzzzz]))))))

(deftest unknown-column-zero-col-dataset
  (testing "validate-expr-cols on zero-column dataset throws structured error, not NPE"
    (let [ds (ds/->dataset {})
          e (try (core/dt ds :where #dt/e (> :mass 0)) nil
                 (catch clojure.lang.ExceptionInfo e e)
                 (catch NullPointerException e e))]
      (is (instance? clojure.lang.ExceptionInfo e))
      (is (= :unknown-column (:dt/error (ex-data e))))
      (is (empty? (get-in (ex-data e) [:dt/closest :mass])))))
  (testing "validate-select-cols on zero-column dataset throws structured error, not NPE"
    (let [ds (ds/->dataset {})
          e (try (core/dt ds :select :mass) nil
                 (catch clojure.lang.ExceptionInfo e e)
                 (catch NullPointerException e e))]
      (is (instance? clojure.lang.ExceptionInfo e))
      (is (= :unknown-column (:dt/error (ex-data e)))))))

(deftest if-special-form
  (testing "#dt/e if — basic conditional derivation"
    (let [result (core/dt penguins :set {:heavy #dt/e (if (> :mass 4000) "heavy" "light")})]
      (is (= ["light" "light" "heavy" "heavy" "light"]
             (vec (result :heavy))))))
  (testing "#dt/e if — no else branch yields nil"
    (let [result (core/dt penguins :set {:big #dt/e (if (> :mass 4500) "big")})]
      (is (= ["big" "big"] (filterv some? (vec (result :big)))))))
  (testing "#dt/e if — used in :where"
    (let [result (core/dt penguins :where #dt/e (if (> :mass 4000) true false))]
      (is (= 2 (ds/row-count result))))))

(deftest cond-special-form
  (testing "#dt/e cond — multi-branch categorization"
    (let [result (core/dt penguins :set {:size #dt/e (cond
                                                       (> :mass 4900) "large"
                                                       (> :mass 3800) "medium"
                                                       :else "small")})]
      (is (= ["small" "small" "large" "medium" "small"]
             (vec (result :size))))))
  (testing "#dt/e cond — :else always fires as final fallback"
    (let [result (core/dt penguins :set {:x #dt/e (cond :else "always")})]
      (is (every? #(= "always" %) (vec (result :x)))))))

(deftest let-special-form
  (testing "#dt/e let — intermediate bindings not added as columns"
    (let [result (core/dt penguins :set {:norm #dt/e (let [m (/ :mass 1000.0)]
                                                       (* m m))})]
      (is (not (contains? (set (ds/column-names result)) :m)))
      (is (= 4 (count (ds/column-names result))))))
  (testing "#dt/e let — sequential bindings (later refs earlier)"
    (let [result (core/dt penguins
                          :set {:final #dt/e (let [a (/ :mass 1000.0)
                                                   b (* a 2.0)]
                                               b)})]
      (is (= [7.5 7.6 10.0 9.6 7.0]
             (mapv #(/ (Math/round (* % 10.0)) 10.0)
                   (vec (result :final)))))))
  (testing "#dt/e let — combined with if"
    (let [result (core/dt penguins
                          :set {:adj #dt/e (let [base (if (> :mass 4000) 1.1 1.0)]
                                             (* base :mass))})]
      (is (= [3750.0 3800.0 5500.0 5280.0 3500.0]
             (mapv double (vec (result :adj))))))))

(deftest coalesce-special-form
  (testing "coalesce — returns first non-nil column value"
    (let [ds (ds/->dataset {:a [nil nil 3.0] :b [nil 2.0 4.0]})
          result (core/dt ds :set {:c #dt/e (coalesce :a :b 0.0)})]
      (is (= [0.0 2.0 3.0] (vec (result :c))))))
  (testing "coalesce — literal fallback when all columns nil"
    (let [ds (ds/->dataset {:a [nil "Alice" nil] :b ["Unknown" "Bob" nil]})
          result (core/dt ds :set {:name #dt/e (coalesce :a :b "Default")})]
      (is (= ["Unknown" "Alice" "Default"] (vec (result :name))))))
  (testing "coalesce — single arg passthrough"
    (let [ds (ds/->dataset {:a [1.0 nil 3.0]})
          result (core/dt ds :set {:b #dt/e (coalesce :a 0.0)})]
      (is (= [1.0 0.0 3.0] (vec (result :b))))))
  (testing "coalesce — used in :where"
    (let [ds (ds/->dataset {:a [nil nil 3.0] :b [nil 2.0 4.0]})
          result (core/dt ds :where #dt/e (> (coalesce :a :b 0.0) 1.5))]
      (is (= 2 (ds/row-count result))))))

(deftest coalesce-finite-special-form
  ;; coalesce-finite: first FINITE value (skips nil AND NaN/±Inf), unlike coalesce
  ;; which only skips nil. Absorbs the (coalesce (nonfin2na a) (nonfin2na b) …) idiom.
  (testing "skips nil, NaN, and ±Inf to the first finite value"
    (let [ds (ds/->dataset {:a [1.0 ##NaN nil ##Inf] :b [10.0 20.0 30.0 40.0]})]
      (is (= [1.0 20.0 30.0 ##Inf] (vec ((core/dt ds :set {:c #dt/e (coalesce :a :b)}) :c))))
      (is (= [1.0 20.0 30.0 40.0]  (vec ((core/dt ds :set {:c #dt/e (coalesce-finite :a :b)}) :c))))))
  (testing "coalescef is a synonym"
    (let [ds (ds/->dataset {:a [##NaN 5.0] :b [7.0 9.0]})]
      (is (= [7.0 5.0] (vec ((core/dt ds :set {:c #dt/e (coalescef :a :b)}) :c))))))
  (testing "all-non-finite → nil; non-numeric fallback is treated as absent (no throw)"
    (is (= [nil] (vec ((core/dt (ds/->dataset {:a [##NaN] :b [##Inf]})
                                :set {:c #dt/e (coalesce-finite :a :b)}) :c))))
    (is (= [nil nil] (vec ((core/dt (ds/->dataset {:a [##NaN nil]})
                                    :set {:c #dt/e (coalesce-finite :a "x")}) :c))))))

(deftest count-distinct-agg
  (testing "count-distinct — whole-table"
    (let [ds (ds/->dataset {:species ["Adelie" "Adelie" "Gentoo" "Chinstrap" "Gentoo"]})
          result (core/dt ds :agg {:n #dt/e (count-distinct :species)})]
      (is (= 3 (first (vec (result :n)))))))
  (testing "count-distinct — grouped"
    (let [ds (ds/->dataset {:species ["Adelie" "Adelie" "Gentoo" "Chinstrap" "Gentoo"]
                            :year [2007 2008 2007 2008 2007]})
          result (core/dt ds :by [:year] :agg {:n #dt/e (count-distinct :species)})]
      (is (= 2 (ds/row-count result)))
      (is (every? #(= 2 %) (vec (result :n)))))))

(deftest pass-nil-wrapper
  (testing "pass-nil — guards specified column, returns nil on missing"
    (let [ds (ds/->dataset {:x-str ["1" nil "3"]})
          result (core/dt ds :set {:x (core/pass-nil #(Integer/parseInt (:x-str %)) :x-str)})]
      (is (= [1 nil 3] (vec (result :x))))))
  (testing "pass-nil — multiple guard columns"
    (let [ds (ds/->dataset {:a [1.0 nil 3.0] :b [2.0 2.0 nil]})
          result (core/dt ds :set {:c (core/pass-nil #(+ (:a %) (:b %)) :a :b)})]
      (is (= [3.0 nil nil] (vec (result :c))))))
  (testing "pass-nil — no nil values, fn runs normally"
    (let [ds (ds/->dataset {:x ["1" "2" "3"]})
          result (core/dt ds :set {:n (core/pass-nil #(Integer/parseInt (:x %)) :x)})]
      (is (= [1 2 3] (vec (result :n))))))
  (testing "pass-nil — used in :where"
    (let [ds (ds/->dataset {:x-str ["1" nil "30"]})
          result (core/dt ds :where (core/pass-nil #(> (Integer/parseInt (:x-str %)) 5) :x-str))]
      (is (= 1 (ds/row-count result))))))

(deftest rename-fn
  (testing "rename renames columns without dropping any"
    (let [result (core/rename penguins {:mass :weight-kg :species :penguin-species})]
      (is (= #{:penguin-species :weight-kg :year} (set (ds/column-names result))))
      (is (= (ds/row-count penguins) (ds/row-count result))))))

;; ---------------------------------------------------------------------------
;; Window AST node parsing (#dt/e win/* integration)
;; ---------------------------------------------------------------------------

(deftest win-ast-parsing
  (testing "win/* symbols produce :win AST nodes"
    (let [ast #dt/e (win/rank :mass)]
      (is (= :win (:node/type ast)))
      (is (= :win/rank (:win/op ast)))
      (is (= :col (-> ast :win/args first :node/type)))
      (is (= :mass (-> ast :win/args first :col/name)))))

  (testing "win/lag parses column and offset args"
    (let [ast #dt/e (win/lag :mass 1)]
      (is (= :win/lag (:win/op ast)))
      (is (= 2 (count (:win/args ast))))
      (is (= :col (-> ast :win/args first :node/type)))
      (is (= :lit (-> ast :win/args second :node/type)))
      (is (= 1 (-> ast :win/args second :lit/value)))))

  (testing "win/* nested inside regular ops"
    (let [ast #dt/e (- :mass (win/lag :mass 1))]
      (is (= :op (:node/type ast)))
      (is (= :- (:op/name ast)))
      (is (= :win (-> ast :op/args second :node/type)))
      (is (= :win/lag (-> ast :op/args second :win/op)))))

  (testing "all 10 win/* symbols parse"
    (doseq [[sym expected] [['win/rank :win/rank]
                            ['win/dense-rank :win/dense-rank]
                            ['win/row-number :win/row-number]
                            ['win/lag :win/lag]
                            ['win/lead :win/lead]
                            ['win/cumsum :win/cumsum]
                            ['win/cummin :win/cummin]
                            ['win/cummax :win/cummax]
                            ['win/cummean :win/cummean]
                            ['win/rleid :win/rleid]]]
      (let [ast (datajure.expr/read-expr (list sym :mass))]
        (is (= :win (:node/type ast)) (str sym " should produce :win node"))
        (is (= expected (:win/op ast)) (str sym " -> " (:win/op ast)))))))

(deftest win-col-refs
  (testing "col-refs traverses :win nodes"
    (is (= #{:mass} (datajure.expr/col-refs #dt/e (win/rank :mass))))
    (is (= #{:mass} (datajure.expr/col-refs #dt/e (win/lag :mass 1))))
    (is (= #{:mass} (datajure.expr/col-refs #dt/e (- :mass (win/lag :mass 1))))))

  (testing "win-refs extracts window op keywords"
    (is (= #{:win/rank} (datajure.expr/win-refs #dt/e (win/rank :mass))))
    (is (= #{:win/lag} (datajure.expr/win-refs #dt/e (- :mass (win/lag :mass 1)))))
    (is (= #{} (datajure.expr/win-refs #dt/e (> :mass 4000))))))

(deftest win-context-validation
  (testing "win/* in :where throws :win-outside-window"
    (is (thrown-with-msg? Exception #"Window function"
                          (core/dt penguins :where #dt/e (> (win/rank :mass) 1))))
    (let [ed (try (core/dt penguins :where #dt/e (> (win/rank :mass) 1))
                  (catch Exception e (ex-data e)))]
      (is (= :win-outside-window (:dt/error ed)))
      (is (= #{:win/rank} (:dt/win-ops ed)))))

  (testing "win/* in :set without :by succeeds (whole-dataset window mode)"
    (core/reset-notes!)
    (let [result (core/dt penguins :set {:rank #dt/e (win/rank :mass)})]
      (is (ds/dataset? result))
      (is (contains? (set (ds/column-names result)) :rank))
      (is (= (ds/row-count penguins) (ds/row-count result)))))

  (testing "win/* in :agg throws :win-outside-window"
    (is (thrown-with-msg? Exception #"Window function"
                          (core/dt penguins :by [:species] :agg {:rank #dt/e (win/rank :mass)})))
    (is (thrown-with-msg? Exception #"Window function"
                          (core/dt penguins :agg {:rank #dt/e (win/rank :mass)}))))

  (testing "win/* nested in arithmetic in non-:set context"
    (is (thrown-with-msg? Exception #"Window function"
                          (core/dt penguins :where #dt/e (> (win/cumsum :mass) 10000)))))

  (testing "win/* in :by + :set (partitioned window mode) executes successfully"
    (core/reset-notes!)
    (let [result (core/dt penguins :by [:species] :set {:rank #dt/e (win/rank :mass)})]
      (is (ds/dataset? result))
      (is (contains? (set (ds/column-names result)) :rank)))))

(deftest within-order-invalid-errors
  (testing ":within-order without :set or :agg throws :within-order-invalid"
    (let [ed (try (core/dt penguins :within-order [(core/asc :mass)])
                  nil
                  (catch clojure.lang.ExceptionInfo e (ex-data e)))]
      (is (some? ed))
      (is (= :within-order-invalid (:dt/error ed)))))
  (testing ":within-order + :where only (no :set or :agg) still throws"
    (let [ed (try (core/dt penguins :where #dt/e (> :mass 0) :within-order [(core/asc :mass)])
                  nil
                  (catch clojure.lang.ExceptionInfo e (ex-data e)))]
      (is (some? ed))
      (is (= :within-order-invalid (:dt/error ed))))))

(deftest by-requires-set-or-agg
  (let [err (fn [f] (try (f) nil (catch clojure.lang.ExceptionInfo e (:dt/error (ex-data e)))))]
    (testing "a bare :by throws instead of being silently ignored"
      (is (= :by-requires-set-or-agg (err #(core/dt penguins :by [:species]))))
      (is (= :by-requires-set-or-agg (err #(core/dt penguins :by :species))))
      (is (= :by-requires-set-or-agg (err #(core/dt penguins :by (fn [r] (:species r)))))))
    (testing "alongside other non-grouping keys it still throws"
      (is (= :by-requires-set-or-agg
             (err #(core/dt penguins :where #dt/e (> :mass 0) :by [:species]
                            :select [:species] :order-by [:species] :take 2)))))
    (testing "the message points at the alternatives"
      (let [msg (try (core/dt penguins :by [:species]) nil
                     (catch clojure.lang.ExceptionInfo e (ex-message e)))]
        (is (re-find #":agg" msg))
        (is (re-find #":order-by" msg))
        (is (re-find #"distinct-rows" msg))))
    (testing "an absent or nil :by is fine"
      (is (ds/dataset? (core/dt penguins :by nil :select [:species]))))))

(deftest within-order-with-agg
  (testing ":within-order with :agg + :by enables OHLC in one call"
    (core/reset-notes!)
    (let [trades (ds/->dataset {:sym ["A" "A" "A" "B" "B" "B"]
                                :time [3 1 2 2 1 3]
                                :price [10.3 10.1 10.2 20.2 20.0 20.3]
                                :size [100 300 200 200 500 100]})
          result (core/dt trades
                          :by [:sym]
                          :within-order [(core/asc :time)]
                          :agg {:open #dt/e (first-val :price)
                                :close #dt/e (last-val :price)
                                :n core/N})
          rows (ds/mapseq-reader result)
          a-row (first (filter #(= "A" (:sym %)) rows))
          b-row (first (filter #(= "B" (:sym %)) rows))]
      (is (= 10.1 (:open a-row)))
      (is (= 10.3 (:close a-row)))
      (is (= 20.0 (:open b-row)))
      (is (= 20.3 (:close b-row)))))

  (testing ":within-order with :agg (no :by) sorts whole dataset before aggregation"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:date [3 1 2] :price [105.0 100.0 110.0]})
          result (core/dt ds
                          :within-order [(core/asc :date)]
                          :agg {:first-price #dt/e (first-val :price)
                                :last-price #dt/e (last-val :price)
                                :n core/N})]
      (is (= 100.0 (first (vec (:first-price result)))))
      (is (= 105.0 (first (vec (:last-price result)))))
      (is (= 3 (first (vec (:n result)))))))

  (testing ":within-order with :agg respects :desc"
    (core/reset-notes!)
    (let [trades (ds/->dataset {:sym ["A" "A" "A"] :time [1 2 3] :price [10.0 20.0 30.0]})
          result (core/dt trades
                          :by [:sym]
                          :within-order [(core/desc :time)]
                          :agg {:open #dt/e (first-val :price)
                                :close #dt/e (last-val :price)})]
      (is (= 30.0 (first (vec (:open result)))))
      (is (= 10.0 (first (vec (:close result)))))))

  (testing ":within-order is no-op for order-insensitive aggs"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:sym ["A" "A" "A"] :x [10.0 20.0 30.0]})
          r1 (core/dt ds :by [:sym] :agg {:s #dt/e (sm :x) :m #dt/e (mn :x)})
          r2 (core/dt ds :by [:sym]
                      :within-order [(core/desc :x)]
                      :agg {:s #dt/e (sm :x) :m #dt/e (mn :x)})]
      (is (= (vec (:s r1)) (vec (:s r2))))
      (is (= (vec (:m r1)) (vec (:m r2)))))))

(deftest agg-max-min
  (testing "mx/mi aggregate column max/min inside #dt/e (OHLC hi/lo)"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:sym ["A" "A" "A" "B" "B"] :price [10.0 12.0 11.0 20.0 19.0]})
          rows (ds/mapseq-reader (core/dt ds :by [:sym]
                                          :agg {:hi #dt/e (mx :price) :lo #dt/e (mi :price)}))
          a (first (filter #(= "A" (:sym %)) rows))
          b (first (filter #(= "B" (:sym %)) rows))]
      (is (= 12.0 (:hi a)))
      (is (= 10.0 (:lo a)))
      (is (= 20.0 (:hi b)))
      (is (= 19.0 (:lo b)))))

  (testing "mx/mi skip nil (regression: dfn/reduce-max mis-handles missing values)"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:g ["a" "a" "a" "a"] :v [3.0 nil 1.0 2.0]})
          row (first (ds/mapseq-reader (core/dt ds :by [:g]
                                                :agg {:hi #dt/e (mx :v) :lo #dt/e (mi :v)})))]
      (is (= 3.0 (:hi row)))      ; not 2.0 — nil at index 1 must not corrupt the max
      (is (= 1.0 (:lo row)))))

  (testing "mx/mi return nil for an all-missing column"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:v [nil nil nil]})
          row (first (ds/mapseq-reader (core/dt ds :agg {:hi #dt/e (mx :v) :lo #dt/e (mi :v)})))]
      (is (nil? (:hi row)))
      (is (nil? (:lo row)))))

  (testing "mx/mi compose inside larger #dt/e expressions"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:sym ["A" "A"] :price [10.0 12.0]})
          row (first (ds/mapseq-reader (core/dt ds :by [:sym]
                                                :agg {:range #dt/e (- (mx :price) (mi :price))})))]
      (is (= 2.0 (:range row))))))

(deftest dt-e-full-name-agg-aliases
  (testing "full-name aggregations work inside #dt/e and skip nil"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:g ["a" "a" "a" "a"] :v [10.0 nil 20.0 30.0]})
          row (first (ds/mapseq-reader
                      (core/dt ds :by [:g]
                               :agg {:mean #dt/e (mean :v)   :sum #dt/e (sum :v)
                                     :med  #dt/e (median :v) :sdv #dt/e (stddev :v)
                                     :var  #dt/e (variance :v)
                                     :hi   #dt/e (max* :v)   :lo  #dt/e (min* :v)
                                     :ct   #dt/e (count* :v)})))]
      (is (= 20.0 (:mean row)))   ; (10+20+30)/3, nil skipped
      (is (= 60.0 (:sum row)))
      (is (= 20.0 (:med row)))
      (is (= 30.0 (:hi row)))
      (is (= 10.0 (:lo row)))
      (is (= 3 (:ct row)))        ; non-nil count
      (is (number? (:sdv row)))
      (is (number? (:var row)))))

  (testing "full name and concise alias compile to the same op"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:v [1.0 2.0 3.0 4.0]})
          one (fn [sym->ast] (first ((core/dt ds :agg {:m sym->ast}) :m)))]
      (is (= (one #dt/e (mean :v)) (one #dt/e (mn :v))))
      (is (= (one #dt/e (sum :v))  (one #dt/e (sm :v))))
      (is (= (one #dt/e (max* :v)) (one #dt/e (mx :v))))
      (is (= (one #dt/e (min* :v)) (one #dt/e (mi :v))))))

  (testing "concise aliases for the remaining agg ops also work in #dt/e"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:w [1.0 2.0 1.0] :v [10.0 20.0 30.0]})
          one (fn [sym->ast] (first ((core/dt ds :agg {:m sym->ast}) :m)))]
      (is (= (one #dt/e (nuniq :v)) (one #dt/e (count-distinct :v))))
      (is (= (one #dt/e (fst :v))   (one #dt/e (first-val :v))))
      (is (= (one #dt/e (lst :v))   (one #dt/e (last-val :v))))
      (is (= (one #dt/e (wa :w :v)) (one #dt/e (wavg :w :v))))
      (is (= (one #dt/e (ws :w :v)) (one #dt/e (wsum :w :v)))))))

(deftest agg-plain-fn-footgun
  (testing "plain fn returning a column via (:col %) throws structured error"
    (let [ds (ds/->dataset {:species ["A" "A" "B"] :mass [10 20 30]})
          ed (try (core/dt ds :by [:species] :agg {:x #(:mass %)})
                  nil
                  (catch clojure.lang.ExceptionInfo e (ex-data e)))]
      (is (some? ed))
      (is (= :agg-plain-fn-returned-non-scalar (:dt/error ed)))
      (is (= :x (:dt/column ed)))
      (is (= :column (:dt/returned-type ed)))))
  (testing "whole-table plain fn also catches the footgun (no :by)"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:mass [10 20 30]})
          ed (try (core/dt ds :agg {:x #(:mass %)})
                  nil
                  (catch clojure.lang.ExceptionInfo e (ex-data e)))]
      (is (some? ed))
      (is (= :agg-plain-fn-returned-non-scalar (:dt/error ed)))))
  (testing "plain fn returning a dataset throws with :returned-type :dataset"
    (let [ds (ds/->dataset {:species ["A" "A"] :mass [10 20]})
          ed (try (core/dt ds :by [:species] :agg {:x identity})
                  nil
                  (catch clojure.lang.ExceptionInfo e (ex-data e)))]
      (is (some? ed))
      (is (= :agg-plain-fn-returned-non-scalar (:dt/error ed)))
      (is (= :dataset (:dt/returned-type ed)))))
  (testing "correct plain fn (dfn/mean) works as before"
    (let [ds (ds/->dataset {:species ["A" "A" "B"] :mass [10 20 30]})
          result (core/dt ds :by [:species]
                          :agg {:avg (fn [sub] (tech.v3.datatype.functional/mean (:mass sub)))})
          rows (ds/mapseq-reader result)]
      (is (= 15.0 (:avg (first (filter #(= "A" (:species %)) rows)))))
      (is (= 30.0 (:avg (first (filter #(= "B" (:species %)) rows)))))))
  (testing "#dt/e agg unaffected by footgun check"
    (let [ds (ds/->dataset {:species ["A" "A" "B"] :mass [10 20 30]})
          result (core/dt ds :by [:species] :agg {:avg #dt/e (mn :mass)})
          rows (ds/mapseq-reader result)]
      (is (= 15.0 (:avg (first (filter #(= "A" (:species %)) rows)))))))
  (testing "plain fn returning a string scalar works (not a footgun)"
    (let [ds (ds/->dataset {:species ["A" "A" "B"] :mass [10 20 30]})
          result (core/dt ds :by [:species] :agg {:label (fn [_] "ok")})]
      (is (every? #(= "ok" %) (vec (:label result)))))))

(deftest nrow-alias
  (testing "nrow is equivalent to N in :agg"
    (let [ds (ds/->dataset {:species ["A" "A" "B"] :mass [10 20 30]})
          r1 (core/dt ds :by [:species] :agg {:n core/N})
          r2 (core/dt ds :by [:species] :agg {:n core/nrow})]
      (is (= (ds/mapseq-reader r1) (ds/mapseq-reader r2)))))
  (testing "nrow works in whole-table agg"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [1 2 3 4 5]})
          result (core/dt ds :agg {:count core/nrow})]
      (is (= 5 (first (vec (:count result))))))))

(deftest unknown-op-in-dt-e-error
  (testing "typo for base op gets structured error with suggestion"
    (let [ed (try (read-string "#dt/e (sqq :x)")
                  nil
                  (catch clojure.lang.ExceptionInfo e (ex-data e)))]
      (is (some? ed))
      (is (= :unknown-op (:dt/error ed)))
      (is (= 'sqq (:dt/op ed)))
      (is (contains? (set (:dt/suggestions ed)) 'sq))))
  (testing "typo for win/* op suggests the right namespaced op"
    (let [ed (try (read-string "#dt/e (win/mvag :x 20)")
                  nil
                  (catch clojure.lang.ExceptionInfo e (ex-data e)))]
      (is (= :unknown-op (:dt/error ed)))
      (is (contains? (set (:dt/suggestions ed)) 'win/mavg))))
  (testing "typo for row/* op suggests correct row function"
    (let [ed (try (read-string "#dt/e (row/sumz :a :b)")
                  nil
                  (catch clojure.lang.ExceptionInfo e (ex-data e)))]
      (is (= :unknown-op (:dt/error ed)))
      (is (contains? (set (:dt/suggestions ed)) 'row/sum))))
  (testing "typo for stat/* op suggests correct stat function"
    (let [ed (try (read-string "#dt/e (stat/standardise :x)")
                  nil
                  (catch clojure.lang.ExceptionInfo e (ex-data e)))]
      (is (= :unknown-op (:dt/error ed)))
      (is (contains? (set (:dt/suggestions ed)) 'stat/standardize))))
  (testing "nonsense op gets error without misleading suggestions"
    (let [ed (try (read-string "#dt/e (zzz :y)")
                  nil
                  (catch clojure.lang.ExceptionInfo e (ex-data e)))]
      (is (= :unknown-op (:dt/error ed)))
      (is (nil? (:dt/suggestions ed)))))
  (testing "error message is human-readable"
    (let [msg (try (read-string "#dt/e (logg :x)")
                   nil
                   (catch clojure.lang.ExceptionInfo e (.getMessage e)))]
      (is (re-find #"Unknown op" msg))
      (is (re-find #"logg" msg))
      (is (re-find #"log" msg)))))

(deftest levenshtein-damerau-correctness
  ;; Phase 63: the two copies of Damerau-Levenshtein (core.clj and expr.clj)
  ;; have been deduplicated into a single public expr/damerau-levenshtein.
  ;; Tests now exercise the single source of truth.
  (testing "single-char substitution: distance 1"
    (is (= 1 (datajure.expr/damerau-levenshtein "cat" "bat"))))
  (testing "single adjacent transposition: distance 1 (Damerau property)"
    (is (= 1 (datajure.expr/damerau-levenshtein "hieght" "height"))))
  (testing "classic Levenshtein: kitten -> sitting is distance 3"
    (is (= 3 (datajure.expr/damerau-levenshtein "kitten" "sitting"))))
  (testing "empty strings"
    (is (= 0 (datajure.expr/damerau-levenshtein "" "")))
    (is (= 3 (datajure.expr/damerau-levenshtein "abc" "")))
    (is (= 3 (datajure.expr/damerau-levenshtein "" "abc"))))
  (testing "identical strings: distance 0"
    (is (= 0 (datajure.expr/damerau-levenshtein "height" "height"))))
  (testing "no transposition credit for non-adjacent swaps"
    ;; "acb" -> "bca" is 2 (two subs), not 1 — not adjacent
    (is (= 2 (datajure.expr/damerau-levenshtein "acb" "bca"))))
  (testing "column typo suggestion reaches :height"
    (let [ds (ds/->dataset {:species ["A"] :height [40] :mass [3500]})
          ed (try (core/dt ds :set {:bmi #dt/e (/ :mass :hieght)})
                  nil
                  (catch clojure.lang.ExceptionInfo e (ex-data e)))]
      (is (= [:height] (get-in ed [:dt/closest :hieght]))))))

(deftest win-rank-basic
  (let [ds (ds/->dataset {:grp ["A" "A" "A" "A"] :val [10 20 20 30]})
        result (core/dt ds :by [:grp] :set {:rank #dt/e (win/rank :val)
                                            :dense #dt/e (win/dense-rank :val)
                                            :rownum #dt/e (win/row-number :val)})]
    (is (= [1 2 2 4] (vec (:rank result))))
    (is (= [1 2 2 3] (vec (:dense result))))
    (is (= [1 2 3 4] (vec (:rownum result))))))

(deftest win-lag-lead
  (let [ds (ds/->dataset {:grp ["A" "A" "A" "A"] :val [10 20 30 40]})
        result (core/dt ds :by [:grp] :set {:prev #dt/e (win/lag :val 1)
                                            :nxt #dt/e (win/lead :val 1)})]
    (is (= [nil 10 20 30] (vec (:prev result))))
    (is (= [20 30 40 nil] (vec (:nxt result))))))

(deftest win-lag-lead-fill
  ;; {:fill v} fills the boundary positions (no history/future) — collapses the
  ;; common (coalesce (win/lag …) v) two-step into one op.
  (let [ds (ds/->dataset {:grp ["A" "A" "A" "A"] :val [10.0 20.0 30.0 40.0]})
        result (core/dt ds :by [:grp] :set {:prev #dt/e (win/lag :val 1 {:fill 0})
                                            :nxt  #dt/e (win/lead :val 2 {:fill 0})})]
    (is (= [0.0 10.0 20.0 30.0] (vec (:prev result))))
    (is (= [30.0 40.0 0.0 0.0] (vec (:nxt result)))))
  (testing "no :fill (default) keeps boundary nil"
    (let [ds (ds/->dataset {:grp ["A" "A"] :val [10 20]})]
      (is (= [nil 10] (vec (:p (core/dt ds :by [:grp] :set {:p #dt/e (win/lag :val 1)}))))))))

(deftest win-ema-options-map
  ;; {:alpha a} / {:period p} are self-documenting alternatives to the numeric
  ;; >=1→period / <1→alpha dispatch; results match the numeric forms exactly.
  (let [xs [10.0 20.0 30.0]
        ds (ds/->dataset {:grp ["A" "A" "A"] :val xs})
        alpha-map (vec (:e (core/dt ds :by [:grp] :set {:e #dt/e (win/ema :val {:alpha 0.18})})))
        alpha-num (vec (:e (core/dt ds :by [:grp] :set {:e #dt/e (win/ema :val 0.18)})))
        period-map (vec (:e (core/dt ds :by [:grp] :set {:e #dt/e (win/ema :val {:period 2})})))
        period-num (vec (:e (core/dt ds :by [:grp] :set {:e #dt/e (win/ema :val 2)})))]
    (is (= alpha-num alpha-map))
    (is (= period-num period-map))
    (testing "an options map with neither :alpha nor :period throws"
      (is (thrown? clojure.lang.ExceptionInfo
                   (vec (:e (core/dt ds :by [:grp] :set {:e #dt/e (win/ema :val {:foo 1})}))))))))

(deftest win-cumulative-fns
  (let [ds (ds/->dataset {:grp ["A" "A" "A"] :val [10 20 30]})
        result (core/dt ds :by [:grp] :set {:csum #dt/e (win/cumsum :val)
                                            :cmin #dt/e (win/cummin :val)
                                            :cmax #dt/e (win/cummax :val)
                                            :cmean #dt/e (win/cummean :val)})]
    (is (= [10.0 30.0 60.0] (vec (:csum result))))
    (is (= [10.0 10.0 10.0] (vec (:cmin result))))
    (is (= [10.0 20.0 30.0] (vec (:cmax result))))
    (is (= [10.0 15.0 20.0] (vec (:cmean result)))))
  (testing "leading nils remain nil (B1 regression)"
    (let [ds (ds/->dataset {:grp ["A" "A" "A" "A"] :val [nil nil 5.0 3.0]})
          result (core/dt ds :by [:grp] :set {:cmin #dt/e (win/cummin :val)
                                              :cmax #dt/e (win/cummax :val)})]
      (is (= [nil nil 5.0 3.0] (vec (:cmin result))))
      (is (= [nil nil 5.0 5.0] (vec (:cmax result)))))))

(deftest empty-dataset-by
  (testing "empty dataset with :by + :agg returns empty dataset (not nil)"
    (let [ds (ds/->dataset {:species ["Adelie" "Gentoo"] :mass [4000 5000]})
          empty-ds (core/dt ds :where #dt/e (> :mass 9999))]
      (is (= 0 (ds/row-count empty-ds)))
      (is (ds/dataset? (core/dt empty-ds :by [:species] :agg {:n core/N})))
      (is (= 0 (ds/row-count (core/dt empty-ds :by [:species] :agg {:n core/N}))))
      (is (ds/dataset? (core/dt empty-ds :by [:species] :set {:mass2 #dt/e (* :mass 2)})))
      (is (= 0 (ds/row-count (core/dt empty-ds :by [:species] :set {:mass2 #dt/e (* :mass 2)})))))))

(deftest win-rleid-basic
  (let [ds (ds/->dataset {:grp [1 1 1 1 1 1 1]
                          :sign ["+" "+" "+" "-" "-" "+" "+"]})
        result (core/dt ds :by [:grp] :set {:regime #dt/e (win/rleid :sign)})]
    (is (= [1 1 1 2 2 3 3] (vec (:regime result))))))

(deftest win-composite-expression
  (testing "win/lag inside arithmetic — spec example: change = mass - lag(mass,1)"
    (let [ds (ds/->dataset {:grp ["A" "A" "A"] :val [100 150 130]})
          result (core/dt ds :by [:grp] :set {:chg #dt/e (- :val (win/lag :val 1))})]
      (is (= [nil 50 -20] (mapv #(when % (long %)) (:chg result)))))))

(deftest win-with-within-order
  (testing "rank respects :within-order computation direction; output stays original order"
    (let [ds (ds/->dataset {:grp ["A" "A" "A"] :val [20 10 30]})
          result (core/dt ds :by [:grp]
                          :within-order [(core/desc :val)]
                          :set {:rank #dt/e (win/rank :val)})]
      ;; ranked in desc :val order (30→1, 20→2, 10→3) then scattered to original rows
      (is (= [2 3 1] (vec (:rank result))))
      (is (= [20 10 30] (vec (:val result)))))))

(deftest win-whole-dataset-window
  (testing "win/cumsum over whole dataset without :by"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:date [1 2 3 4 5] :price [100 102 101 105 103]})
          result (core/dt ds :set {:cum #dt/e (win/cumsum :price)})]
      (is (= [100.0 202.0 303.0 408.0 511.0] (vec (:cum result))))))

  (testing "win/lag without :by"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [10 20 30]})
          result (core/dt ds :set {:prev #dt/e (win/lag :x 1)})]
      (is (nil? (first (vec (:prev result)))))
      (is (= 10 (nth (vec (:prev result)) 1)))
      (is (= 20 (nth (vec (:prev result)) 2)))))

  (testing "win/rank without :by with :within-order — output keeps INPUT order (2.7.0)"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:val [30 10 20]})
          result (core/dt ds
                          :within-order [(core/asc :val)]
                          :set {:rank #dt/e (win/rank :val)})]
      ;; ranks computed over the sorted walk, scattered back to original rows
      (is (= [3 1 2] (vec (:rank result))))
      (is (= [30 10 20] (vec (:val result))))))

  (testing "composite win expression without :by"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:date [1 2 3] :price [100 110 105]})
          result (core/dt ds
                          :within-order [(core/asc :date)]
                          :set {:chg #dt/e (- :price (win/lag :price 1))})]
      (is (nil? (first (vec (:chg result)))))
      (is (= 10 (nth (vec (:chg result)) 1)))
      (is (= -5 (nth (vec (:chg result)) 2)))))

  (testing ":within-order without :by sets the computation order; output keeps input order (2.7.0)"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:date [3 1 2] :price [105 100 110]})
          result (core/dt ds
                          :within-order [(core/asc :date)]
                          :set {:cum #dt/e (win/cumsum :price)})]
      ;; cumsum walks by date (100, 110, 105 → 100, 210, 315), scattered back
      (is (= [315.0 100.0 210.0] (vec (:cum result))))
      (is (= [3 1 2] (vec (:date result))))))

  (testing ":within-order without :set or :agg throws"
    (is (thrown-with-msg? Exception #"requires :set or :agg"
                          (core/dt (ds/->dataset {:x [1]}) :within-order [(core/asc :x)]))))

  (testing ":within-order with :agg is now accepted (2.0.6)"
    (core/reset-notes!)
    (is (ds/dataset? (core/dt (ds/->dataset {:x [1]})
                              :within-order [(core/asc :x)]
                              :agg {:n core/N})))))

(deftest expr-composition-basic-reuse
  (testing "stored #dt/e expr works in :set"
    (let [bmi #dt/e (/ :mass 100)
          result (core/dt penguins :set {:bmi bmi})]
      (is (= 5 (ds/row-count result)))
      (is (= 37.5 (first (vec (:bmi result)))))))
  (testing "stored #dt/e expr works in :where"
    (let [big? #dt/e (> :mass 4000)
          result (core/dt penguins :where big?)]
      (is (= 2 (ds/row-count result)))
      (is (every? #(> % 4000) (vec (:mass result))))))
  (testing "stored #dt/e expr works in :agg"
    (let [avg-mass #dt/e (mn :mass)
          result (core/dt penguins :agg {:avg avg-mass})]
      (is (= 1 (ds/row-count result))))))

(deftest expr-composition-nested
  (testing "#dt/e (mn expr-var) — aggregation over composed expression"
    (let [bmi #dt/e (/ :mass 100)
          result (core/dt penguins :by [:species] :agg {:avg-bmi #dt/e (mn bmi)})]
      (is (= 3 (ds/row-count result)))
      (is (every? pos? (vec (:avg-bmi result))))))
  (testing "#dt/e (> expr-var literal) — comparison with composed expression"
    (let [bmi #dt/e (/ :mass 100)
          result (core/dt penguins :where #dt/e (> bmi 40))]
      (is (= 2 (ds/row-count result)))
      (is (every? #(> % 4000) (vec (:mass result))))))
  (testing "#dt/e (sd expr-var) — stddev over composed expression"
    (let [bmi #dt/e (/ :mass 100)
          result (core/dt penguins :agg {:sd-bmi #dt/e (sd bmi)})]
      (is (= 1 (ds/row-count result)))
      (is (pos? (first (vec (:sd-bmi result))))))))

(deftest expr-composition-col-refs
  (testing "col-refs traverses into composed expressions"
    (let [bmi #dt/e (/ :mass (sq :height))
          composed #dt/e (mn bmi)]
      (is (= #{:mass :height} (datajure.expr/col-refs composed)))))
  (testing "col-refs for non-composed lit returns empty"
    (is (= #{} (datajure.expr/col-refs {:node/type :lit :lit/value 42})))))

(deftest expr-composition-column-validation
  (testing "column validation catches typos in nested composed expressions"
    (let [bad #dt/e (/ :maas (sq :height))]
      (is (thrown-with-msg? Exception #"Unknown column"
                            (core/dt penguins :agg {:x #dt/e (mn bad)}))))))

(deftest row-ast-parsing
  (testing "row/* symbols produce :row AST nodes"
    (let [ast #dt/e (row/sum :q1 :q2)]
      (is (= :row (:node/type ast)))
      (is (= :row/sum (:row/op ast)))
      (is (= 2 (count (:row/args ast))))
      (is (= :col (-> ast :row/args first :node/type)))
      (is (= :q1 (-> ast :row/args first :col/name)))))

  (testing "all 6 row/* symbols parse"
    (doseq [[sym expected] [['row/sum :row/sum]
                            ['row/mean :row/mean]
                            ['row/min :row/min]
                            ['row/max :row/max]
                            ['row/count-nil :row/count-nil]
                            ['row/any-nil? :row/any-nil?]]]
      (let [ast (datajure.expr/read-expr (list sym :a :b))]
        (is (= :row (:node/type ast)) (str sym " should produce :row node"))
        (is (= expected (:row/op ast)) (str sym " -> " (:row/op ast))))))

  (testing "row/* nested inside regular ops"
    (let [ast #dt/e (> (row/sum :a :b) 10)]
      (is (= :op (:node/type ast)))
      (is (= :row (-> ast :op/args first :node/type))))))

(deftest row-col-refs
  (testing "col-refs traverses :row nodes"
    (is (= #{:q1 :q2 :q3} (datajure.expr/col-refs #dt/e (row/sum :q1 :q2 :q3))))
    (is (= #{:a :b} (datajure.expr/col-refs #dt/e (> (row/sum :a :b) 10)))))

  (testing "win-refs returns empty for row nodes"
    (is (= #{} (datajure.expr/win-refs #dt/e (row/sum :q1 :q2))))))

(deftest row-sum-basic
  (let [ds (ds/->dataset {:q1 [10 20 nil 40]
                          :q2 [1 nil 3 4]
                          :q3 [5 6 7 nil]})
        result (core/dt ds :set {:total #dt/e (row/sum :q1 :q2 :q3)})]
    (testing "nil treated as 0"
      (is (= 16.0 (nth (:total result) 0)))
      (is (= 26.0 (nth (:total result) 1)))
      (is (= 10.0 (nth (:total result) 2)))
      (is (= 44.0 (nth (:total result) 3)))))

  (testing "all-nil returns nil"
    (let [ds (ds/->dataset {:a [nil] :b [nil]})
          result (core/dt ds :set {:s #dt/e (row/sum :a :b)})]
      (is (nil? (nth (:s result) 0))))))

(deftest row-mean-basic
  (let [ds (ds/->dataset {:q1 [10.0 20.0 nil] :q2 [2.0 nil nil] :q3 [6.0 4.0 nil]})
        result (core/dt ds :set {:avg #dt/e (row/mean :q1 :q2 :q3)})]
    (testing "skips nil, averages non-nil"
      (is (= 6.0 (nth (:avg result) 0)))
      (is (= 12.0 (nth (:avg result) 1))))
    (testing "all-nil returns nil"
      (is (nil? (nth (:avg result) 2))))))

(deftest row-min-max-basic
  (let [ds (ds/->dataset {:a [10 nil 3] :b [5 7 nil] :c [8 nil nil]})
        result (core/dt ds :set {:lo #dt/e (row/min :a :b :c)
                                 :hi #dt/e (row/max :a :b :c)})]
    (testing "row/min skips nil"
      (is (= 5.0 (nth (:lo result) 0)))
      (is (= 7.0 (nth (:lo result) 1)))
      (is (= 3.0 (nth (:lo result) 2))))
    (testing "row/max skips nil"
      (is (= 10.0 (nth (:hi result) 0)))
      (is (= 7.0 (nth (:hi result) 1)))
      (is (= 3.0 (nth (:hi result) 2)))))

  (testing "all-nil returns nil"
    (let [ds (ds/->dataset {:a [nil] :b [nil]})
          result (core/dt ds :set {:lo #dt/e (row/min :a :b)
                                   :hi #dt/e (row/max :a :b)})]
      (is (nil? (nth (:lo result) 0)))
      (is (nil? (nth (:hi result) 0))))))

(deftest row-count-nil-and-any-nil
  (let [ds (ds/->dataset {:a [10 nil nil] :b [1 nil 3] :c [nil 6 7]})
        result (core/dt ds :set {:n-miss #dt/e (row/count-nil :a :b :c)
                                 :any #dt/e (row/any-nil? :a :b :c)})]
    (testing "row/count-nil counts missing"
      (is (= 1 (nth (:n-miss result) 0)))
      (is (= 2 (nth (:n-miss result) 1)))
      (is (= 1 (nth (:n-miss result) 2))))
    (testing "row/any-nil? detects missing"
      (is (= true (nth (:any result) 0)))
      (is (= true (nth (:any result) 1)))
      (is (= true (nth (:any result) 2)))))

  (testing "no nils present"
    (let [ds (ds/->dataset {:a [1 2] :b [3 4]})
          result (core/dt ds :set {:n #dt/e (row/count-nil :a :b)
                                   :any #dt/e (row/any-nil? :a :b)})]
      (is (= 0 (nth (:n result) 0)))
      (is (= false (nth (:any result) 0))))))

(deftest row-column-validation
  (testing "typo in row/* arg caught by column validation"
    (let [ds (ds/->dataset {:q1 [1] :q2 [2]})]
      (is (thrown-with-msg? Exception #"Unknown column"
                            (core/dt ds :set {:total #dt/e (row/sum :q1 :q999)}))))))

(deftest row-in-window-mode
  (testing "row/* works inside :by + :set window mode"
    (let [ds (ds/->dataset {:grp ["A" "A" "B" "B"]
                            :q1 [10 20 30 40]
                            :q2 [1 2 3 4]})
          result (core/dt ds :by [:grp] :set {:total #dt/e (row/sum :q1 :q2)})]
      (is (= [11.0 22.0 33.0 44.0] (vec (:total result)))))))

(deftest row-fns-all-nil-returns-nil-not-nan
  ;; Regression: row-sum/mean/min/max previously used :float64 readers
  ;; which coerce nil to NaN. Direct-reader callers (i.e. anyone using
  ;; datajure.row/* outside dt) saw NaN rather than nil for all-nil rows,
  ;; contradicting the docstring. Fixed by switching to :object readers.
  ;; Inside dt the bug was hidden because tech.v3.dataset folds NaN into
  ;; the :float64 column's missing set; outside dt it was observable.
  (testing "row-sum all-nil row yields nil, not NaN (direct-reader path)"
    (let [a (dtype/->reader [nil nil 1.0])
          b (dtype/->reader [nil nil 2.0])
          r (row/row-sum a b)]
      (is (nil? (nth r 0)))
      (is (nil? (nth r 1)))
      (is (= 3.0 (nth r 2)))))
  (testing "row-mean all-nil row yields nil, not NaN"
    (let [a (dtype/->reader [nil 1.0])
          b (dtype/->reader [nil 3.0])
          r (row/row-mean a b)]
      (is (nil? (nth r 0)))
      (is (= 2.0 (nth r 1)))))
  (testing "row-min all-nil row yields nil, not NaN"
    (let [a (dtype/->reader [nil 5.0])
          b (dtype/->reader [nil 3.0])
          r (row/row-min a b)]
      (is (nil? (nth r 0)))
      (is (= 3.0 (nth r 1)))))
  (testing "row-max all-nil row yields nil, not NaN"
    (let [a (dtype/->reader [nil 5.0])
          b (dtype/->reader [nil 3.0])
          r (row/row-max a b)]
      (is (nil? (nth r 0)))
      (is (= 5.0 (nth r 1))))))

(deftest win-delta-ratio-differ
  (testing "win/delta: nil first, correct diffs"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [10.0 20.0 30.0]})
          result (core/dt ds :set {:d #dt/e (win/delta :x)})]
      (is (nil? (first (vec (:d result)))))
      (is (= [10.0 10.0] (rest (vec (:d result)))))))

  (testing "win/ratio: nil first, correct ratios"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [10.0 20.0 30.0]})
          result (core/dt ds :set {:r #dt/e (win/ratio :x)})]
      (is (nil? (first (vec (:r result)))))
      (is (= [2.0 1.5] (rest (vec (:r result)))))))

  (testing "win/differ: first element true, changes on value change"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:s ["A" "A" "B" "B" "A"]})
          result (core/dt ds :set {:chg #dt/e (win/differ :s)})]
      (is (= [true false true false true] (vec (:chg result))))))

  (testing "win/differ: all same -> only first is true"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:s ["A" "A" "A"]})
          result (core/dt ds :set {:chg #dt/e (win/differ :s)})]
      (is (= [true false false] (vec (:chg result))))))

  (testing "win/delta: nil in middle propagates"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [10.0 nil 30.0]})
          result (core/dt ds :set {:d #dt/e (win/delta :x)})]
      (is (every? nil? (vec (:d result))))))

  (testing "win/delta per partition — first of each partition is nil"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:sym ["A" "A" "B" "B"]
                            :price [100.0 110.0 50.0 55.0]})
          result (core/dt ds :by [:sym] :set {:d #dt/e (win/delta :price)})
          rows (ds/mapseq-reader result)
          a-rows (filter #(= "A" (:sym %)) rows)
          b-rows (filter #(= "B" (:sym %)) rows)]
      (is (nil? (:d (first a-rows))))
      (is (= 10.0 (:d (second a-rows))))
      (is (nil? (:d (first b-rows))))
      (is (= 5.0 (:d (second b-rows))))))

  (testing "win/ratio composite: simple return (- (win/ratio :price) 1)"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:price [100.0 110.0 105.0]})
          result (core/dt ds
                          :within-order [(core/asc :price)]
                          :set {:ret #dt/e (- (win/ratio :price) 1)})]
      (is (nil? (first (vec (:ret result)))))
      (is (some? (second (vec (:ret result)))))))

  (testing "win/differ with :within-order"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:date [3 1 2] :signal ["B" "A" "A"]})
          result (core/dt ds
                          :within-order [(core/asc :date)]
                          :set {:chg #dt/e (win/differ :signal)})]
      ;; walked by date (A A B -> true false true), scattered to input order (2.7.0)
      (is (= [true true false] (vec (:chg result)))))))

(deftest win-ratio-zero-guard
  (testing "zero denominator produces nil, not Infinity"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:price [100.0 0.0 50.0 100.0]})
          result (core/dt ds :set {:r #dt/e (win/ratio :price)})
          vals (vec (:r result))]
      (is (nil? (first vals)))
      (is (= 0.0 (second vals)))
      (is (nil? (nth vals 2)))
      (is (= 2.0 (nth vals 3)))))

  (testing "simple-return idiom handles zero prices cleanly"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:price [100.0 0.0 50.0 100.0]})
          result (core/dt ds :set {:ret #dt/e (- (win/ratio :price) 1)})
          vals (vec (:ret result))]
      (is (nil? (first vals)))
      (is (= -1.0 (second vals)))
      (is (nil? (nth vals 2)))
      (is (= 1.0 (nth vals 3)))))

  (testing "no Infinity leaks into result"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:price [10.0 0.0 5.0]})
          result (core/dt ds :set {:r #dt/e (win/ratio :price)})]
      (is (every? (fn [v]
                    (or (nil? v)
                        (and (number? v) (Double/isFinite (double v)))))
                  (vec (:r result))))))

  (testing "per-partition: zero in one group doesn't affect others"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:sym ["A" "A" "B" "B"]
                            :price [100.0 0.0 50.0 100.0]})
          result (core/dt ds :by [:sym] :set {:r #dt/e (win/ratio :price)})
          rows (ds/mapseq-reader result)
          a-ratios (map :r (filter #(= "A" (:sym %)) rows))
          b-ratios (map :r (filter #(= "B" (:sym %)) rows))]
      (is (nil? (first a-ratios)))
      (is (= 0.0 (second a-ratios)))
      (is (nil? (first b-ratios)))
      (is (= 2.0 (second b-ratios))))))

(deftest win-rolling-fns
  (testing "win/mavg: expanding window at start, correct values"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [10.0 20.0 30.0 40.0 50.0]})
          result (core/dt ds :set {:ma #dt/e (win/mavg :x 3)})]
      (is (= [10.0 15.0 20.0 30.0 40.0] (vec (:ma result))))))

  (testing "win/msum: expanding window at start, correct values"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [10.0 20.0 30.0 40.0 50.0]})
          result (core/dt ds :set {:ms #dt/e (win/msum :x 3)})]
      (is (= [10.0 30.0 60.0 90.0 120.0] (vec (:ms result))))))

  (testing "win/mdev: sample std dev (ddof=1, default; matches R sd / the sd agg)"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [10.0 20.0 30.0 40.0 50.0]})
          vals (vec (:md (core/dt ds :set {:md #dt/e (win/mdev :x 3)})))]
      (is (nil? (first vals)))                                    ;; sd of 1 value undefined
      (is (< (Math/abs (- (second vals) (Math/sqrt 50.0))) 1e-9)) ;; [10 20] -> sqrt(50)=7.071
      (is (< (Math/abs (- (nth vals 2) 10.0)) 1e-9))))            ;; [10 20 30] -> sqrt(200/2)=10
  (testing "win/mdev with ddof=0: population std dev (q's mdev)"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [10.0 20.0 30.0 40.0 50.0]})
          vals (vec (:md (core/dt ds :set {:md #dt/e (win/mdev :x 3 0)})))]
      (is (= 0.0 (first vals)))
      (is (= 5.0 (second vals)))
      (is (< (Math/abs (- (nth vals 2) 8.165)) 0.001))))

  (testing "win/mmin: moving minimum"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [30.0 10.0 50.0 20.0 40.0]})
          result (core/dt ds :set {:mm #dt/e (win/mmin :x 3)})]
      (is (= [30.0 10.0 10.0 10.0 20.0] (vec (:mm result))))))

  (testing "win/mmax: moving maximum"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [30.0 10.0 50.0 20.0 40.0]})
          result (core/dt ds :set {:mm #dt/e (win/mmax :x 3)})]
      (is (= [30.0 30.0 50.0 50.0 50.0] (vec (:mm result))))))

  (testing "nil values skipped within window"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [10.0 nil 30.0]})
          result (core/dt ds :set {:ma #dt/e (win/mavg :x 3)})]
      (is (= [10.0 10.0 20.0] (vec (:ma result))))))

  (testing "all-nil window returns nil"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [nil nil nil]})
          result (core/dt ds :set {:ma #dt/e (win/mavg :x 3)})]
      (is (every? nil? (vec (:ma result))))))

  (testing "width=1 equals column itself"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [10.0 20.0 30.0]})
          result (core/dt ds :set {:ma #dt/e (win/mavg :x 1)})]
      (is (= [10.0 20.0 30.0] (vec (:ma result))))))

  (testing "per-partition: each group has independent expanding window"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:sym ["A" "A" "A" "B" "B"]
                            :price [10.0 20.0 30.0 100.0 80.0]})
          result (core/dt ds :by [:sym] :set {:ma #dt/e (win/mavg :price 2)})
          rows (ds/mapseq-reader result)
          a-mas (map :ma (filter #(= "A" (:sym %)) rows))
          b-mas (map :ma (filter #(= "B" (:sym %)) rows))]
      (is (= [10.0 15.0 25.0] a-mas))
      (is (= [100.0 90.0] b-mas))))

  (testing "win/mavg with :within-order"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:date [3 1 2] :x [30.0 10.0 20.0]})
          result (core/dt ds
                          :within-order [(core/asc :date)]
                          :set {:ma #dt/e (win/mavg :x 2)})]
      ;; walked by date (10 20 30 -> 10 15 25), scattered to input order (2.7.0)
      (is (= [25.0 10.0 15.0] (vec (:ma result))))))

  (testing "composite: mavg used in arithmetic expression"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [10.0 20.0 30.0]})
          result (core/dt ds :set {:diff #dt/e (- :x (win/mavg :x 2))})]
      (is (= [0.0 5.0 5.0] (vec (:diff result)))))))

(deftest win-ema-fills
  (testing "win/ema: period dispatch, correct values"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [10.0 20.0 30.0]})
          result (core/dt ds :set {:e #dt/e (win/ema :x 2)})
          vals (vec (:e result))]
      (is (= 10.0 (first vals)))
      (is (< (Math/abs (- (second vals) 16.667)) 0.001))
      (is (< (Math/abs (- (nth vals 2) 25.556)) 0.001))))

  (testing "win/ema: alpha dispatch produces same result as equivalent period"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [10.0 20.0 30.0]})
          r-period (core/dt ds :set {:e #dt/e (win/ema :x 2)})
          r-alpha (core/dt ds :set {:e #dt/e (win/ema :x 0.6667)})]
      (is (< (Math/abs (- (first (vec (:e r-period))) (first (vec (:e r-alpha))))) 0.001))
      (is (< (Math/abs (- (second (vec (:e r-period))) (second (vec (:e r-alpha))))) 0.001))))

  (testing "win/ema: nil in middle carries forward last ema"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [10.0 nil 30.0]})
          result (core/dt ds :set {:e #dt/e (win/ema :x 2)})
          vals (vec (:e result))]
      (is (= 10.0 (first vals)))
      (is (= 10.0 (second vals)))
      (is (some? (nth vals 2)))))

  (testing "win/ema: leading nils remain nil"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [nil nil 10.0 20.0]})
          result (core/dt ds :set {:e #dt/e (win/ema :x 2)})
          vals (vec (:e result))]
      (is (nil? (first vals)))
      (is (nil? (second vals)))
      (is (= 10.0 (nth vals 2)))
      (is (some? (nth vals 3)))))

  (testing "win/ema: per-partition independence"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:sym ["A" "A" "B" "B"]
                            :x [10.0 20.0 100.0 200.0]})
          result (core/dt ds :by [:sym] :set {:e #dt/e (win/ema :x 2)})
          rows (ds/mapseq-reader result)
          a-first (:e (first (filter #(= "A" (:sym %)) rows)))
          b-first (:e (first (filter #(= "B" (:sym %)) rows)))]
      (is (= 10.0 a-first))
      (is (= 100.0 b-first))))

  (testing "win/fills: basic forward-fill"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [1.0 nil nil 4.0 nil]})
          result (core/dt ds :set {:f #dt/e (win/fills :x)})]
      (is (= [1.0 1.0 1.0 4.0 4.0] (vec (:f result))))))

  (testing "win/fills: leading nils remain nil"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [nil nil 3.0 nil 5.0]})
          result (core/dt ds :set {:f #dt/e (win/fills :x)})
          vals (vec (:f result))]
      (is (nil? (first vals)))
      (is (nil? (second vals)))
      (is (= [3.0 3.0 5.0] (drop 2 vals)))))

  (testing "win/fills: no nils — passthrough"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [1.0 2.0 3.0]})
          result (core/dt ds :set {:f #dt/e (win/fills :x)})]
      (is (= [1.0 2.0 3.0] (vec (:f result))))))

  (testing "win/fills: per-partition — each group fills independently"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:sym ["A" "A" "A" "B" "B"]
                            :x [1.0 nil 3.0 nil 5.0]})
          result (core/dt ds :by [:sym] :set {:f #dt/e (win/fills :x)})
          rows (ds/mapseq-reader result)
          a-fs (map :f (filter #(= "A" (:sym %)) rows))
          b-fs (map :f (filter #(= "B" (:sym %)) rows))]
      (is (= [1.0 1.0 3.0] a-fs))
      (is (= [nil 5.0] b-fs))))

  (testing "win/fills: with :within-order — sort determines fill direction"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:date [3 1 2] :x [10.0 nil nil]})
          result (core/dt ds
                          :within-order [(core/asc :date)]
                          :set {:f #dt/e (win/fills :x)})
          vals (vec (:f result))]
      ;; walked by date (nil nil 10 -> nil nil 10), scattered to input order (2.7.0)
      (is (= 10.0 (first vals)))
      (is (nil? (second vals)))
      (is (nil? (nth vals 2))))))

;; ---------------------------------------------------------------------------
;; Aggregation helpers: first-val, last-val, wavg, wsum
;; ---------------------------------------------------------------------------

(deftest first-val-basic
  (testing "first-val returns the first value in a group"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:sym ["A" "A" "A" "B" "B"]
                            :price [10.0 12.0 11.0 5.0 6.0]})
          result (core/dt ds :by [:sym] :agg {:open #dt/e (first-val :price)})
          rows (into {} (map (fn [r] [(:sym r) (:open r)]) (ds/mapseq-reader result)))]
      (is (= 10.0 (rows "A")))
      (is (= 5.0 (rows "B"))))))

(deftest last-val-basic
  (testing "last-val returns the last value in a group"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:sym ["A" "A" "A" "B" "B"]
                            :price [10.0 12.0 11.0 5.0 6.0]})
          result (core/dt ds :by [:sym] :agg {:close #dt/e (last-val :price)})
          rows (into {} (map (fn [r] [(:sym r) (:close r)]) (ds/mapseq-reader result)))]
      (is (= 11.0 (rows "A")))
      (is (= 6.0 (rows "B"))))))

(deftest first-last-val-whole-table
  (testing "first-val / last-val work on whole table without :by"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [1.0 2.0 3.0]})
          r (core/dt ds :agg {:first #dt/e (first-val :x)
                              :last #dt/e (last-val :x)})]
      (is (= 1.0 (first (vec (:first r)))))
      (is (= 3.0 (first (vec (:last r))))))))

(deftest wavg-basic
  (testing "wavg computes weighted average (VWAP)"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:sym ["A" "A" "A" "B" "B"]
                            :price [10.0 12.0 11.0 5.0 6.0]
                            :size [100.0 200.0 150.0 300.0 100.0]})
          result (core/dt ds :by [:sym] :agg {:vwap #dt/e (wavg :size :price)})
          rows (into {} (map (fn [r] [(:sym r) (:vwap r)]) (ds/mapseq-reader result)))]
      (is (< (Math/abs (- (rows "A") (/ 5050.0 450.0))) 1e-9))
      (is (< (Math/abs (- (rows "B") (/ 2100.0 400.0))) 1e-9)))))

(deftest wsum-basic
  (testing "wsum computes weighted sum"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:sym ["A" "A" "B" "B"]
                            :w [1.0 2.0 3.0 4.0]
                            :v [10.0 20.0 30.0 40.0]})
          result (core/dt ds :by [:sym] :agg {:ws #dt/e (wsum :w :v)})
          rows (into {} (map (fn [r] [(:sym r) (:ws r)]) (ds/mapseq-reader result)))]
      (is (= 50.0 (rows "A"))) ;; 1*10 + 2*20
      (is (= 250.0 (rows "B")))))) ;; 3*30 + 4*40

(deftest wavg-nil-handling
  (testing "wavg skips rows where weight or value is nil"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:w [1.0 nil 2.0] :v [10.0 20.0 nil]})
          result (core/dt ds :agg {:wa #dt/e (wavg :w :v)})]
      (is (= 10.0 (first (vec (:wa result))))))))

(deftest wavg-zero-weight-sum
  ;; Regression: weights summing to zero threw ArithmeticException (Clojure's
  ;; boxed `/`), failing the whole :agg; integer inputs gave a Ratio.
  (testing "weights summing to zero give nil instead of throwing"
    (is (nil? (datajure.expr/wavg [0.0 0.0] [1.0 2.0])))
    (is (nil? (datajure.expr/wavg [0 0] [1 2])))
    (is (nil? (datajure.expr/wavg [1.0 -1.0] [1.0 2.0]))))
  (testing "one all-zero-weight group does not fail the other groups"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:g [1 1 2 2] :w [0.0 0.0 1.0 3.0] :v [1.0 2.0 1.0 2.0]})
          r (core/dt ds :by [:g] :agg {:wa #dt/e (wavg :w :v)})]
      (is (= [nil 1.75] (vec (:wa r))))))
  (testing "integer weights and values give a double, not a Ratio"
    (let [x (datajure.expr/wavg [1 2] [1 2])]
      (is (instance? Double x))
      (is (= (/ 5.0 3.0) x)))))

(deftest wavg-wsum-arity-error
  (testing "wavg/wsum with wrong arity throw a structured :wrong-arity error at read time"
    (let [ed (try (read-string "#dt/e (wavg :v)") nil
                  (catch clojure.lang.ExceptionInfo e (ex-data e)))]
      (is (= :wrong-arity (:dt/error ed)))
      (is (= 2 (:dt/expected ed)))
      (is (= 1 (:dt/got ed))))
    (let [msg (try (read-string "#dt/e (wsum :a :b :c)") nil
                   (catch clojure.lang.ExceptionInfo e (.getMessage e)))]
      (is (re-find #"takes exactly two arguments \(weight column, value column\)" msg))
      (is (re-find #"Got 3" msg))))
  (testing "concise wa/ws aliases are arity-checked too"
    (let [ed (try (read-string "#dt/e (wa :v)") nil
                  (catch clojure.lang.ExceptionInfo e (ex-data e)))]
      (is (= :wrong-arity (:dt/error ed)))
      (is (= 'wa (:dt/op ed)))))   ; message names the symbol the user wrote
  (testing "correct 2-arg wavg/wsum still parse cleanly"
    (is (some? (read-string "#dt/e (wavg :w :v)")))
    (is (some? (read-string "#dt/e (wsum :w :v)")))))

(deftest arith-nil-literal-error
  (testing "arithmetic with a literal nil throws a clear :arith-nil-literal error"
    (let [ed (try (read-string "#dt/e (+ :x nil)") nil
                  (catch clojure.lang.ExceptionInfo e (ex-data e)))]
      (is (= :arith-nil-literal (:dt/error ed)))
      (is (= '+ (:dt/op ed))))
    (let [msg (try (read-string "#dt/e (/ :x nil)") nil
                   (catch clojure.lang.ExceptionInfo e (.getMessage e)))]
      (is (re-find #"requires non-nil operands" msg))
      (is (re-find #"coalesce" msg))
      (is (re-find #"div0" msg)))
    ;; caught through nesting too
    (let [ed (try (read-string "#dt/e (+ :a (* :b nil))") nil
                  (catch clojure.lang.ExceptionInfo e (ex-data e)))]
      (is (= :arith-nil-literal (:dt/error ed)))))
  (testing "predicates and nil-handling tools are unaffected by the check"
    (is (some? (read-string "#dt/e (> :x nil)")))        ; comparison: nil-literal -> false, still compiles
    (is (some? (read-string "#dt/e (coalesce :x nil)")))  ; coalesce is a nil tool
    (is (some? (read-string "#dt/e (+ :x 1)")))))         ; normal arithmetic unaffected

(deftest wavg-wsum-unequal-lengths
  ;; Regression: wavg/wsum iterated (range (ecount weight-col)) without
  ;; checking the value column length. w<v silently truncated (wrong answer);
  ;; w>v NPE'd on (nth vr i). Now both throw :unequal-column-lengths.
  (testing "wavg with w shorter than v throws :unequal-column-lengths"
    (let [e (try (datajure.expr/wavg [1.0 2.0] [10.0 20.0 30.0]) nil
                 (catch clojure.lang.ExceptionInfo e e))
          ed (ex-data e)]
      (is (some? e))
      (is (= :unequal-column-lengths (:dt/error ed)))
      (is (= "wavg" (:dt/op ed)))
      (is (= 2 (:dt/weight-length ed)))
      (is (= 3 (:dt/value-length ed)))))
  (testing "wavg with w longer than v throws :unequal-column-lengths (would have NPE'd)"
    (let [e (try (datajure.expr/wavg [1.0 2.0 3.0] [10.0 20.0]) nil
                 (catch clojure.lang.ExceptionInfo e e))
          ed (ex-data e)]
      (is (some? e))
      (is (= :unequal-column-lengths (:dt/error ed)))
      (is (= 3 (:dt/weight-length ed)))
      (is (= 2 (:dt/value-length ed)))))
  (testing "wsum with mismatched lengths throws :unequal-column-lengths"
    (let [e (try (datajure.expr/wsum [1.0 2.0] [10.0 20.0 30.0]) nil
                 (catch clojure.lang.ExceptionInfo e e))
          ed (ex-data e)]
      (is (= :unequal-column-lengths (:dt/error ed)))
      (is (= "wsum" (:dt/op ed)))))
  (testing "equal-length wavg/wsum still work"
    (is (= 140.0 (datajure.expr/wsum [1.0 2.0 3.0] [10.0 20.0 30.0])))
    ;; wavg = (1*10 + 2*20 + 3*30) / (1+2+3) = 140/6
    (is (< (Math/abs (- (/ 140.0 6.0)
                        (datajure.expr/wavg [1.0 2.0 3.0] [10.0 20.0 30.0])))
           1e-9))))

;; ---------------------------------------------------------------------------
;; Bivariate aggregations: cov, corr; one-sample tstat
;; ---------------------------------------------------------------------------

(deftest cov-corr-basic
  (testing "cov/corr compute sample statistics in grouped :agg"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:g ["A" "A" "A" "B" "B" "B"]
                            :x [1.0 2.0 3.0 1.0 2.0 3.0]
                            :y [2.0 4.0 6.0 6.0 4.0 2.0]})
          result (core/dt ds :by [:g] :agg {:cv #dt/e (cov :x :y)
                                            :r #dt/e (corr :x :y)})
          rows (into {} (map (fn [r] [(:g r) r]) (ds/mapseq-reader result)))]
      ;; A: y = 2x -> sample cov = 2 * var(x) = 2.0, corr = 1.0
      (is (< (Math/abs (- 2.0 (:cv (rows "A")))) 1e-12))
      (is (< (Math/abs (- 1.0 (:r (rows "A")))) 1e-12))
      ;; B: y = -2x + 8 -> cov = -2.0, corr = -1.0
      (is (< (Math/abs (- -2.0 (:cv (rows "B")))) 1e-12))
      (is (< (Math/abs (- -1.0 (:r (rows "B")))) 1e-12))))
  (testing "corr matches the sample-moment reconstruction it replaces"
    ;; the momentum replication reconstructed corr from mn/sd/mxy moments with a
    ;; hand-written n/(n-1) correction; (corr :x :y) must agree with it
    (let [xs [1.2 -0.4 3.1 0.7 -2.2 1.9]
          ys [0.8 0.1 2.5 -0.6 -1.9 2.4]
          ds (ds/->dataset {:x xs :y ys})
          s (first (ds/mapseq-reader
                    (core/dt ds :agg {:mean-x #dt/e (mn :x) :sd-x #dt/e (sd :x)
                                      :mean-y #dt/e (mn :y) :sd-y #dt/e (sd :y)
                                      :mxy #dt/e (mn (* :x :y)) :n #dt/e (nrow)})))
          n (:n s)
          recon (/ (* (/ n (dec n))
                      (- (:mxy s) (* (:mean-x s) (:mean-y s))))
                   (* (:sd-x s) (:sd-y s)))
          r (first (vec (:r (core/dt ds :agg {:r #dt/e (corr :x :y)}))))]
      (is (< (Math/abs (- recon r)) 1e-12)))))

(deftest cov-corr-nil-and-degenerate
  (testing "cov/corr skip pairs where either value is nil (wavg's convention)"
    (let [ds (ds/->dataset {:x [1.0 nil 4.0 5.0] :y [2.0 5.0 nil 8.0]})
          result (core/dt ds :agg {:cv #dt/e (cov :x :y)
                                   :r #dt/e (corr :x :y)})]
      ;; complete pairs (1,2) (5,8): cov = (1-3)(2-5) + (5-3)(8-5) / 1 = 12
      (is (< (Math/abs (- 12.0 (first (vec (:cv result))))) 1e-12))
      (is (< (Math/abs (- 1.0 (first (vec (:r result))))) 1e-12))))
  (testing "fewer than two complete pairs -> nil"
    (is (nil? (datajure.expr/cov [1.0 nil] [nil 2.0])))
    (is (nil? (datajure.expr/corr [1.0] [2.0]))))
  (testing "constant column: cov is 0.0, corr is nil (undefined, guarded not thrown)"
    (is (= 0.0 (datajure.expr/cov [3.0 3.0 3.0] [1.0 2.0 3.0])))
    (is (nil? (datajure.expr/corr [3.0 3.0 3.0] [1.0 2.0 3.0]))))
  (testing "unequal lengths throw :unequal-column-lengths naming the op"
    (let [ed (try (datajure.expr/corr [1.0 2.0] [1.0 2.0 3.0]) nil
                  (catch clojure.lang.ExceptionInfo e (ex-data e)))]
      (is (= :unequal-column-lengths (:dt/error ed)))
      (is (= "corr" (:dt/op ed))))))

(deftest tstat-basic
  (testing "tstat = mean / (sd / sqrt n) with sample sd, skipping nils"
    (let [ds (ds/->dataset {:x [1.0 2.0 3.0 4.0 5.0]})
          t (first (vec (:t (core/dt ds :agg {:t #dt/e (tstat :x)}))))]
      ;; mean 3, sd sqrt(2.5), n 5 -> 3 * sqrt(5) / sqrt(2.5) = 3*sqrt(2)
      (is (< (Math/abs (- (* 3.0 (Math/sqrt 2.0)) t)) 1e-12)))
    (let [t (datajure.expr/tstat [1.0 nil 2.0 3.0])]
      ;; over [1 2 3]: mean 2, sd 1 -> 2*sqrt(3)
      (is (< (Math/abs (- (* 2.0 (Math/sqrt 3.0)) t)) 1e-12))))
  (testing "degenerate inputs -> nil"
    (is (nil? (datajure.expr/tstat [1.0])))            ; n < 2
    (is (nil? (datajure.expr/tstat [2.0 2.0 2.0])))))  ; zero sd

(deftest cov-corr-tstat-arity-and-data-form
  (testing "cov/corr wrong arity throws :wrong-arity at read time"
    (let [ed (try (read-string "#dt/e (corr :x)") nil
                  (catch clojure.lang.ExceptionInfo e (ex-data e)))]
      (is (= :wrong-arity (:dt/error ed)))
      (is (= 2 (:dt/expected ed))))
    (let [msg (try (read-string "#dt/e (cov :x :y :z)") nil
                   (catch clojure.lang.ExceptionInfo e (.getMessage e)))]
      (is (re-find #"takes exactly two arguments \(x column, y column\)" msg))))
  (testing "tstat is a 1-arg column aggregation"
    (let [ed (try (read-string "#dt/e (tstat :x :y)") nil
                  (catch clojure.lang.ExceptionInfo e (ex-data e)))]
      (is (= :wrong-arity (:dt/error ed)))
      (is (= 1 (:dt/expected ed)))))
  (testing "data-form spellings work"
    (let [ds (ds/->dataset {:x [1.0 2.0 3.0] :y [2.0 4.0 6.0]})
          result (core/dt ds :agg {:r [:corr :x :y]
                                   :cv [:cov :x :y]
                                   :t [:tstat :x]})]
      (is (< (Math/abs (- 1.0 (first (vec (:r result))))) 1e-12))
      (is (< (Math/abs (- 2.0 (first (vec (:cv result))))) 1e-12))
      (is (some? (first (vec (:t result))))))))

(deftest div0-basic
  (testing "div0 returns float division when denominator is non-zero"
    (let [ds (ds/->dataset {:a [10.0 6.0] :b [2.0 3.0]})
          result (core/dt ds :set {:r #dt/e (div0 :a :b)})]
      (is (= [5.0 2.0] (vec (:r result)))))))

(deftest div0-zero-denominator
  (testing "div0 returns nil when denominator is zero"
    (let [ds (ds/->dataset {:a [6.0] :b [0.0]})
          result (core/dt ds :set {:r #dt/e (div0 :a :b)})]
      (is (nil? (first (vec (:r result))))))))

(deftest div0-nil-denominator
  (testing "div0 returns nil when denominator is nil"
    (let [ds (ds/->dataset {:a [6.0] :b [nil]})
          result (core/dt ds :set {:r #dt/e (div0 :a :b)})]
      (is (nil? (first (vec (:r result))))))))

(deftest div0-nil-numerator
  (testing "div0 returns nil when numerator is nil"
    (let [ds (ds/->dataset {:a [nil] :b [2.0]})
          result (core/dt ds :set {:r #dt/e (div0 :a :b)})]
      (is (nil? (first (vec (:r result))))))))

(deftest div0-mixed
  (testing "div0 handles a mixed column correctly"
    (let [ds (ds/->dataset {:a [10.0 nil 6.0 0.0] :b [2.0 2.0 0.0 nil]})
          result (core/dt ds :set {:r #dt/e (div0 :a :b)})
          r (vec (:r result))]
      (is (= 5.0 (first r)))
      (is (nil? (nth r 1)))
      (is (nil? (nth r 2)))
      (is (nil? (nth r 3))))))

(deftest core-div0-scalar
  (testing "core/div0 is a callable scalar fn — nil on nil/zero denom, else double division"
    (is (= 0.5 (core/div0 1 2)))
    (is (= 2.5 (core/div0 10.0 4.0)))
    (is (nil? (core/div0 1 0)))
    (is (nil? (core/div0 1 0.0)))
    (is (nil? (core/div0 1 nil)))
    (is (nil? (core/div0 nil 2))))
  (testing "core/div0 throws on non-numeric input (guards data absence, not programmer errors)"
    (is (thrown? ClassCastException (core/div0 1 "x"))))
  (testing "core/div0 works in a plain-fn :set — the context where the #dt/e op isn't reachable"
    (let [ds (ds/->dataset {:x [10.0 20.0 30.0] :y [2.0 0.0 5.0]})
          r (vec ((core/dt ds :set {:r (fn [row] (core/div0 (:x row) (:y row)))}) :r))]
      (is (= [5.0 nil 6.0] r))))
  (testing "the #dt/e op and core/div0 agree (shared guard = single source of truth)"
    (let [ds (ds/->dataset {:x [10.0 20.0] :y [2.0 0.0]})]
      (is (= (vec ((core/dt ds :set {:r #dt/e (div0 :x :y)}) :r))
             (vec ((core/dt ds :set {:r (fn [row] (core/div0 (:x row) (:y row)))}) :r))))))
  (testing "#dt/e div0 with scalar operands returns a scalar, so it broadcasts in composed exprs"
    (let [ds (ds/->dataset {:x [1.0 2.0 3.0]})]
      (is (= [1.5 2.5 3.5] (vec ((core/dt ds :set {:z #dt/e (+ :x (div0 1 2))}) :z))))
      (is (= [0.5 0.5 0.5] (vec ((core/dt ds :set {:z #dt/e (div0 1 2)}) :z)))))))

(deftest div0-scalar-denominator
  (testing "div0 works with scalar (literal) denominator"
    (let [ds (ds/->dataset {:a [0.0 10.0 nil 30.0]})
          result (core/dt ds :set {:r #dt/e (div0 :a 2)})
          r (vec (:r result))]
      (is (= 0.0 (nth r 0)))
      (is (= 5.0 (nth r 1)))
      (is (nil? (nth r 2)))
      (is (= 15.0 (nth r 3)))))
  (testing "div0 returns nil for all rows when scalar denominator is zero"
    (let [ds (ds/->dataset {:a [10.0 20.0]})
          result (core/dt ds :set {:r #dt/e (div0 :a 0)})
          r (vec (:r result))]
      (is (nil? (nth r 0)))
      (is (nil? (nth r 1))))))

(deftest win-scan-basic
  (testing "win/scan +: cumulative sum equivalent"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [1.0 2.0 3.0 4.0]})
          result (core/dt ds :set {:cs #dt/e (win/scan + :x)})]
      (is (= [1.0 3.0 6.0 10.0] (vec (:cs result))))))

  (testing "win/scan *: cumulative product (wealth index)"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:r [1.1 1.2 1.3]})
          result (core/dt ds :set {:w #dt/e (win/scan * :r)})
          vals (vec (:w result))]
      (is (= 1.1 (first vals)))
      (is (< (Math/abs (- (* 1.1 1.2) (second vals))) 1e-9))
      (is (< (Math/abs (- (* 1.1 1.2 1.3) (nth vals 2))) 1e-9))))

  (testing "win/scan max: running maximum"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [30.0 10.0 50.0 20.0]})
          result (core/dt ds :set {:rm #dt/e (win/scan max :x)})]
      (is (= [30.0 30.0 50.0 50.0] (vec (:rm result))))))

  (testing "win/scan min: running minimum"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [30.0 10.0 50.0 20.0]})
          result (core/dt ds :set {:rm #dt/e (win/scan min :x)})]
      (is (= [30.0 10.0 10.0 10.0] (vec (:rm result))))))

  (testing "win/scan nil values: leading nils remain nil, mid-series skipped"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [nil 1.0 nil 3.0]})
          result (core/dt ds :set {:cs #dt/e (win/scan + :x)})
          vals (vec (:cs result))]
      (is (nil? (first vals)))
      (is (= 1.0 (second vals)))
      (is (= 1.0 (nth vals 2)))
      (is (= 4.0 (nth vals 3)))))

  (testing "win/scan per-partition with :by"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:grp ["A" "A" "B" "B"] :x [1.0 2.0 3.0 4.0]})
          result (core/dt ds :by [:grp] :set {:cs #dt/e (win/scan + :x)})
          rows (ds/mapseq-reader result)
          a-rows (filter #(= "A" (:grp %)) rows)
          b-rows (filter #(= "B" (:grp %)) rows)]
      (is (= 1.0 (:cs (first a-rows))))
      (is (= 3.0 (:cs (second a-rows))))
      (is (= 3.0 (:cs (first b-rows))))
      (is (= 7.0 (:cs (second b-rows))))))

  (testing "win/scan wealth index: (win/scan * (+ 1 :ret))"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:ret [0.1 0.2 -0.1]})
          result (core/dt ds :set {:w #dt/e (win/scan * (+ 1 :ret))})
          vals (vec (:w result))]
      (is (< (Math/abs (- 1.1 (first vals))) 1e-9))
      (is (< (Math/abs (- (* 1.1 1.2) (second vals))) 1e-9))
      (is (< (Math/abs (- (* 1.1 1.2 0.9) (nth vals 2))) 1e-9))))

  (testing "win/scan col-refs traversal for column validation"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [1.0 2.0]})]
      (is (thrown-with-msg? Exception #"Unknown column"
                            (core/dt ds :set {:cs #dt/e (win/scan + :zzz)})))))

  (testing "win/scan win-refs: detected as window function"
    (let [node #dt/e (win/scan + :x)]
      (is (contains? (datajure.expr/win-refs node) :win/scan))))

  (testing "win/scan runtime error on unknown op"
    (is (thrown? Exception
                 (datajure.window/win-scan :foo (tech.v3.datatype/->reader [1 2 3])))))

  (testing "win/scan :within-order interaction"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:x [3.0 1.0 2.0]})
          result (core/dt ds :within-order [(core/asc :x)] :set {:cs #dt/e (win/scan + :x)})]
      ;; walked sorted (1 2 3 -> 1 3 6), scattered to input order (2.7.0)
      (is (= [6.0 1.0 3.0] (vec (:cs result)))))))

(deftest win-each-prior-ast-parsing
  (testing "subtraction op -> :each-prior node with op :- "
    (let [node #dt/e (win/each-prior - :price)]
      (is (= :each-prior (:node/type node)))
      (is (= :- (:each-prior/op node)))
      (is (= :price (-> node :each-prior/arg :col/name)))))
  (testing "division op -> :div (matches sym->op)"
    (let [node #dt/e (win/each-prior / :price)]
      (is (= :div (:each-prior/op node)))))
  (testing "max op -> :max (keyword fallback for non-sym->op symbols)"
    (let [node #dt/e (win/each-prior max :val)]
      (is (= :max (:each-prior/op node)))))
  (testing "min op -> :min"
    (let [node #dt/e (win/each-prior min :val)]
      (is (= :min (:each-prior/op node)))))
  (testing "comparison op -> :>"
    (let [node #dt/e (win/each-prior > :val)]
      (is (= :> (:each-prior/op node))))))

(deftest win-each-prior-col-refs
  (testing "col-refs extracts the arg column"
    (is (= #{:price} (datajure.expr/col-refs #dt/e (win/each-prior - :price)))))
  (testing "win-refs contains :win/each-prior"
    (is (contains? (datajure.expr/win-refs #dt/e (win/each-prior - :price)) :win/each-prior)))
  (testing "col-refs works for composite arg"
    (is (= #{:a :b} (datajure.expr/col-refs #dt/e (win/each-prior + (+ :a :b)))))))

(deftest win-each-prior-basic
  (testing "subtraction: f(x[i], x[i-1]) = x[i] - x[i-1]"
    (core/reset-notes!)
    (let [data (ds/->dataset {:price [10.0 20.0 30.0]})
          result (core/dt data :within-order [(core/asc :price)]
                          :set {:d #dt/e (win/each-prior - :price)})
          vals (vec (:d result))]
      (is (nil? (nth vals 0)))
      (is (= 10.0 (nth vals 1)))
      (is (= 10.0 (nth vals 2)))))
  (testing "division: f(x[i], x[i-1]) = x[i] / x[i-1]"
    (core/reset-notes!)
    (let [data (ds/->dataset {:price [10.0 20.0 30.0]})
          result (core/dt data :within-order [(core/asc :price)]
                          :set {:r #dt/e (win/each-prior / :price)})
          vals (vec (:r result))]
      (is (nil? (nth vals 0)))
      (is (= 2.0 (nth vals 1)))
      (is (= 1.5 (nth vals 2)))))
  (testing "max: max(x[i], x[i-1])"
    (core/reset-notes!)
    (let [data (ds/->dataset {:price [30.0 10.0 50.0 20.0]})
          result (core/dt data :set {:m #dt/e (win/each-prior max :price)})
          vals (vec (:m result))]
      (is (nil? (nth vals 0)))
      (is (= 30.0 (nth vals 1)))
      (is (= 50.0 (nth vals 2)))
      (is (= 50.0 (nth vals 3)))))
  (testing "single-row dataset: only element is nil"
    (core/reset-notes!)
    (let [data (ds/->dataset {:x [99.0]})
          result (core/dt data :set {:d #dt/e (win/each-prior - :x)})]
      (is (nil? (nth (vec (:d result)) 0))))))

(deftest win-each-prior-nil-propagation
  (testing "nil in col propagates: cur-nil and prev-nil both give nil"
    (core/reset-notes!)
    (let [data (ds/->dataset {:x [10.0 nil 30.0 40.0]})
          result (core/dt data :set {:d #dt/e (win/each-prior - :x)})
          vals (vec (:d result))]
      (is (nil? (nth vals 0)))
      (is (nil? (nth vals 1)))
      (is (nil? (nth vals 2)))
      (is (= 10.0 (nth vals 3))))))

(deftest win-each-prior-by-partition
  (testing "first element of each partition is nil"
    (core/reset-notes!)
    (let [data (ds/->dataset {:grp [:A :A :A :B :B :B]
                              :x [10.0 20.0 30.0 100.0 150.0 200.0]})
          result (core/dt data
                          :by [:grp]
                          :within-order [(core/asc :x)]
                          :set {:d #dt/e (win/each-prior - :x)})
          a-rows (sort-by :x (filter #(= :A (:grp %)) (ds/mapseq-reader result)))
          b-rows (sort-by :x (filter #(= :B (:grp %)) (ds/mapseq-reader result)))]
      (is (nil? (:d (first a-rows))))
      (is (= 10.0 (:d (second a-rows))))
      (is (nil? (:d (first b-rows))))
      (is (= 50.0 (:d (second b-rows)))))))

(deftest xbar-ast-parsing
  (testing "numeric xbar: :xbar node with nil unit"
    (let [node #dt/e (xbar :price 10)]
      (is (= :xbar (:node/type node)))
      (is (= :price (-> node :xbar/col :col/name)))
      (is (= 10 (-> node :xbar/width :lit/value)))
      (is (nil? (:xbar/unit node)))))
  (testing "temporal xbar: :xbar node with unit keyword"
    (let [node #dt/e (xbar :t 5 :minutes)]
      (is (= :xbar (:node/type node)))
      (is (= :t (-> node :xbar/col :col/name)))
      (is (= 5 (-> node :xbar/width :lit/value)))
      (is (= :minutes (:xbar/unit node))))))

(deftest xbar-col-refs
  (testing "col-refs extracts column from xbar"
    (is (= #{:price} (datajure.expr/col-refs #dt/e (xbar :price 10)))))
  (testing "win-refs returns empty for xbar (not a window function)"
    (is (= #{} (datajure.expr/win-refs #dt/e (xbar :price 10)))))
  (testing "col-refs traverses xbar in composite expression"
    (is (= #{:price :vol} (datajure.expr/col-refs #dt/e (+ (xbar :price 10) :vol))))))

(deftest xbar-numeric-basic
  (testing "xbar in :set produces floored buckets"
    (core/reset-notes!)
    (let [data (ds/->dataset {:price [3 7 12 18 22 28 35 41]})
          result (core/dt data :set {:bucket #dt/e (xbar :price 10)})]
      (is (= [0 0 10 10 20 20 30 40] (vec (:bucket result))))))
  (testing "xbar width 5"
    (core/reset-notes!)
    (let [data (ds/->dataset {:x [1 4 5 9 10 14]})
          result (core/dt data :set {:b #dt/e (xbar :x 5)})]
      (is (= [0 0 5 5 10 10] (vec (:b result)))))))

(deftest xbar-numeric-in-by-agg
  (testing "xbar in :by groups rows into correct buckets, group key named after column"
    (core/reset-notes!)
    (let [data (ds/->dataset {:price [3 7 12 18 22 28 35 41]
                              :vol [1 2 3 4 5 6 7 8]})
          result (core/dt data :by [(core/xbar :price 10)] :agg {:n core/N :total #dt/e (sm :vol)})
          rows (sort-by :price (ds/mapseq-reader result))]
      (is (= 5 (ds/row-count result)))
      (is (contains? (set (ds/column-names result)) :price))
      (is (not (contains? (set (ds/column-names result)) :xbar-0)))
      (is (= {:price 0 :n 2 :total 3} (select-keys (nth rows 0) [:price :n :total])))
      (is (= {:price 10 :n 2 :total 7} (select-keys (nth rows 1) [:price :n :total])))
      (is (= {:price 20 :n 2 :total 11} (select-keys (nth rows 2) [:price :n :total])))
      (is (= {:price 30 :n 1 :total 7} (select-keys (nth rows 3) [:price :n :total])))
      (is (= {:price 40 :n 1 :total 8} (select-keys (nth rows 4) [:price :n :total]))))))

(deftest xbar-by-mixed-keyword-and-fn
  (testing ":by with xbar fn + keyword produces correct groups, xbar col named after column"
    (core/reset-notes!)
    (let [data (ds/->dataset {:sym ["A" "A" "A" "A" "B" "B" "B" "B"]
                              :price [3 7 12 18 2 8 15 21]
                              :vol [1 2 3 4 5 6 7 8]})
          result (core/dt data :by [(core/xbar :price 10) :sym] :agg {:n core/N})
          rows (ds/mapseq-reader result)]
      (is (= 5 (ds/row-count result)))
      (is (contains? (set (ds/column-names result)) :price))
      (is (not (contains? (set (ds/column-names result)) :xbar-0)))
      (is (= 2 (:n (first (filter #(and (= "A" (:sym %)) (= 0 (:price %))) rows)))))
      (is (= 2 (:n (first (filter #(and (= "A" (:sym %)) (= 10 (:price %))) rows)))))
      (is (= 2 (:n (first (filter #(and (= "B" (:sym %)) (= 0 (:price %))) rows)))))
      (is (= 1 (:n (first (filter #(and (= "B" (:sym %)) (= 10 (:price %))) rows)))))
      (is (= 1 (:n (first (filter #(and (= "B" (:sym %)) (= 20 (:price %))) rows))))))))

(deftest xbar-by-plain-fn-group-key
  (testing "plain fn in :by gets :fn-N fallback key, not :xbar-N"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:price [3 7 12 18] :vol [1 2 3 4]})
          result (core/dt ds
                          :by [(fn [row] (> (:price row) 10))]
                          :agg {:n core/N})]
      (is (contains? (set (ds/column-names result)) :fn-0))
      (is (not (contains? (set (ds/column-names result)) :xbar-0)))))
  (testing "plain fn with :datajure/col metadata uses that name as group key"
    (core/reset-notes!)
    (let [ds (ds/->dataset {:price [3 7 12 18] :vol [1 2 3 4]})
          big-fn (with-meta (fn [row] (> (:price row) 10)) {:datajure/col :big?})
          result (core/dt ds :by [big-fn] :agg {:n core/N})]
      (is (contains? (set (ds/column-names result)) :big?))
      (is (not (contains? (set (ds/column-names result)) :fn-0))))))

(deftest xbar-nil-handling
  (testing "nil value in #dt/e xbar produces nil bucket, not crash"
    (core/reset-notes!)
    (let [data (ds/->dataset {:price [10 nil 30]})
          result (core/dt data :set {:b #dt/e (xbar :price 10)})
          vals (vec (:b result))]
      (is (= 10 (nth vals 0)))
      (is (nil? (nth vals 1)))
      (is (= 30 (nth vals 2)))))
  (testing "nil value in standalone xbar fn produces nil, not crash"
    (let [f (core/xbar :price 10)]
      (is (nil? (f {:price nil})))
      (is (= 10 (f {:price 15}))))))

(deftest xbar-temporal-minutes
  (testing "xbar :minutes buckets LocalDateTime values correctly"
    (core/reset-notes!)
    (let [times [(java.time.LocalDateTime/of 2024 1 1 9 30 0)
                 (java.time.LocalDateTime/of 2024 1 1 9 33 0)
                 (java.time.LocalDateTime/of 2024 1 1 9 37 0)
                 (java.time.LocalDateTime/of 2024 1 1 9 41 0)
                 (java.time.LocalDateTime/of 2024 1 1 9 46 0)]
          data (ds/->dataset {:t times :vol [10 20 30 40 50]})
          result (core/dt data :set {:b #dt/e (xbar :t 5 :minutes)})
          buckets (vec (:b result))]
      ;; 9:30 and 9:33 fall in the same 5-minute bucket
      (is (= (nth buckets 0) (nth buckets 1)))
      ;; 9:37, 9:41, 9:46 are each in different buckets
      (is (not= (nth buckets 1) (nth buckets 2)))
      (is (not= (nth buckets 2) (nth buckets 3)))
      (is (not= (nth buckets 3) (nth buckets 4)))
      ;; all buckets are multiples of 5
      (is (every? #(zero? (mod % 5)) buckets)))))

(deftest xbar-temporal-in-by
  (testing "xbar :minutes in :by groups trades into correct bars"
    (core/reset-notes!)
    (let [times [(java.time.LocalDateTime/of 2024 1 1 9 30 0)
                 (java.time.LocalDateTime/of 2024 1 1 9 33 0)
                 (java.time.LocalDateTime/of 2024 1 1 9 37 0)
                 (java.time.LocalDateTime/of 2024 1 1 9 41 0)
                 (java.time.LocalDateTime/of 2024 1 1 9 46 0)]
          data (ds/->dataset {:t times :vol [10 20 30 40 50]})
          result (core/dt data :by [(core/xbar :t 5 :minutes)] :agg {:n core/N :total #dt/e (sm :vol)})]
      ;; 9:30+9:33 → 1 bar, 9:37, 9:41, 9:46 → 3 separate bars = 4 total
      (is (= 4 (ds/row-count result)))
      ;; bar with 2 rows has vol sum 30
      (let [bar-of-2 (first (filter #(= 2 (:n %)) (ds/mapseq-reader result)))]
        (is (some? bar-of-2))
        (is (= 30 (:total bar-of-2)))))))

(deftest xbar-unknown-unit-error
  (testing "unknown temporal unit throws :xbar-unknown-unit"
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Unknown xbar temporal unit"
                          (core/xbar :t 5 :fortnights)))))

(deftest xbar-standalone-fn
  (testing "standalone numeric xbar returns correct bucket"
    (let [f (core/xbar :price 10)]
      (is (= 0 (f {:price 3})))
      (is (= 0 (f {:price 9})))
      (is (= 10 (f {:price 10})))
      (is (= 10 (f {:price 17})))
      (is (= 30 (f {:price 35})))))
  (testing "standalone xbar returns nil for nil value"
    (let [f (core/xbar :price 10)]
      (is (nil? (f {:price nil})))))
  (testing "standalone xbar composes in :by with keyword"
    (core/reset-notes!)
    (let [data (ds/->dataset {:price [5 8 25] :sym ["A" "A" "B"]})
          result (core/dt data :by [(core/xbar :price 10) :sym] :agg {:n core/N})]
      (is (= 2 (ds/row-count result))))))

(deftest cut-ast-parsing
  (testing "cut node has correct type, col, and n"
    (let [node #dt/e (cut :mass 4)]
      (is (= :cut (:node/type node)))
      (is (= :mass (-> node :cut/col :col/name)))
      (is (= 4 (-> node :cut/n :lit/value)))))
  (testing "cut with n=1"
    (let [node #dt/e (cut :x 1)]
      (is (= 1 (-> node :cut/n :lit/value))))))

(deftest cut-col-refs
  (testing "col-refs extracts column from cut"
    (is (= #{:mass} (datajure.expr/col-refs #dt/e (cut :mass 4)))))
  (testing "win-refs returns empty for cut"
    (is (= #{} (datajure.expr/win-refs #dt/e (cut :mass 4)))))
  (testing "col-refs traverses cut in composite expression"
    (is (= #{:mass :ret} (datajure.expr/col-refs #dt/e (+ (cut :mass 4) :ret))))))

(deftest cut-basic
  (testing "cut produces bins 1..n for uniform data"
    (core/reset-notes!)
    (let [data (ds/->dataset {:x [1 2 3 4 5 6 7 8 9 10]})
          result (core/dt data :set {:q #dt/e (cut :x 4)})
          qs (vec (:q result))]
      (is (every? #(<= 1 % 4) qs))
      (is (some #(= 1 %) qs))
      (is (some #(= 4 %) qs))))
  (testing "cut with n=1 assigns everything to bin 1"
    (core/reset-notes!)
    (let [data (ds/->dataset {:x [10 20 30 40]})
          result (core/dt data :set {:q #dt/e (cut :x 1)})]
      (is (= [1 1 1 1] (vec (:q result))))))
  (testing "cut with n=2 splits at median"
    (core/reset-notes!)
    (let [data (ds/->dataset {:x [10 20 30 40 50 60 70 80]})
          result (core/dt data :set {:q #dt/e (cut :x 2)})
          qs (vec (:q result))]
      (is (= 4 (count (filter #(= 1 %) qs))))
      (is (= 4 (count (filter #(= 2 %) qs)))))))

(deftest cut-nil-handling
  (testing "nil values produce nil bins"
    (core/reset-notes!)
    (let [data (ds/->dataset {:x [10 nil 30 nil 50]})
          result (core/dt data :set {:q #dt/e (cut :x 2)})
          qs (vec (:q result))]
      (is (nil? (nth qs 1)))
      (is (nil? (nth qs 3)))
      (is (some? (nth qs 0)))
      (is (some? (nth qs 2)))
      (is (some? (nth qs 4))))))

(deftest cut-column-validation
  (testing "unknown column in cut throws :unknown-column"
    (let [data (ds/->dataset {:x [1 2 3]})]
      (is (thrown? clojure.lang.ExceptionInfo
                   (core/dt data :set {:q #dt/e (cut :zzz 4)}))))))

(deftest cut-standalone-returns-by-marker
  (testing "standalone cut returns a :by grouping marker (one name, two contexts — like xbar)"
    (let [m (core/cut :mass 4)]
      (is (= :cut (:dt/selector m)))
      (is (= :mass (:dt/col m)))
      (is (= 4 (:dt/n m)))
      (is (= :mass-q4 (:datajure/col m))))))

(deftest cut-in-where
  (testing "cut in :where filters to bottom quartile"
    (core/reset-notes!)
    (let [data (ds/->dataset {:x [10 20 30 40 50 60 70 80]})
          result (core/dt data :where #dt/e (= (cut :x 4) 1))]
      (is (= 2 (ds/row-count result)))
      (is (every? #(<= % 20) (vec (:x result)))))))

(deftest cut-from-ast-parsing
  (testing ":cut/from node is a predicate expression, not a column ref"
    (let [node #dt/e (cut :mass 5 :from (= :exchcd 1))]
      (is (= :cut (:node/type node)))
      (is (= :mass (-> node :cut/col :col/name)))
      (is (= 5 (-> node :cut/n :lit/value)))
      (is (= :op (-> node :cut/from :node/type)))
      (is (= := (-> node :cut/from :op/name)))))
  (testing ":from with a simple column keyword produces a :col predicate"
    (let [node #dt/e (cut :mass 5 :from :nyse?)]
      (is (= :col (-> node :cut/from :node/type)))
      (is (= :nyse? (-> node :cut/from :col/name)))))
  (testing "no :from leaves :cut/from nil"
    (let [node #dt/e (cut :mass 5)]
      (is (nil? (:cut/from node))))))

(deftest cut-from-col-refs
  (testing "col-refs includes cols from :from predicate expression"
    (is (= #{:mass :exchcd}
           (datajure.expr/col-refs #dt/e (cut :mass 5 :from (= :exchcd 1))))))
  (testing "col-refs with :from as column keyword includes both cols"
    (is (= #{:mass :nyse?}
           (datajure.expr/col-refs #dt/e (cut :mass 5 :from :nyse?)))))
  (testing "col-refs without :from only includes :col"
    (is (= #{:mass} (datajure.expr/col-refs #dt/e (cut :mass 5))))))

(deftest cut-from-basic
  (testing "NYSE-style: predicate selects reference population for breakpoints"
    (core/reset-notes!)
    ;; exchcd=1 rows: indices 0,1,3 -> mktcap [5 15 35] -> 50th percentile breakpoint = 15
    ;; all mktcap [5 15 25 35 45] split by break at 15 -> bins [1 1 2 2 2]
    (let [data (ds/->dataset {:mktcap [5 15 25 35 45]
                              :exchcd [1 1 2 1 2]})
          result (core/dt data :set {:q #dt/e (cut :mktcap 2 :from (= :exchcd 1))})
          qs (vec (:q result))]
      (is (= [1 1 2 2 2] qs))))
  (testing "boolean column as :from selector (pre-computed flag)"
    (core/reset-notes!)
    ;; nyse? true rows: indices 0,1,3 -> mktcap [5 15 35] -> 50th percentile = 15
    ;; all mktcap [5 15 25 35 45] split by break at 15 -> bins [1 1 2 2 2]
    (let [data (ds/->dataset {:mktcap [5 15 25 35 45]
                              :nyse? [true true false true false]})
          result (core/dt data :set {:q #dt/e (cut :mktcap 2 :from :nyse?)})
          qs (vec (:q result))]
      (is (= [1 1 2 2 2] qs))))
  (testing "without :from is identical to :from with the same column"
    (core/reset-notes!)
    (let [data (ds/->dataset {:x [10 20 30 40 50 60 70 80]})
          r-without (core/dt data :set {:q #dt/e (cut :x 2)})
          r-with (core/dt data :set {:q #dt/e (cut :x 2 :from (>= :x 0))})]
      (is (= (vec (:q r-without)) (vec (:q r-with)))))))

(deftest cut-from-nil-handling
  (testing "false predicate rows excluded from breakpoint population"
    (core/reset-notes!)
    ;; exchcd=1 rows: mktcap [10 30 50] -> median breakpoint = 30
    ;; all mktcap [5 10 25 30 50 60 99] split by break at 30 -> [1 1 1 1 2 2 2]
    (let [data (ds/->dataset {:mktcap [5 10 25 30 50 60 99]
                              :exchcd [2 1 2 1 1 2 2]})
          result (core/dt data :set {:q #dt/e (cut :mktcap 2 :from (= :exchcd 1))})
          qs (vec (:q result))]
      (is (= [1 1 1 1 2 2 2] qs))))
  (testing "nils in :col still produce nil bins with :from predicate"
    (core/reset-notes!)
    (let [data (ds/->dataset {:mktcap [10 nil 30 nil 50]
                              :exchcd [1 1 1 1 1]})
          result (core/dt data :set {:q #dt/e (cut :mktcap 2 :from (= :exchcd 1))})
          qs (vec (:q result))]
      (is (nil? (nth qs 1)))
      (is (nil? (nth qs 3)))
      (is (some? (nth qs 0)))
      (is (some? (nth qs 2)))
      (is (some? (nth qs 4))))))

(deftest cut-from-column-validation
  (testing "unknown column in :from predicate throws :unknown-column"
    (let [data (ds/->dataset {:x [1 2 3]})]
      (is (thrown? clojure.lang.ExceptionInfo
                   (core/dt data :set {:q #dt/e (cut :x 4 :from (= :zzz 1))}))))))

(deftest cut-by-basic
  (testing "cut-in-:by in :by produces equal-count bins with column-named result"
    (core/reset-notes!)
    (let [data (ds/->dataset {:species [:A :A :A :B :B :B :C :C :C :D :D :D]
                              :mass [3000 4000 5000 3500 4500 5500 3200 4200 5200 3800 4800 5800]})
          result (core/dt data :by [(core/cut :mass 4)] :agg {:n core/N})]
      (is (= 4 (ds/row-count result)))
      (is (contains? (set (ds/column-names result)) :mass-q4))
      ;; 12 rows / 4 bins = 3 per bin
      (is (every? #(= 3 %) (vec (:n result))))))
  (testing "cut-in-:by is equivalent to #dt/e (cut :col n) on the same column"
    (core/reset-notes!)
    (let [data (ds/->dataset {:mass [3000 4000 5000 3500 4500 5500 3200 4200 5200 3800 4800 5800]})
          via-cut (-> (core/dt data :set {:q #dt/e (cut :mass 4)})
                      (core/dt :by [:q] :agg {:n core/N}))
          via-by-marker (core/dt data :by [(core/cut :mass 4)] :agg {:n core/N})]
      (is (= (vec (:n via-cut)) (vec (:n via-by-marker)))))))

(deftest cut-by-combined-with-keyword
  ;; Phase 62: cut marker + exact key produces PER-PARTITION breakpoints (the
  ;; canonical CRSP pattern). Prior to phase 62 this used global breakpoints
  ;; and silently mis-binned cross-sectional sorts.
  (testing "cut-in-:by + exact key computes breakpoints per exact-key partition"
    (core/reset-notes!)
    ;; Each species has mass [low mid high] with different scales. Per-species
    ;; median bucketing with left-inclusive comparison must give
    ;; 2 rows in q=1 and 1 row in q=2 for EVERY species.
    (let [data (ds/->dataset {:species [:A :A :A :B :B :B :C :C :C :D :D :D]
                              :mass [3000 4000 5000 3500 4500 5500
                                     3200 4200 5200 3800 4800 5800]})
          result (core/dt data :by [:species (core/cut :mass 2)]
                          :agg {:n core/N})
          by-species (group-by :species (ds/mapseq-reader result))]
      (is (= #{:species :mass-q2 :n} (set (ds/column-names result))))
      (is (= #{:A :B :C :D} (set (keys by-species))))
      (doseq [sp [:A :B :C :D]]
        (let [rows (by-species sp)
              q->n (into {} (map (juxt :mass-q2 :n) rows))]
          (is (= 2 (q->n 1)) (str "species " sp " should have 2 rows in q=1 under per-group semantics"))
          (is (= 1 (q->n 2)) (str "species " sp " should have 1 row in q=2 under per-group semantics"))))))
  (testing "regression: cut marker alone (no exact keys) still uses GLOBAL breakpoints"
    (core/reset-notes!)
    (let [data (ds/->dataset {:mktcap (range 1 21)})
          result (core/dt data :by [(core/cut :mktcap 5)] :agg {:n core/N})]
      (is (every? #(= 4 %) (vec (:n result))) "20 rows / 5 bins = 4 each (unchanged)"))))

(deftest cut-by-per-group-breakpoints
  ;; Separate test for clarity: demonstrates the silent-wrong-answer bug that
  ;; phase 62 fixed. Under the old global semantics, the 8 rows split 4-4
  ;; along the global median (~75), so date=1 rows all fell into q=1 and
  ;; date=2 rows all fell into q=2. Under phase 62 per-partition semantics,
  ;; each date independently splits at its own median.
  (testing "per-date median bucketing — the minimal canonical case"
    (core/reset-notes!)
    (let [data (ds/->dataset
                {:date [1 1 1 1 2 2 2 2]
                 :mktcap [10.0 30.0 15.0 40.0 100.0 300.0 150.0 400.0]})
          result (core/dt data :by [:date (core/cut :mktcap 2)]
                          :agg {:n core/N})
          rows (->> (ds/mapseq-reader result)
                    (sort-by (juxt :date :mktcap-q2)))]
      ;; Expected under per-group: each date has two bins, each with 2 rows.
      ;; Under old global semantics: date 1 was all q=1 (4 rows), date 2 was all q=2 (4 rows).
      (is (= [{:date 1 :mktcap-q2 1 :n 2}
              {:date 1 :mktcap-q2 2 :n 2}
              {:date 2 :mktcap-q2 1 :n 2}
              {:date 2 :mktcap-q2 2 :n 2}]
             (mapv #(select-keys % [:date :mktcap-q2 :n]) rows)))))
  (testing "cut-in-:by + exact key also works in :by + :set (window mode)"
    (core/reset-notes!)
    (let [data (ds/->dataset
                {:date [1 1 1 1 2 2 2 2]
                 :mktcap [10.0 30.0 15.0 40.0 100.0 300.0 150.0 400.0]})
          result (core/dt data :by [:date (core/cut :mktcap 2)]
                          :set {:bucket-mean #dt/e (mn :mktcap)})]
      ;; Window mode: all 8 rows preserved; per-date q=1 rows share a
      ;; bucket-mean, and likewise for q=2.
      (is (= 8 (ds/row-count result)))
      (let [by-date (group-by :date (ds/mapseq-reader result))]
        ;; date=1: q=1 rows are mktcap ∈ {10, 15} → mean 12.5;
        ;;        q=2 rows are mktcap ∈ {30, 40} → mean 35
        (let [d1-q1 (filter #(= 1 (:mktcap-q2 %)) (by-date 1))
              d1-q2 (filter #(= 2 (:mktcap-q2 %)) (by-date 1))]
          (is (every? #(= 12.5 (:bucket-mean %)) d1-q1))
          (is (every? #(= 35.0 (:bucket-mean %)) d1-q2)))
        ;; date=2: q=1 → {100, 150} mean 125; q=2 → {300, 400} mean 350
        (let [d2-q1 (filter #(= 1 (:mktcap-q2 %)) (by-date 2))
              d2-q2 (filter #(= 2 (:mktcap-q2 %)) (by-date 2))]
          (is (every? #(= 125.0 (:bucket-mean %)) d2-q1))
          (is (every? #(= 350.0 (:bucket-mean %)) d2-q2)))))))

(deftest cut-by-nil-handling
  (testing "nil values get their own group (nil key), non-nil values bin normally"
    (core/reset-notes!)
    (let [data (ds/->dataset {:mass [100 200 nil 400 nil 600 700]})
          result (core/dt data :by [(core/cut :mass 3)] :agg {:n core/N})
          rows (ds/mapseq-reader result)
          nil-row (first (filter #(nil? (:mass-q3 %)) rows))]
      ;; 2 nil values form their own group
      (is (= 2 (:n nil-row)))
      ;; 5 non-nil values split into 3 bins
      (is (= 5 (reduce + (map :n (remove #(nil? (:mass-q3 %)) rows))))))))

(deftest cut-by-unknown-column-error
  (testing "cut-in-:by with non-existent column throws :unknown-column at dispatch time"
    (core/reset-notes!)
    (let [data (ds/->dataset {:mass [1 2 3 4]})
          e (try (core/dt data :by [(core/cut :flarg 2)] :agg {:n core/N}) nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (some? e))
      (is (= :unknown-column (:dt/error (ex-data e))))
      (is (= #{:flarg} (:dt/columns (ex-data e)))))))

(deftest cut-by-invalid-arguments
  (testing "cut-in-:by with non-positive n throws :cut-invalid-n at call time"
    (let [e (try (core/cut :mass 0) nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (= :cut-invalid-n (:dt/error (ex-data e))))))
  (testing "cut-in-:by with non-integer n throws :cut-invalid-n"
    (let [e (try (core/cut :mass 2.5) nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (= :cut-invalid-n (:dt/error (ex-data e))))))
  (testing "cut-in-:by with non-keyword column throws :cut-invalid-col"
    (let [e (try (core/cut "mass" 5) nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (= :cut-invalid-col (:dt/error (ex-data e)))))))

(deftest cut-by-default-result-column-name
  (testing "default result column name is <col>-q<n>"
    (core/reset-notes!)
    (let [data (ds/->dataset {:score [10 20 30 40 50]})
          result (core/dt data :by [(core/cut :score 5)] :agg {:n core/N})]
      (is (contains? (set (ds/column-names result)) :score-q5))))
  (testing "quintile bins of :mktcap produce :mktcap-q5"
    (core/reset-notes!)
    (let [data (ds/->dataset {:mktcap (range 1 21)})
          result (core/dt data :by [(core/cut :mktcap 5)] :agg {:n core/N})]
      (is (contains? (set (ds/column-names result)) :mktcap-q5))
      ;; 20 rows / 5 bins = 4 per bin
      (is (every? #(= 4 %) (vec (:n result)))))))

(deftest cut-by-from-basic
  (testing "cut-in-:by :from with predicate expression selects reference population"
    (core/reset-notes!)
    ;; exchcd=1 rows: mktcap [5 15 35] -> 50th-percentile breakpoint = 15.0
    ;; Bin assignment uses <=: values <= breakpoint go to lower bin.
    ;; So: 5<=15 → bin1, 15<=15 → bin1, 25>15 → bin2, 35>15 → bin2, 45>15 → bin2
    ;; Result: bin1=2 rows (mktcap 5,15), bin2=3 rows (mktcap 25,35,45)
    ;; This is consistent with cut-bucket (binarySearch exact match → lower bin).
    (let [data (ds/->dataset {:mktcap [5 15 25 35 45]
                              :exchcd [1 1 2 1 2]})
          result (core/dt data :by [(core/cut :mktcap 2 :from #dt/e (= :exchcd 1))]
                          :agg {:n core/N})
          rows (sort-by :mktcap-q2 (ds/mapseq-reader result))]
      (is (= [2 3] (mapv :n rows)))))
  (testing "cut-in-:by :from with boolean column keyword"
    (core/reset-notes!)
    ;; nyse?=true rows: mktcap [5 15 35] -> same breakpoint and bins as above
    (let [data (ds/->dataset {:mktcap [5 15 25 35 45]
                              :nyse? [true true false true false]})
          result (core/dt data :by [(core/cut :mktcap 2 :from :nyse?)]
                          :agg {:n core/N})
          rows (sort-by :mktcap-q2 (ds/mapseq-reader result))]
      (is (= [2 3] (mapv :n rows))))))

(deftest cut-by-from-nil-handling
  (testing "nils in col stay nil-keyed even with :from predicate"
    (core/reset-notes!)
    ;; exchcd=1 for all rows; non-nil mktcap = [10 30 50] -> breakpoint = 30
    ;; bins: 10->1, nil->nil, 30->2, nil->nil, 50->2
    ;; groups: nil->2, bin1->1, bin2->2
    (let [data (ds/->dataset {:mktcap [10 nil 30 nil 50]
                              :exchcd [1 1 1 1 1]})
          result (core/dt data :by [(core/cut :mktcap 2 :from #dt/e (= :exchcd 1))]
                          :agg {:n core/N})
          rows (ds/mapseq-reader result)
          nil-row (first (filter #(nil? (:mktcap-q2 %)) rows))]
      (is (= 2 (:n nil-row))))))

(deftest cut-by-from-with-exact-key
  ;; Phase 62: the canonical Fama-French case. Per-date NYSE breakpoints
  ;; applied to all stocks (NYSE + AMEX + NASDAQ). The `:from` mask is
  ;; applied WITHIN each exact-key partition, so each date's NYSE
  ;; subpopulation drives that date's breakpoints.
  (testing "per-date NYSE-style breakpoints via :from + exact key"
    (core/reset-notes!)
    ;; Two dates. Per date:
    ;;   date=1 NYSE (exchcd=1): mktcap [10 30] → median breakpoint = 20
    ;;   date=2 NYSE:             mktcap [100 300] → median breakpoint = 200
    ;; AMEX stocks (exchcd=2) on each date bin against THAT date's NYSE
    ;; breakpoint. Under the old pooled-from semantics the breakpoints would
    ;; have been shared across dates.
    (let [data (ds/->dataset
                {:date [1 1 1 1 2 2 2 2]
                 :exchcd [1 1 2 2 1 1 2 2]
                 :mktcap [10.0 30.0 15.0 40.0 100.0 300.0 150.0 400.0]})
          result (core/dt data
                          :by [:date (core/cut :mktcap 2 :from #dt/e (= :exchcd 1))]
                          :agg {:n core/N})
          by-date (group-by :date (ds/mapseq-reader result))]
      ;; Per-date expected split with NYSE-based breakpoints (bp_date1=20, bp_date2=200):
      ;;   date=1: 10(NYSE)≤20 q1, 15(AMEX)≤20 q1  → q1 n=2; 30(NYSE)>20 q2, 40(AMEX)>20 q2 → q2 n=2
      ;;   date=2: 100(NYSE)≤200 q1, 150(AMEX)≤200 q1 → q1 n=2; 300(NYSE)>200 q2, 400(AMEX)>200 q2 → q2 n=2
      (doseq [d [1 2]]
        (let [q->n (into {} (map (juxt :mktcap-q2 :n) (by-date d)))]
          (is (= 2 (q->n 1)) (str "date " d " q=1 should have 2 rows"))
          (is (= 2 (q->n 2)) (str "date " d " q=2 should have 2 rows")))))))

(deftest qnt-agg-type7
  ;; §2.1: type-7 p-quantile aggregator, fraction p, floor-free min-n.
  (let [d (ds/->dataset {:g [:a :a :a :b :b] :x [1.0 2.0 3.0 10.0 20.0]})]
    (testing "(qnt :x p) per group, R type-7 (group :a [1 2 3] p20 = 1.4)"
      (let [r (group-by :g (ds/mapseq-reader
                            (core/dt d :by [:g]
                                     :agg {:q20 #dt/e (qnt :x 0.2)
                                           :med #dt/e (qnt :x 0.5)})))]
        (is (== 1.4 (:q20 (first (r :a)))))
        (is (== 2.0 (:med (first (r :a)))))
        (is (== 12.0 (:q20 (first (r :b)))))))
    (testing "qnt at p=0.5 agrees with md and core/median (all type-7)"
      (let [r (first (ds/mapseq-reader (core/dt d :agg {:a #dt/e (qnt :x 0.5)
                                                        :b #dt/e (md :x)})))]
        (is (== (:a r) (:b r) (core/median [1.0 2.0 3.0 10.0 20.0]) 3.0))))
    (testing "(qnt :x p min-n) returns nil below the finite-count floor"
      (is (every? nil? ((core/dt d :by [:g] :agg {:q #dt/e (qnt :x 0.2 11)}) :q))))))

(deftest qnt-vector-form-and-guard
  ;; lever 2: a vector of probabilities sorts the group once and returns a vector.
  (let [d (ds/->dataset {:g [:a :a :a :b :b] :x [1.0 2.0 3.0 10.0 20.0]})]
    (testing "(qnt :x [..]) returns one column of [q20 med q80] vectors per group"
      (let [r (group-by :g (ds/mapseq-reader
                            (core/dt d :by [:g] :agg {:bands #dt/e (qnt :x [0.2 0.5 0.8])})))]
        (is (= [1.4 2.0 2.6] (:bands (first (r :a)))))
        (is (= [12.0 15.0 18.0] (:bands (first (r :b)))))))
    (testing "the vector form equals the three separate aggs"
      (let [sep (first (ds/mapseq-reader (core/dt d :agg {:a #dt/e (qnt :x 0.2)
                                                          :b #dt/e (qnt :x 0.5)
                                                          :c #dt/e (qnt :x 0.8)})))
            vecd (first (ds/mapseq-reader (core/dt d :agg {:v #dt/e (qnt :x [0.2 0.5 0.8])})))]
        (is (= [(:a sep) (:b sep) (:c sep)] (:v vecd)))))
    (testing "data-form vector form equals the #dt/e vector form"
      (is (= (vec ((core/dt d :by [:g] :agg {:bands #dt/e (qnt :x [0.2 0.5 0.8])}) :bands))
             (vec ((core/dt d :by [:g] :agg {:bands [:qnt :x [0.2 0.5 0.8]]}) :bands)))))))

(deftest qnt-on-temporal-column-errors
  ;; qnt/md on a date column → structured :quantile-non-numeric (not ClassCastException)
  (let [d (ds/->dataset {:g [:a :a] :date [(java.time.LocalDate/of 2020 1 1)
                                           (java.time.LocalDate/of 2020 6 1)]})]
    (is (= :quantile-non-numeric
           (-> (try (core/dt d :by [:g] :agg {:q #dt/e (qnt :date 0.5)}) nil
                    (catch clojure.lang.ExceptionInfo e e))
               ex-data :dt/error)))))

(deftest agg-set-data-form
  ;; §2.8: :agg/:set accept the runtime data-form vector (like :where), so a
  ;; column list can be turned into aggregations programmatically.
  (let [d (ds/->dataset {:g [:a :a :b] :x [1.0 2.0 10.0] :y [4.0 6.0 8.0]})]
    (testing ":agg data-form [:qnt :x p] == the #dt/e form"
      (let [df (core/dt d :by [:g] :agg {:q [:qnt :x 0.5]})
            ex (core/dt d :by [:g] :agg {:q #dt/e (qnt :x 0.5)})]
        (is (= (vec (df :q)) (vec (ex :q))))))
    (testing "programmatic generation over a column list"
      (let [cols [:x :y]
            aggs (into {} (map (fn [c] [(keyword (str (name c) "_med")) [:qnt c 0.5]]) cols))
            r (first (ds/mapseq-reader (core/dt d :agg aggs)))]
        (is (== 2.0 (:x_med r)))
        (is (== 6.0 (:y_med r)))))
    (testing ":set data-form is element-wise (like :where)"
      (is (= [1.0 4.0 100.0] (vec ((core/dt d :set {:x2 [:* :x :x]}) :x2)))))
    (testing "aggregators compose in a :where data-form (parity with #dt/e)"
      ;; rows above the column mean — inexpressible in the pre-2.7.0 data-form
      (is (= [10.0]
             (vec ((core/dt d :where [:> :x [:mn :x]]) :x)))))))

(deftest cleaner-and-asinh-ops
  ;; §2.9 + §2.2: element-wise non-finite cleaners + stable asinh in #dt/e.
  (let [d (ds/->dataset {:x [-2.0 0.0 5.0] :y [1.0 ##Inf nil]})]
    (testing "na2zero: non-finite (Inf/nil) -> 0.0, finite kept"
      (is (= [1.0 0.0 0.0] (vec ((core/dt d :set {:r #dt/e (na2zero :y)}) :r)))))
    (testing "neg2na: negative -> nil; 0 and positive kept"
      (is (= [nil 0.0 5.0] (vec ((core/dt d :set {:r #dt/e (neg2na :x)}) :r)))))
    (testing "nonfin2na: non-finite -> nil, finite kept"
      (is (= [1.0 nil nil] (vec ((core/dt d :set {:r #dt/e (nonfin2na :y)}) :r)))))
    (testing "asinh: stable, odd-symmetric; matches the scalar primitive"
      (let [r (vec ((core/dt d :set {:r #dt/e (asinh :x)}) :r))]
        (is (== (math/asinh -2.0) (nth r 0)))
        (is (== 0.0 (nth r 1)))
        (is (== (math/asinh 5.0) (nth r 2)))))
    (testing "available as :where/:set/:agg data-forms (element-wise)"
      (is (= [1.0 0.0 0.0] (vec ((core/dt d :set {:r [:na2zero :y]}) :r))))
      ;; composed: nonfin2na then arithmetic
      (is (= [2.0 nil nil] (vec ((core/dt d :set {:r [:* [:nonfin2na :y] 2]}) :r)))))))

(deftest date-part-ops
  ;; calendar date-parts: element-wise long extraction from date columns,
  ;; nil for missing dates (long-temporal-field alone leaks the packed sentinel).
  (let [d (ds/->dataset {:date [(java.time.LocalDate/parse "2020-01-31")
                                (java.time.LocalDate/parse "2020-04-30")
                                nil
                                (java.time.LocalDate/parse "2021-12-15")]
                         :ret [0.01 0.02 0.03 -0.01]})]
    (testing "year/month/day extract calendar fields; missing date -> nil"
      (is (= [2020 2020 nil 2021] (vec ((core/dt d :set {:r #dt/e (year :date)}) :r))))
      (is (= [1 4 nil 12] (vec ((core/dt d :set {:r #dt/e (month :date)}) :r))))
      (is (= [31 30 nil 15] (vec ((core/dt d :set {:r #dt/e (day :date)}) :r)))))
    (testing "dow is ISO/java.time: 1=Monday..7=Sunday"
      ;; 2020-01-31 Friday, 2020-04-30 Thursday, 2021-12-15 Wednesday
      (is (= [5 4 nil 3] (vec ((core/dt d :set {:r #dt/e (dow :date)}) :r)))))
    (testing "quarter derives 1..4 from the month"
      (is (= [1 2 nil 4] (vec ((core/dt d :set {:r #dt/e (quarter :date)}) :r)))))
    (testing ":set materialises the parts as a typed column with missing"
      (is (= :int64 (:datatype (meta ((core/dt d :set {:r #dt/e (year :date)}) :r))))))
    (testing "compose inline in :where; a missing date compares false"
      (is (= [0.02] (vec ((core/dt d :where #dt/e (and (>= (year :date) 2020)
                                                       (= (month :date) 4))) :ret)))))
    (testing "calendar grouping: derive with :set, group :by (missing -> nil group)"
      (let [r (-> d
                  (core/dt :set {:m #dt/e (month :date)})
                  (core/dt :by [:m] :agg {:n core/N}))]
        (is (= {1 1, 4 1, 12 1, nil 1}
               (into {} (map (juxt :m :n)) (ds/mapseq-reader r))))))
    (testing "data-form spellings + the day-of-week long alias"
      (is (= [2020 2020 nil 2021] (vec ((core/dt d :set {:r [:year :date]}) :r))))
      (is (= [5 4 nil 3] (vec ((core/dt d :set {:r [:day-of-week :date]}) :r)))))
    (testing "read-time arity error"
      (let [ed (try (read-string "#dt/e (month :date :x)") nil
                    (catch clojure.lang.ExceptionInfo e (ex-data e)))]
        (is (= :wrong-arity (:dt/error ed)))))))

(deftest nil-safe-ordering-comparisons
  ;; ordering comparisons over :object readers from nil-producing element-wise
  ;; ops (date-parts, cleaners): a nil element compares false instead of the
  ;; dfn ordering predicates' NPE. Equality (dfn/eq) was already nil-tolerant.
  (let [d (ds/->dataset {:x [1.0 ##Inf 2.0]})]
    (testing "inline ordering comparison over a cleaner result"
      (is (= [1.0 2.0] (vec ((core/dt d :where #dt/e (>= (nonfin2na :x) 1.0)) :x)))))
    (testing "between? over an object reader"
      (is (= [1.0] (vec ((core/dt d :where #dt/e (between? (nonfin2na :x) 0.5 1.5)) :x)))))))

(deftest expr-in-by-rejected
  ;; an AST map in :by would otherwise fall into by->group-fn's fn branch, where
  ;; (ast-map row) is a lookup miss -> every row keys nil -> ONE silent group.
  (let [d (ds/->dataset {:date [(java.time.LocalDate/parse "2020-01-31")] :ret [0.01]})]
    (testing "#dt/e in :by throws :expr-in-by pointing at the :set idiom"
      (let [ed (try (core/dt d :by [#dt/e (month :date)] :agg {:n core/N}) nil
                    (catch clojure.lang.ExceptionInfo e (ex-data e)))]
        (is (= :expr-in-by (:dt/error ed)))))
    (testing "data-form vectors in :by are rejected the same way"
      (let [ed (try (core/dt d :by [[:month :date]] :agg {:n core/N}) nil
                    (catch clojure.lang.ExceptionInfo e (ex-data e)))]
        (is (= :expr-in-by (:dt/error ed)))))))

(deftest lit-escape
  ;; (lit v) / [:lit x]: the explicit literal escape — a keyword stays a VALUE
  ;; instead of becoming a column reference, and a keyword-headed vector stays
  ;; data instead of parsing as an operation.
  (let [d (ds/->dataset {:status [:active :inactive :active :pending]
                         :x [1 2 3 4]})]
    (testing "#dt/e (lit :kw) compares against the keyword value, not a column"
      (is (= [1 3] (vec ((core/dt d :where #dt/e (= :status (lit :active))) :x)))))
    (testing "without lit, the keyword is a column ref -> :unknown-column"
      (let [ed (try (core/dt d :where #dt/e (= :status :active)) nil
                    (catch clojure.lang.ExceptionInfo e (ex-data e)))]
        (is (= :unknown-column (:dt/error ed)))))
    (testing "data-form [:lit x] closes over a runtime keyword value"
      (let [status :active]
        (is (= [1 3] (vec ((core/dt d :where [:= :status [:lit status]]) :x))))))
    (testing "lit keyword labels in if branches"
      (is (= [:lo :lo :hi :hi]
             (vec ((core/dt d :set {:lab #dt/e (if (> :x 2) (lit :hi) (lit :lo))}) :lab)))))
    (testing "a keyword-headed vector passes through verbatim under [:lit ...]"
      ;; this shape would otherwise parse as an (unknown) operation
      (is (= [:not-an-op 1]
             (first ((core/dt d :agg {:v [:lit [:not-an-op 1]]}) :v)))))
    (testing "lit arity errors (shared by both spellings)"
      (let [err (fn [f] (try (f) nil (catch clojure.lang.ExceptionInfo e (:dt/error (ex-data e)))))]
        (is (= :wrong-arity (err #(core/dt d :where [:= :x [:lit]]))))
        (is (= :wrong-arity (err #(core/dt d :where [:= :x [:lit 1 2]]))))))))

(deftest computed-by-named-keys
  ;; single-entry maps in :by name a computed group key — pre-derived at the dt
  ;; boundary, substituted by name, riding the keyword-only fast paths.
  (let [sales (ds/->dataset {:region ["e" "e" "w" "w" "e"]
                             :date (mapv #(java.time.LocalDate/parse %)
                                         ["2020-01-05" "2020-03-01" "2020-01-20"
                                          "2021-02-01" "2021-06-01"])
                             :rev [10.0 20.0 30.0 40.0 50.0]})]
    (testing ":agg mode — the computed key is a group-key output column"
      (let [r (core/dt sales :by [:region {:year #dt/e (year :date)}]
                       :agg {:total #dt/e (sum :rev)})]
        (is (= [:region :year :total] (vec (ds/column-names r))))
        (is (= {["e" 2020] 30.0 ["w" 2020] 30.0 ["w" 2021] 40.0 ["e" 2021] 50.0}
               (zipmap (map vector (r :region) (r :year)) (vec (r :total)))))))
    (testing "data-form spelling of the key expression"
      (let [r (core/dt sales :by [{:year [:year :date]}] :agg {:n core/N})]
        (is (= {2020 3 2021 2} (zipmap (vec (r :year)) (vec (r :n)))))))
    (testing "window mode — the key drives the grouping but is dropped from output"
      (let [r (core/dt sales :by [{:year #dt/e (year :date)}]
                       :within-order [(core/asc :date)]
                       :set {:cum #dt/e (win/cumsum :rev)})]
        (is (= [:region :date :rev :cum] (vec (ds/column-names r))))
        (is (= [10.0 60.0 40.0 40.0 90.0] (vec (r :cum))))))
    (testing ":where filters the pre-derived key column row-aligned"
      (let [r (core/dt sales :where #dt/e (> :rev 15)
                       :by [{:year #dt/e (year :date)}] :agg {:n core/N})]
        (is (= {2020 2 2021 2} (zipmap (vec (r :year)) (vec (r :n)))))))
    (testing "mixed with a cut marker — the computed key partitions the breakpoints"
      (let [r (core/dt sales :by [{:year #dt/e (year :date)} (core/cut :rev 2)]
                       :agg {:n core/N})]
        (is (= [:year :rev-q2 :n] (vec (ds/column-names r))))
        (is (= 4 (ds/row-count r)))))
    (testing "bare computed :by with no :set/:agg is rejected"
      (is (= :by-requires-set-or-agg
             (-> (try (core/dt sales :by [{:year #dt/e (year :date)}]) nil
                      (catch clojure.lang.ExceptionInfo e e))
                 ex-data :dt/error))))))

(deftest computed-by-validation
  (let [d (ds/->dataset {:g ["a" "b"] :x [1.0 2.0]})
        err (fn [f] (try (f) nil (catch clojure.lang.ExceptionInfo e (:dt/error (ex-data e)))))]
    (testing "multi-entry maps are rejected (entry order is not reliable)"
      (is (= :by-computed-multi-entry
             (err #(core/dt d :by [{:a #dt/e (sq :x) :b #dt/e (sq :x)}] :agg {:n core/N})))))
    (testing "aggregator / win keys are circular"
      (is (= :by-expr-not-elementwise (err #(core/dt d :by [{:m #dt/e (mn :x)}] :agg {:n core/N}))))
      (is (= :by-expr-not-elementwise (err #(core/dt d :by [{:m #dt/e (win/cumsum :x)}] :agg {:n core/N})))))
    (testing "name collisions: existing column, :set target, duplicate key"
      (is (= :by-computed-name-collision (err #(core/dt d :by [{:x #dt/e (sq :x)}] :agg {:n core/N}))))
      (is (= :by-computed-name-collision (err #(core/dt d :by [{:y #dt/e (sq :x)}] :set {:y #dt/e (sq :x)}))))
      (is (= :by-computed-name-collision
             (err #(core/dt d :by [{:y #dt/e (sq :x)} {:y #dt/e (sq :x)}] :agg {:n core/N})))))
    (testing "a non-expression value is rejected"
      (is (= :by-computed-invalid-expr (err #(core/dt d :by [{:y (fn [_] 1)}] :agg {:n core/N})))))
    (testing "unknown column inside the key expression"
      (is (= :unknown-column (err #(core/dt d :by [{:y #dt/e (sq :xx)}] :agg {:n core/N})))))))

(deftest win-grr-op
  ;; §2.2: inverse-hyperbolic-sine growth window op = asinh(x) - asinh(lag x),
  ;; per partition, run-of-zeros -> 0, nil for the first element.
  (let [d (ds/->dataset {:g [:a :a :a :a] :t [1 2 3 4] :x [0.0 0.0 2.0 5.0]})
        gr (vec ((core/dt d :by [:g] :within-order [(core/asc :t)]
                          :set {:gr #dt/e (win/grr :x)}) :gr))]
    (testing "first element nil; run of zeros -> 0.0"
      (is (nil? (nth gr 0)))
      (is (== 0.0 (nth gr 1))))           ;; x=0, lag=0 -> 0
    (testing "growth = asinh(x) - asinh(lag x)"
      (is (< (Math/abs (- (nth gr 2) (- (math/asinh 2.0) (math/asinh 0.0)))) 1e-12))
      (is (< (Math/abs (- (nth gr 3) (- (math/asinh 5.0) (math/asinh 2.0)))) 1e-12)))))

(deftest int-missing-groups-as-nil
  ;; §2.5 regression: tech stores a missing int as the Integer/MIN sentinel in the
  ;; backing array (tracked by a missing set). Grouping :by an int column must read
  ;; missing as nil (one nil group), NOT leak -2147483648 as its own group/value.
  (let [d (ds/->dataset {:g (ds/new-column :g (int-array [1 -2147483648 1 -2147483648 2])
                                           {} #{1 3})           ;; rows 1,3 missing
                         :v [10 20 30 40 50]})
        r (core/dt d :by [:g] :agg {:n core/N})
        keys (set (ds/column r :g))]
    (testing "missing int reads as nil through the reader"
      (is (= [1 nil 1 nil 2] (vec (ds/column d :g)))))
    (testing "group keys contain nil, not the -2147483648 sentinel"
      (is (contains? keys nil))
      (is (not (contains? keys (int -2147483648))))
      (is (= 3 (count keys))))                                  ;; {1, nil, 2}
    (testing "the nil group aggregates the two missing-key rows"
      (is (= 2 (:n (first (filter #(nil? (:g %)) (ds/mapseq-reader r)))))))))

(deftest prepare-grouping-reuse
  ;; prepare-grouping computes the grouping/permutation once for reuse across passes;
  ;; identical results to plain :by/:within-order, valid across passes (same rows+order).
  (let [d (ds/->dataset {:k [:a :b :a :b :a] :t [1 1 2 2 3] :x [10.0 100.0 20.0 200.0 30.0]})
        g (core/prepare-grouping d [:k] [(core/asc :t)])
        derivs {:lg #dt/e (win/lag :x 1) :gm #dt/e (mn :x) :x2 #dt/e (* :x 2)}
        via-g  (core/dt d :set derivs :by g)
        via-by (core/dt d :by [:k] :within-order [(core/asc :t)] :set derivs)]
    (testing "a prepared grouping as :by gives identical results to :by/:within-order (original order)"
      (is (= (mapv #(vec (via-by %)) [:k :lg :gm :x2])
             (mapv #(vec (via-g %)) [:k :lg :gm :x2]))))
    (testing "reusable across passes, including references to earlier-derived columns"
      (let [p1 (core/dt d  :set {:lg #dt/e (win/lag :x 1)} :by g)
            p2 (core/dt p1 :set {:lg2 #dt/e (win/lag :lg 1)} :by g)]
        (is (= [nil nil nil nil 10.0] (vec (p2 :lg2))))))
    (testing "guards: row-count mismatch and :within-order conflict throw"
      (is (= :grouping-row-mismatch
             (try (core/dt (ds/head d 3) :set {:y #dt/e (* :x 2)} :by g) nil
                  (catch clojure.lang.ExceptionInfo e (:dt/error (ex-data e))))))
      (is (= :grouping-conflict
             (try (core/dt d :by g :within-order [(core/asc :t)] :set {:y #dt/e (* :x 2)}) nil
                  (catch clojure.lang.ExceptionInfo e (:dt/error (ex-data e)))))))
    (testing "prepare-grouping validates by/within-order columns"
      (is (thrown? clojure.lang.ExceptionInfo (core/prepare-grouping d [:nope] nil)))
      (is (thrown? clojure.lang.ExceptionInfo (core/prepare-grouping d [] nil))))))

(deftest fast-group-set-window-mixed
  ;; §2.11: keyword-only :by window-mode :set fast path — output stays in ORIGINAL row
  ;; order (:within-order orders only the per-group computation). window op (per-row) +
  ;; aggregator (group broadcast) + element-wise (once) together.
  (let [d (ds/->dataset {:k [:a :b :a :b :a] :t [1 1 2 2 3] :x [10.0 100.0 20.0 200.0 30.0]})
        r (core/dt d :by [:k] :within-order [(core/asc :t)]
                   :set {:lg #dt/e (win/lag :x 1)      ;; window: per-row, per-group
                         :gm #dt/e (mn :x)             ;; aggregator: group mean broadcast
                         :x2 #dt/e (* :x 2)})]         ;; element-wise: once
    (testing "rows stay in original input order (passthrough untouched)"
      (is (= [:a :b :a :b :a] (vec (r :k))))
      (is (= [1 1 2 2 3] (vec (r :t))))
      (is (= [10.0 100.0 20.0 200.0 30.0] (vec (r :x)))))
    (testing "window op (lag) computed in :t order per group, scattered to original rows"
      ;; group :a rows 0,2,4 (t 1,2,3) lag → nil,10,20 ; group :b rows 1,3 (t 1,2) → nil,100
      (is (= [nil nil 10.0 100.0 20.0] (vec (r :lg)))))
    (testing "aggregator broadcasts the group value to every group row (original order)"
      (is (= [20.0 150.0 20.0 150.0 20.0] (vec (r :gm)))))   ;; mean(:a)=20, mean(:b)=150
    (testing "element-wise derivation is correct row-by-row"
      (is (= [20.0 200.0 40.0 400.0 60.0] (vec (r :x2))))))
  (testing "no :within-order → original order, computation in input order within group"
    (let [d (ds/->dataset {:k [:a :b :a] :x [5.0 9.0 7.0]})
          r (core/dt d :by [:k] :set {:c #dt/e (win/cumsum :x)})]
      (is (= [:a :b :a] (vec (r :k))))
      (is (= [5.0 9.0 7.0] (vec (r :x))))
      (is (= [5.0 9.0 12.0] (vec (r :c)))))))  ;; group :a cumsum 5,12 at rows 0,2; :b 9 at row 1

(deftest off-heap-set-output
  ;; §2.11(b): numeric derived cols of a :set + keyword :by are materialised in off-heap
  ;; native buffers — the DEFAULT now; :off-heap false opts back to on-heap. Off-heap is
  ;; identical to on-heap by construction (relocates the packed column) and type-preserving.
  (let [d (ds/->dataset {:k [:a :b :a :b :a] :t [1 1 2 2 3]
                         :x [10.0 100.0 20.0 200.0 30.0] :i [5 9 7 1 3]})
        derivs {:lg #dt/e (win/lag :x 1)    ;; float window (has nils)
                :rk #dt/e (win/rank :i)     ;; INT window — must stay :int64
                :gm #dt/e (mn :x)           ;; aggregator broadcast
                :x2 #dt/e (* :x 2)}         ;; element-wise
        off (core/dt d :by [:k] :within-order [(core/asc :t)] :set derivs)            ;; default
        on  (core/dt d :by [:k] :within-order [(core/asc :t)] :set derivs :off-heap false)]
    (testing "off-heap is the default for :set + keyword :by"
      (is (= "tech.v3.datatype.native_buffer.NativeBuffer"
             (.getName (class (.data (off :x2)))))))
    (testing "off-heap result is identical to on-heap (values + missing + dtype)"
      (is (= (mapv #(vec (on %)) [:k :t :lg :rk :gm :x2])
             (mapv #(vec (off %)) [:k :t :lg :rk :gm :x2])))
      (is (= (vec (ds/missing (on :lg))) (vec (ds/missing (off :lg)))))
      (is (= (mapv #(dtype/elemwise-datatype (on %)) [:lg :rk :gm :x2])
             (mapv #(dtype/elemwise-datatype (off %)) [:lg :rk :gm :x2]))))
    (testing "type-preserving: int window op stays :int64, float stays :float64"
      (is (= :int64 (dtype/elemwise-datatype (off :rk))))
      (is (= :float64 (dtype/elemwise-datatype (off :lg)))))
    (testing ":off-heap false keeps derived columns on-heap"
      (is (not= "tech.v3.datatype.native_buffer.NativeBuffer"
                (.getName (class (.data (on :x2)))))))))

(deftest win-min-periods-option
  ;; §2.11/§2.7: non-expanding window via {:min-periods n} (leading n-1 rows -> nil),
  ;; matching R's zoo::rollapplyr; default stays expanding. ddof also accepted in the map.
  (let [d (ds/->dataset {:x [10.0 20.0 30.0 40.0 50.0]})]
    (testing "default is expanding (unchanged)"
      (is (= [10.0 15.0 20.0 30.0 40.0]
             (vec ((core/dt d :set {:m #dt/e (win/mavg :x 3)}) :m)))))
    (testing "{:min-periods width} is non-expanding (leading width-1 -> nil)"
      (is (= [nil nil 20.0 30.0 40.0]
             (vec ((core/dt d :set {:m #dt/e (win/mavg :x 3 {:min-periods 3})}) :m)))))
    (testing "win/mdev accepts {:ddof :min-periods} together"
      (let [v (vec ((core/dt d :set {:m #dt/e (win/mdev :x 3 {:ddof 0 :min-periods 3})}) :m))]
        (is (nil? (nth v 0))) (is (nil? (nth v 1)))
        (is (< (Math/abs (- (nth v 2) 8.165)) 0.001))))         ;; population, full window only
    (testing "win/mdev positional ddof still works (back-compat)"
      (is (= 0.0 (first (vec ((core/dt d :set {:m #dt/e (win/mdev :x 3 0)}) :m))))))
    (testing ":min-periods is per-partition in :by window mode"
      (let [g (ds/->dataset {:k [:a :a :a :b :b] :t [1 2 3 1 2] :x [1.0 2.0 3.0 9.0 9.0]})
            v (vec ((core/dt g :by [:k] :within-order [(core/asc :t)]
                             :set {:m #dt/e (win/mavg :x 2 {:min-periods 2})}) :m))]
        (is (nil? (nth v 0)))                                   ;; group :a first row
        (is (nil? (nth v 3)))))))                               ;; group :b first row

(deftest win-mdowndev-op
  ;; §2.3: moving downside deviation, MAR=0, method=full, na.rm.
  ;; sqrt(mean(min(r,0)^2)) over finite window values; empty/all-NA window -> nil
  ;; (deliberate divergence from R's DownsideDeviation->0).
  (testing "basic: expanding head, downside-only contributes"
    (let [r (vec ((core/dt (ds/->dataset {:r [1.0 2.0 -2.0]})
                           :set {:dd #dt/e (win/mdowndev :r 3)}) :dd))]
      (is (== 0.0 (nth r 0)))                         ;; [1] no downside
      (is (== 0.0 (nth r 1)))                         ;; [1 2] no downside
      (is (< (Math/abs (- (nth r 2) (Math/sqrt (/ 4.0 3)))) 1e-12)))) ;; [1 2 -2]
  (testing "a finite window with no downside -> 0.0 (not nil)"
    (is (= [0.0 0.0 0.0] (vec ((core/dt (ds/->dataset {:r [1.0 2.0 3.0]})
                                        :set {:dd #dt/e (win/mdowndev :r 3)}) :dd)))))
  (testing "an empty / all-missing window -> nil"
    (is (= [nil nil] (vec ((core/dt (ds/->dataset {:r [nil nil]})
                                    :set {:dd #dt/e (win/mdowndev :r 2)}) :dd)))))
  (testing "per-partition in window mode; nil values skipped"
    (let [r (vec ((core/dt (ds/->dataset {:g [:a :a :a :b :b] :t [1 2 3 1 2]
                                          :r [-1.0 2.0 -3.0 nil -4.0]})
                           :by [:g] :within-order [(core/asc :t)]
                           :set {:dd #dt/e (win/mdowndev :r 12)}) :dd))]
      (is (== 1.0 (nth r 0)))                         ;; [-1]
      (is (nil? (nth r 3)))                           ;; group :b first row, [nil] -> nil
      (is (== 4.0 (nth r 4))))))                      ;; [nil -4] -> sqrt(16/1)

(deftest core-full-name-agg-helpers
  (testing "mean skips nil"
    (let [col [3750.0 nil 3800.0 5000.0]]
      (is (= (core/mean col) (/ (+ 3750.0 3800.0 5000.0) 3)))))
  (testing "sum skips nil"
    (let [col [3750.0 nil 3800.0 5000.0]]
      (is (= (core/sum col) 12550.0))))
  (testing "median returns a number"
    (let [col [3750.0 3800.0 5000.0]]
      (is (number? (core/median col)))))
  (testing "stddev returns a number"
    (let [col [3750.0 3800.0 5000.0]]
      (is (number? (core/stddev col)))))
  (testing "variance returns a number"
    (let [col [3750.0 3800.0 5000.0]]
      (is (number? (core/variance col)))))
  (testing "max*/min* skip nil with the extremum BEFORE the nil (regression: dfn/reduce-max corrupts on missing)"
    (let [col [5000.0 3750.0 nil 4000.0]]   ;; max 5000 and min 3750 both precede the nil
      (is (= 5000.0 (core/max* col)))
      (is (= 3750.0 (core/min* col)))))
  (testing "max*/min* return nil for an all-nil column"
    (is (nil? (core/max* [nil nil])))
    (is (nil? (core/min* [nil nil]))))
  (testing "count* counts non-nil values"
    (let [col [3750.0 nil 3800.0 nil 5000.0]]
      (is (= 3 (core/count* col)))))
  (testing "count* with no nils equals total count"
    (let [col [1.0 2.0 3.0]]
      (is (= 3 (core/count* col)))))
  (testing "count* with all nils returns 0"
    (let [col [nil nil nil]]
      (is (= 0 (core/count* col))))))

;; ---------------------------------------------------------------------------
;; :where data-form predicate (runtime values, vectorized — desugars to #dt/e AST)
;; ---------------------------------------------------------------------------

(deftest data-form-where-runtime-value
  (testing "a keyword names a column, a non-keyword is a runtime literal value"
    (let [ticker "Gentoo"                       ; runtime value, not a read-time literal
          thr 4000
          eq (core/dt penguins :where [:= :species ticker])
          gt (core/dt penguins :where [:> :mass thr])]
      (is (= ["Gentoo" "Gentoo"] (vec (eq :species))))
      (is (= [5000 4800] (vec (gt :mass)))))))

(deftest data-form-where-nested-and-membership
  (testing "nested boolean combinators, :in (set), :between?, and arithmetic"
    (is (= [3750 5000]
           (vec ((core/dt penguins :where [:and [:> :mass 3700] [:= :year 2007]]) :mass))))
    (is (= #{"Adelie" "Chinstrap"}
           (set (vec ((core/dt penguins :where [:in :species #{"Adelie" "Chinstrap"}]) :species)))))
    (is (= [3750 3800 4800]
           (vec ((core/dt penguins :where [:between? :mass 3750 4800]) :mass))))
    (is (= [5000 4800]                          ; (mass - 100) > 4000
           (vec ((core/dt penguins :where [:> [:- :mass 100] 4000]) :mass))))))

(deftest data-form-where-equivalent-to-dt-e
  (testing "a data-form and the equivalent #dt/e literal compile to the same result"
    (doseq [[df dfe] [[[:> :mass 4000]            #dt/e (> :mass 4000)]
                      [[:and [:>= :mass 3750] [:< :mass 5000]]
                       #dt/e (and (>= :mass 3750) (< :mass 5000))]
                      [[:in :species #{"Adelie"}] #dt/e (in :species #{"Adelie"})]]]
      (is (= (vec ((core/dt penguins :where df) :mass))
             (vec ((core/dt penguins :where dfe) :mass)))))))

(deftest data-form-where-nil-value-is-zero-rows
  (testing "comparing a column to a runtime nil yields 0 rows (matches #dt/e nil-safety)"
    (let [missing nil]
      (is (= 0 (ds/row-count (core/dt penguins :where [:= :species missing])))))))

(deftest data-form-where-programmatic
  (testing "a predicate assembled at runtime (the parameterized-screen pattern)"
    (let [bounds {:mass [3700 4900] :year 2007}
          pred (into [:and]
                     (concat [[:between? :mass (first (:mass bounds)) (second (:mass bounds))]]
                             [[:= :year (:year bounds)]]))
          r (core/dt penguins :where pred)]
      ;; only Adelie@3750 is both in [3700,4900] and year 2007
      (is (= [3750] (vec (r :mass)))))))

(deftest data-form-where-plain-fn-still-works
  (testing "a plain fn :where is unaffected by the data-form path"
    (is (= [5000 4800]
           (vec ((core/dt penguins :where (fn [row] (> (:mass row) 4000))) :mass))))))

(deftest data-form-where-errors
  (testing "unknown column → :unknown-column"
    (is (= :unknown-column
           (-> (try (core/dt penguins :where [:= :tikker "x"]) nil
                    (catch clojure.lang.ExceptionInfo e e))
               ex-data :dt/error))))
  (testing "unknown op → :unknown-data-op (with suggestions)"
    (is (= :unknown-data-op
           (-> (try (core/dt penguins :where [:gt :mass 4000]) nil
                    (catch clojure.lang.ExceptionInfo e e))
               ex-data :dt/error))))
  (testing "non-keyword op → :invalid-data-op"
    (is (= :invalid-data-op
           (-> (try (core/dt penguins :where [+ :mass 1]) nil
                    (catch clojure.lang.ExceptionInfo e e))
               ex-data :dt/error)))))

;; ---------------------------------------------------------------------------
;; 2.7.0 step 1: nrow/N nullary op, seq-of-pairs :set/:agg, [:asc :col] specs
;; ---------------------------------------------------------------------------

(deftest nrow-nullary-op
  (testing "#dt/e (nrow) / (N) is a real op: group count, whole-table, composed arithmetic"
    (is (= [["Adelie" 2] ["Gentoo" 2] ["Chinstrap" 1]]
           (mapv vec (ds/rowvecs (core/dt penguins :by [:species] :agg {:n #dt/e (nrow)})))))
    (is (= [[5]] (mapv vec (ds/rowvecs (core/dt penguins :agg {:n #dt/e (N)})))))
    (is (= [["Adelie" 1] ["Gentoo" 1] ["Chinstrap" 0]]
           (mapv vec (ds/rowvecs (core/dt penguins :by [:species]
                                          :agg {:n-peers #dt/e (- (nrow) 1)}))))))
  (testing "data-form spellings [:nrow] and [:N]"
    (is (= [["Adelie" 2 2] ["Gentoo" 2 2] ["Chinstrap" 1 1]]
           (mapv vec (ds/rowvecs (core/dt penguins :by [:species]
                                          :agg {:n [:nrow] :n2 [:N]}))))))
  (testing "bare value-marker core/nrow still works alongside"
    (is (= [["Adelie" 2] ["Gentoo" 2] ["Chinstrap" 1]]
           (mapv vec (ds/rowvecs (core/dt penguins :by [:species] :agg {:n core/nrow}))))))
  (testing "(nrow :col) is a read-time :wrong-arity error"
    (is (= :wrong-arity
           (-> (try (datajure.expr/read-expr '(nrow :mass)) nil
                    (catch clojure.lang.ExceptionInfo e e))
               ex-data :dt/error)))))

(deftest set-and-agg-accept-seq-of-pairs
  (testing ":set accepts a lazy seq of pairs (programmatic generation, no `into {}`)"
    (let [r (core/dt penguins :set (for [c [:mass :year]]
                                     [(keyword (str (name c) "2")) [:sq c]]))]
      (is (= [:species :mass :year :mass2 :year2] (vec (ds/column-names r))))
      (is (= (mapv #(* % %) (vec (penguins :mass))) (vec (r :mass2))))))
  (testing "seq-of-pairs :set keeps sequential semantics (later pair references earlier)"
    (let [r (core/dt penguins :set (list [:m10 [:* :mass 10]]
                                         [:m10+1 [:+ :m10 1]]))]
      (is (= (mapv #(inc (* % 10)) (vec (penguins :mass))) (vec (r :m10+1))))))
  (testing ":agg accepts a lazy seq of pairs"
    (is (= [["Adelie" 3775.0 2007.5] ["Gentoo" 4900.0 2007.5] ["Chinstrap" 3500.0 2007.0]]
           (mapv vec (ds/rowvecs
                      (core/dt penguins :by [:species]
                               :agg (for [c [:mass :year]]
                                      [(keyword (str "mean-" (name c))) [:mn c]]))))))))

(deftest independent-seq-of-pairs-set-by-rides-fast-path
  ;; Footgun fix (investing-app DATAJURE-NOTES §7): seq-of-pairs :set with :by used to
  ;; ALWAYS take the general per-group path (per-group sub-datasets over all columns —
  ;; the pre-2.4.0 OOM shape on wide data); only a map :set rode the fast one-pass path.
  ;; Independent pairs (no reference to a column derived by an earlier pair) are now
  ;; upgraded to the fast path — independence makes sequential ≡ simultaneous — while
  ;; cross-referencing pairs keep sequential semantics on the general path.
  (let [d (ds/->dataset {:k [:a :b :a :b :a] :t [1 1 2 2 3] :x [10.0 100.0 20.0 200.0 30.0]})
        pairs (for [[nm e] [[:lg [:win/lag :x 1]] [:gm [:mn :x]] [:x2 [:* :x 2]]]] [nm e])
        via-pairs (core/dt d :by [:k] :within-order [(core/asc :t)] :set pairs)
        via-map (core/dt d :by [:k] :within-order [(core/asc :t)]
                         :set {:lg [:win/lag :x 1] :gm [:mn :x] :x2 [:* :x 2]})]
    (testing "independent lazy seq of pairs ≡ map :set (values + original row order)"
      (is (= (mapv #(vec (via-map %)) [:k :t :x :lg :gm :x2])
             (mapv #(vec (via-pairs %)) [:k :t :x :lg :gm :x2]))))
    (testing "pair order fixes derived column order (the vector-:set ordering guarantee)"
      (is (= [:k :t :x :lg :gm :x2] (vec (ds/column-names via-pairs)))))
    (testing "independent pairs never touch the per-group path (apply-set unused)"
      (with-redefs-fn {#'datajure.core/apply-set
                       (fn [& _] (throw (ex-info "general path taken" {})))}
        #(is (= [10.0 100.0 30.0 300.0 60.0]
                (vec ((core/dt d :by [:k] :set (list [:c [:win/cumsum :x]])) :c))))))
    (testing "cross-referencing pairs keep sequential semantics via the general path"
      (let [r (core/dt d :by [:k] :set (list [:m10 [:* :x 10]] [:m10+1 [:+ :m10 1]]))]
        (is (= [101.0 1001.0 201.0 2001.0 301.0] (vec (r :m10+1)))))
      (with-redefs-fn {#'datajure.core/apply-set
                       (fn [& _] (throw (ex-info "general path taken" {})))}
        #(is (thrown? clojure.lang.ExceptionInfo
                      (core/dt d :by [:k]
                               :set (list [:m10 [:* :x 10]] [:m10+1 [:+ :m10 1]]))))))
    (testing "self-overwrite idiom ([[:c e1] [:c e2-referencing-c]]) stays sequential"
      ;; spec §Self-overwrite: compute then clean — the second :lg sees the first's result
      (let [r (core/dt d :by [:k] :within-order [(core/asc :t)]
                       :set (list [:lg [:win/lag :x 1]]
                                  [:lg [:coalesce :lg 0.0]]))]
        (is (= [0.0 0.0 10.0 100.0 20.0] (vec (r :lg))))))
    (testing "plain-fn derivations still take the general path"
      (with-redefs-fn {#'datajure.core/apply-set
                       (fn [& _] (throw (ex-info "general path taken" {})))}
        #(is (thrown? clojure.lang.ExceptionInfo
                      (core/dt d :by [:k] :set (list [:x10 (fn [row] (* 10 (:x row)))]))))))
    (testing "prepared grouping :by works with independent seq-of-pairs"
      (let [g (core/prepare-grouping d [:k] [(core/asc :t)])]
        (is (= (mapv #(vec (via-map %)) [:lg :gm :x2])
               (mapv #(vec ((core/dt d :set pairs :by g) %)) [:lg :gm :x2])))))))

(deftest group-set-general-path-narrows-to-referenced-columns
  ;; wrds-scratch DATAJURE-NOTES §5: the general per-group :set path used to build
  ;; per-group sub-datasets over ALL columns (the wide-data hazard its NOTE warns
  ;; about). Introspectable derivations are now narrowed to the referenced columns
  ;; (mirroring narrow-for-aggs) and re-attached to the untouched full dataset.
  (let [d (ds/->dataset {:g [1 1 2 2]
                         :t [2 1 2 1]
                         :x [10.0 20.0 100.0 200.0]
                         :untouched ["a" "b" "c" "d"]
                         :extra [7 8 9 10]})]
    (testing "cross-referencing pairs: values, column order, untouched columns preserved"
      (let [r (core/dt d :by [:g] :within-order [(core/asc :t)]
                       :set [[:c #dt/e (win/cumsum :x)]
                             [:c2 #dt/e (+ :c 1)]])]
        (is (= [:g :t :x :untouched :extra :c :c2] (vec (ds/column-names r))))
        ;; per-group cumsum in :t order, scattered back to input row order
        (is (= [30.0 20.0 300.0 200.0] (vec (:c r))))
        (is (= [31.0 21.0 301.0 201.0] (vec (:c2 r))))
        (is (= ["a" "b" "c" "d"] (vec (:untouched r))))
        (is (= [7 8 9 10] (vec (:extra r))))))
    (testing "narrowing really happens: a plain-fn probe sees only the referenced columns"
      (let [seen (atom nil)
            orig-apply-set @#'datajure.core/apply-set]
        (with-redefs-fn {#'datajure.core/apply-set
                         (fn [sub derivations]
                           (swap! seen (fnil into #{}) (ds/column-names sub))
                           (orig-apply-set sub derivations))}
          #(core/dt d :by [:g] :within-order [(core/asc :t)]
                    :set [[:c #dt/e (win/cumsum :x)]
                          [:c2 #dt/e (+ :c 1)]]))
        (is (not (contains? @seen :untouched)))
        (is (not (contains? @seen :extra)))
        (is (contains? @seen :x))))
    (testing "overwriting an existing column keeps its position and value semantics"
      (let [r (core/dt d :by [:g]
                       :set [[:x #dt/e (* 10 :x)]
                             [:xx #dt/e (+ :x 1)]])]   ; :xx sees the overwritten :x
        (is (= [:g :t :x :untouched :extra :xx] (vec (ds/column-names r))))
        (is (= [100.0 200.0 1000.0 2000.0] (vec (:x r))))
        (is (= [101.0 201.0 1001.0 2001.0] (vec (:xx r))))))
    (testing "plain-fn derivations still see every column (narrowing disabled)"
      (let [r (core/dt d :by [:g]
                       :set (list [:m10 [:* :x 10]]
                                  [:combo (fn [row] (str (:untouched row) (:m10 row)))]))]
        (is (= ["a100.0" "b200.0" "c1000.0" "d2000.0"] (vec (:combo r))))))
    (testing "unknown column reference still raises the structured error"
      (let [ed (try (core/dt d :by [:g]
                             :set [[:a #dt/e (* 2 :x)]
                                   [:b #dt/e (+ :typo-col 1)]])
                    nil
                    (catch clojure.lang.ExceptionInfo e (ex-data e)))]
        (is (= :unknown-column (:dt/error ed)))))))

(deftest order-specs-accept-data-form-vectors
  (testing ":order-by accepts [:asc :col]/[:desc :col] alongside (asc …)/(desc …)"
    (is (= [5000 4800 3800 3750 3500]
           (vec ((core/dt penguins :order-by [[:desc :mass]]) :mass))))
    (is (= (vec ((core/dt penguins :order-by [(core/desc :species) (core/asc :mass)]) :mass))
           (vec ((core/dt penguins :order-by [[:desc :species] [:asc :mass]]) :mass)))))
  (testing ":within-order accepts data-form specs (agg path and window fast path)"
    (is (= [["Adelie" 3800] ["Gentoo" 5000] ["Chinstrap" 3500]]
           (mapv vec (ds/rowvecs
                      (core/dt penguins :by [:species] :within-order [[:desc :mass]]
                               :agg {:top #dt/e (first-val :mass)})))))
    (is (= (vec ((core/dt penguins :by [:species] :within-order [(core/asc :year)]
                          :set {:r #dt/e (win/row-number :mass)}) :r))
           (vec ((core/dt penguins :by [:species] :within-order [[:asc :year]]
                          :set {:r #dt/e (win/row-number :mass)}) :r)))))
  (testing "prepare-grouping accepts data-form specs"
    (let [g1 (core/prepare-grouping penguins [:species] [(core/asc :year)])
          g2 (core/prepare-grouping penguins [:species] [[:asc :year]])]
      (is (= (vec ((core/dt penguins :set {:cs #dt/e (win/cumsum :mass)} :by g1) :cs))
             (vec ((core/dt penguins :set {:cs #dt/e (win/cumsum :mass)} :by g2) :cs))))))
  (testing "malformed data-form spec still throws :invalid-order-spec"
    (is (= :invalid-order-spec
           (-> (try (core/dt penguins :order-by [[:ascending :mass]]) nil
                    (catch clojure.lang.ExceptionInfo e e))
               ex-data :dt/error)))))

;; ---------------------------------------------------------------------------
;; 2.7.0 step 2: data-form full parity with #dt/e — one expression language,
;; two spellings. Every #dt/e op / special form has a keyword-vector spelling.
;; ---------------------------------------------------------------------------

(def ^:private parity-ds
  (ds/->dataset {:g ["a" "a" "a" "b" "b"]
                 :t [1 2 3 1 2]
                 :x [1.0 2.0 4.0 10.0 20.0]
                 :y [1.0 nil 3.0 ##Inf 5.0]}))

(deftest data-form-window-op-parity
  (testing "win/* data-forms == the #dt/e forms (incl. options maps and composition)"
    (doseq [[df dfe] [[[:win/lag :x 1]                  #dt/e (win/lag :x 1)]
                      [[:win/lag :x 1 {:fill 0}]        #dt/e (win/lag :x 1 {:fill 0})]
                      [[:win/mavg :x 2 {:min-periods 2}] #dt/e (win/mavg :x 2 {:min-periods 2})]
                      [[:win/rank :x]                   #dt/e (win/rank :x)]
                      [[:- [:win/ratio :x] 1]           #dt/e (- (win/ratio :x) 1)]
                      [[:win/grr :x]                    #dt/e (win/grr :x)]]]
      (is (= (vec ((core/dt parity-ds :by [:g] :within-order [[:asc :t]] :set {:r df}) :r))
             (vec ((core/dt parity-ds :by [:g] :within-order [[:asc :t]] :set {:r dfe}) :r)))
          (pr-str df))))
  (testing "[:win/scan] and [:win/each-prior] take the operator as a keyword"
    (is (= (vec ((core/dt parity-ds :by [:g] :set {:w [:win/scan :* [:+ 1 [:div0 :x 10]]]}) :w))
           (vec ((core/dt parity-ds :by [:g] :set {:w #dt/e (win/scan * (+ 1 (div0 :x 10)))}) :w))))
    (is (= (vec ((core/dt parity-ds :by [:g] :set {:u [:win/each-prior :> :x]}) :u))
           (vec ((core/dt parity-ds :by [:g] :set {:u #dt/e (win/each-prior > :x)}) :u)))))
  (testing "a win/* data-form triggers window mode: whole-dataset and prepared-grouping paths"
    (is (= (vec ((core/dt parity-ds :within-order [[:asc :t]] :set {:cs [:win/cumsum :x]}) :cs))
           (vec ((core/dt parity-ds :within-order [(core/asc :t)] :set {:cs #dt/e (win/cumsum :x)}) :cs))))
    (let [g (core/prepare-grouping parity-ds [:g] [[:asc :t]])]
      (is (= (vec ((core/dt parity-ds :set {:l [:win/lag :x 1]} :by g) :l))
             (vec ((core/dt parity-ds :by [:g] :within-order [[:asc :t]]
                            :set {:l #dt/e (win/lag :x 1)}) :l))))))
  (testing "a win/* data-form in :where is rejected like #dt/e (:win-outside-window)"
    (is (= :win-outside-window
           (-> (try (core/dt parity-ds :where [:> [:win/lag :x 1] 1]) nil
                    (catch clojure.lang.ExceptionInfo e e))
               ex-data :dt/error)))))

(deftest data-form-special-form-parity
  (testing "if / cond / let / coalesce-finite / cut / xbar / row / stat data-forms == #dt/e"
    (is (= (vec ((core/dt parity-ds :set {:c [:if [:> :x 3] "hi" "lo"]}) :c))
           (vec ((core/dt parity-ds :set {:c #dt/e (if (> :x 3) "hi" "lo")}) :c))))
    (is (= (vec ((core/dt parity-ds :set {:c [:cond [:> :x 15] "big" [:> :x 3] "mid" :else "sm"]}) :c))
           (vec ((core/dt parity-ds :set {:c #dt/e (cond (> :x 15) "big" (> :x 3) "mid" :else "sm")}) :c))))
    (is (= (vec ((core/dt parity-ds :set {:c [:let [:z [:* :x 2]] [:+ :z 1]]}) :c))
           (vec ((core/dt parity-ds :set {:c #dt/e (let [z (* :x 2)] (+ z 1))}) :c))))
    (is (= (vec ((core/dt parity-ds :set {:c [:coalesce-finite :y 0.0]}) :c))
           (vec ((core/dt parity-ds :set {:c #dt/e (coalesce-finite :y 0.0)}) :c))))
    (is (= (vec ((core/dt parity-ds :set {:c [:cut :x 2 :from [:= :g "a"]]}) :c))
           (vec ((core/dt parity-ds :set {:c #dt/e (cut :x 2 :from (= :g "a"))}) :c))))
    (is (= (vec ((core/dt parity-ds :set {:c [:xbar :x 3]}) :c))
           (vec ((core/dt parity-ds :set {:c #dt/e (xbar :x 3)}) :c))))
    (is (= (vec ((core/dt parity-ds :set {:c [:row/sum :x :y]}) :c))
           (vec ((core/dt parity-ds :set {:c #dt/e (row/sum :x :y)}) :c))))
    (is (= (vec ((core/dt parity-ds :by [:g] :set {:c [:stat/demean :x]}) :c))
           (vec ((core/dt parity-ds :by [:g] :set {:c #dt/e (stat/demean :x)}) :c))))))

(deftest data-form-alias-parity
  (testing "every full-name/concise alias works as a data-form op keyword"
    (is (= (ds/rowvecs (core/dt parity-ds :by [:g]
                                :agg {:f [:fst :x] :l [:lst :x] :m [:mean :x] :s [:sum :x]}))
           (ds/rowvecs (core/dt parity-ds :by [:g]
                                :agg {:f [:first-val :x] :l [:last-val :x] :m [:mn :x] :s [:sm :x]}))))
    (is (= (vec ((core/dt parity-ds :by [:g] :agg {:n [:count-distinct :g]}) :n))
           (vec ((core/dt parity-ds :by [:g] :agg {:n [:nuniq :g]}) :n))))))

(deftest data-form-map-set-cross-reference
  (testing "map-form :set cross-references are caught for data-forms too"
    (is (= :map-set-cross-reference
           (-> (try (core/dt parity-ds :set {:a [:* :x 2] :b [:+ :a 1]}) nil
                    (catch clojure.lang.ExceptionInfo e e))
               ex-data :dt/error))))
  (testing "vector-of-pairs data-forms are sequential (later refs earlier)"
    (is (= [3.0 5.0 9.0 21.0 41.0]
           (vec ((core/dt parity-ds :set [[:a [:* :x 2]] [:b [:+ :a 1]]]) :b))))))

(deftest data-form-unknown-op-suggestions
  (testing "unknown data-form op error carries Damerau-Levenshtein suggestions"
    (let [e (try (core/dt parity-ds :where [:betwen? :x 1 2]) nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (= :unknown-data-op (:dt/error (ex-data e))))
      (is (some #(= "between?" (str %)) (:dt/suggestions (ex-data e)))))))

;; ---------------------------------------------------------------------------
;; 2.7.0 step 3: dt accepts a query map; unknown query keys are rejected
;; ---------------------------------------------------------------------------

(deftest dt-query-map-form
  (testing "a single query map is equivalent to kwargs"
    (is (= (ds/rowvecs (core/dt penguins :where [:> :mass 3700] :by [:species] :agg {:n [:nrow]}))
           (ds/rowvecs (core/dt penguins {:where [:> :mass 3700] :by [:species] :agg {:n [:nrow]}})))))
  (testing "kwargs with a trailing map merge (CLJ-2603 style)"
    (is (= (ds/rowvecs (core/dt penguins {:where [:> :mass 3700] :by [:species] :agg {:n [:nrow]}}))
           (ds/rowvecs (core/dt penguins :where [:> :mass 3700] {:by [:species] :agg {:n [:nrow]}})))))
  (testing "a query round-trips through EDN — queries are pure data"
    (let [q (clojure.edn/read-string
             "{:where [:> :mass 3700] :by [:species] :agg {:top [:first-val :mass]}
               :within-order [[:desc :mass]] :order-by [[:asc :species]]}")]
      (is (= [["Adelie" 3800] ["Gentoo" 5000]]
             (mapv vec (ds/rowvecs (core/dt penguins q))))))))

(deftest dt-unknown-query-key
  (testing "a typo'd query key throws :unknown-query-key with a suggestion"
    (let [e (try (core/dt penguins :wehre [:> :mass 3700]) nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (= :unknown-query-key (:dt/error (ex-data e))))
      (is (= {:wehre :where} (:dt/suggestions (ex-data e))))))
  (testing "same validation applies to the map form"
    (is (= :unknown-query-key
           (-> (try (core/dt penguins {:wehre [:> :mass 3700]}) nil
                    (catch clojure.lang.ExceptionInfo e e))
               ex-data :dt/error))))
  (testing "odd args without a trailing map → :invalid-dt-args"
    (is (= :invalid-dt-args
           (-> (try (core/dt penguins :where) nil
                    (catch clojure.lang.ExceptionInfo e e))
               ex-data :dt/error)))))

;; ---------------------------------------------------------------------------
;; 2.7.0 step 4: when-finite — NA-propagating guard (R ifelse(NA→NA) / p-ind)
;; ---------------------------------------------------------------------------

(deftest when-finite-guard
  (let [d (ds/->dataset {:g [-2.0 0.0 3.0 nil ##Inf ##-Inf]})]
    (testing "body where guard is finite; nil where guard is nil/NaN/±Inf"
      (is (= [0.0 1.0 1.0 nil nil nil]
             (vec ((core/dt d :set {:p #dt/e (when-finite :g (if (>= :g 0) 1.0 0.0))}) :p)))))
    (testing "data-form spelling"
      (is (= [0.0 1.0 1.0 nil nil nil]
             (vec ((core/dt d :set {:p [:when-finite :g [:if [:>= :g 0] 1.0 0.0]]}) :p)))))
    (testing "guard can be a computed expression via let (Piotroski P4 pattern)"
      (is (= [0.0 nil 1.0]
             (vec ((core/dt (ds/->dataset {:a [1.0 nil 5.0] :b [3.0 1.0 2.0]})
                            :set {:p #dt/e (let [dd (- :a :b)]
                                             (when-finite dd (if (> dd 0) 1.0 0.0)))}) :p)))))
    (testing "element-wise in the :by fast path — computed in input order"
      (is (= [1.0 nil 0.0]
             (vec ((core/dt (ds/->dataset {:k ["a" "a" "b"] :g [1.0 nil -1.0]})
                            :by [:k] :set {:p #dt/e (when-finite :g (if (>= :g 0) 1.0 0.0))}) :p)))))
    (testing "wrong arity → read-time :wrong-arity"
      (is (= :wrong-arity
             (-> (try (datajure.expr/read-expr '(when-finite :g)) nil
                      (catch clojure.lang.ExceptionInfo e e))
                 ex-data :dt/error))))))

;; ---------------------------------------------------------------------------
;; 2.7.0 step 5 (BREAKING): whole-dataset window mode preserves input row order;
;; a prepared grouping is passed as :by (the :grouping keyword is gone)
;; ---------------------------------------------------------------------------

(deftest whole-dataset-window-preserves-input-order
  (let [d (ds/->dataset {:date [3 1 2] :price [105.0 100.0 110.0]})]
    (testing "passthrough columns untouched; results scattered to original rows"
      (let [r (core/dt d :within-order [[:asc :date]] :set {:cum #dt/e (win/cumsum :price)})]
        (is (= [3 1 2] (vec (r :date))))
        (is (= [315.0 100.0 210.0] (vec (r :cum))))))
    (testing "identical to the single-group :by result (uniform semantics)"
      (let [whole (core/dt d :within-order [[:asc :date]] :set {:l #dt/e (win/lag :price 1)})
            grouped (core/dt (ds/add-column d (ds/new-column :one (repeat 3 1)))
                             :by [:one] :within-order [[:asc :date]]
                             :set {:l #dt/e (win/lag :price 1)})]
        (is (= (vec (whole :l)) (vec (grouped :l))))))
    (testing "sequential pairs still see earlier-derived window columns"
      (is (= [630.0 200.0 420.0]
             (vec ((core/dt d :within-order [[:asc :date]]
                            :set [[:cum [:win/cumsum :price]] [:cum2 [:* :cum 2]]]) :cum2)))))
    (testing "an order-sensitive aggregator broadcasts in input order"
      (is (= [105.0 105.0 105.0]
             (vec ((core/dt d :within-order [[:asc :date]]
                            :set {:last #dt/e (last-val :price)}) :last)))))))

(deftest prepared-grouping-as-by
  (let [d (ds/->dataset {:k [:a :b :a] :t [2 1 1] :x [10.0 100.0 20.0]})
        g (core/prepare-grouping d [:k] [(core/asc :t)])]
    (testing "the grouping rides :by directly"
      (is (= (vec ((core/dt d :by [:k] :within-order [(core/asc :t)] :set {:l #dt/e (win/lag :x 1)}) :l))
             (vec ((core/dt d :by g :set {:l #dt/e (win/lag :x 1)}) :l)))))
    (testing "the removed :grouping keyword is rejected with a structured error"
      (is (= :unknown-query-key
             (-> (try (core/dt d :set {:y [:* :x 2]} :grouping g) nil
                      (catch clojure.lang.ExceptionInfo e e))
                 ex-data :dt/error))))
    (testing "a prepared grouping rides :agg too (wrds-scratch DATAJURE-NOTES §6)"
      (is (= (mapv vec (ds/rowvecs (core/dt d :by [:k] :agg {:m [:mn :x] :n [:nrow]})))
             (mapv vec (ds/rowvecs (core/dt d :by g :agg {:m [:mn :x] :n [:nrow]}))))))
    (testing "an order-sensitive agg sees the grouping's encoded :within-order"
      (is (= (mapv vec (ds/rowvecs (core/dt d :by [:k] :within-order [(core/asc :t)]
                                            :agg {:first [:first-val :x] :last [:last-val :x]})))
             (mapv vec (ds/rowvecs (core/dt d :by g
                                            :agg {:first [:first-val :x] :last [:last-val :x]}))))))
    (testing "a sort-free grouping matches plain :by for quantile aggs (prim path shape)"
      (let [g0 (core/prepare-grouping d [:k])]
        (is (= (mapv vec (ds/rowvecs (core/dt d :by [:k] :agg {:q [:qnt :x 0.5]})))
               (mapv vec (ds/rowvecs (core/dt d :by g0 :agg {:q [:qnt :x 0.5]})))))))
    (testing "a prepared grouping with neither :set nor :agg is rejected"
      (is (= :grouping-requires-set-or-agg
             (-> (try (core/dt d :by g :select [:k]) nil
                      (catch clojure.lang.ExceptionInfo e e))
                 ex-data :dt/error))))
    (testing "a row-dropping :where in the same call is caught, not silently wrong"
      ;; regression: :where runs BEFORE the grouped step, so the row-count check
      ;; must validate the dataset the grouped step receives — the old dt-entry
      ;; check passed (built for the full dataset) and the stale permutation
      ;; then computed over wrong rows (a 3-row filter even yielded 4 output
      ;; rows pre-fix)
      (is (= :grouping-row-mismatch
             (-> (try (core/dt d :where #dt/e (> :x 50.0) :by g :set {:c [:win/cumsum :x]}) nil
                      (catch clojure.lang.ExceptionInfo e e))
                 ex-data :dt/error)))
      (is (= :grouping-row-mismatch
             (-> (try (core/dt d :where #dt/e (> :x 50.0) :by g :agg {:m [:mn :x]}) nil
                      (catch clojure.lang.ExceptionInfo e e))
                 ex-data :dt/error))))
    (testing "an all-rows-kept :where in the same call stays valid (same rows, same order)"
      (is (= (mapv vec (ds/rowvecs (core/dt d :by [:k] :agg {:m [:mn :x]})))
             (mapv vec (ds/rowvecs (core/dt d :where #dt/e (> :x 0.0) :by g :agg {:m [:mn :x]}))))))))

(deftest dt1-scalar-reads
  ;; wrds-scratch DATAJURE-NOTES §7: the (first (ds/mapseq-reader (dt …)))
  ;; ceremony for whole-table :agg scalar reads, as one fn.
  (let [d (ds/->dataset {:k ["a" "a" "b"] :x [1.0 2.0 30.0]})]
    (testing "whole-table :agg comes back as a plain map"
      (let [span (core/dt1 d :agg {:lo #dt/e (min :x) :hi #dt/e (max :x)})]
        (is (map? span))
        (is (= 1.0 (:lo span)))
        (is (= 30.0 (:hi span)))))
    (testing "any single-row result qualifies, e.g. a one-group :by"
      (is (= {:k "b" :n 1} (core/dt1 d :where #dt/e (= :k "b") :by [:k] :agg {:n [:nrow]}))))
    (testing "multi-row results throw :dt1-not-single-row with the count"
      (let [ed (try (core/dt1 d :by [:k] :agg {:n [:nrow]}) nil
                    (catch clojure.lang.ExceptionInfo e (ex-data e)))]
        (is (= :dt1-not-single-row (:dt/error ed)))
        (is (= 2 (:dt/row-count ed)))))
    (testing "zero-row results throw too (a filtered-to-nothing bug isn't a nil scalar)"
      (is (= :dt1-not-single-row
             (-> (try (core/dt1 d :where #dt/e (> :x 1e9)) nil
                      (catch clojure.lang.ExceptionInfo e e))
                 ex-data :dt/error))))))

(deftest log1p-expm1-ops
  ;; wrds-scratch DATAJURE-NOTES §8: log-return vocabulary.
  (let [d (ds/->dataset {:ret [0.0 0.1 -0.5]})]
    (testing "log1p == log(1+x), expm1 is its inverse"
      (let [r (core/dt d :set {:lr #dt/e (log1p :ret)
                               :back #dt/e (expm1 (log1p :ret))})]
        (is (= (mapv #(Math/log1p (double %)) (vec (:ret d))) (vec (:lr r))))
        (is (every? #(< (Math/abs (double %)) 1e-12)
                    (map - (vec (:back r)) (vec (:ret d)))))))
    (testing "the log-return idiom composes as with log"
      (let [r (core/dt d :set {:lr #dt/e (nonfin2na (log1p :ret))})]
        ;; log1p(-1) is -Inf -> nonfin2na nil; a total-loss return month
        (is (nil? (nth (vec (:lr (core/dt (ds/->dataset {:ret [-1.0]})
                                          :set {:lr #dt/e (nonfin2na (log1p :ret))})))
                       0)))
        (is (= 0.0 (first (vec (:lr r)))))))
    (testing "data-form spelling and read-time checks"
      (is (= (vec (:lr (core/dt d :set {:lr #dt/e (log1p :ret)})))
             (vec (:lr (core/dt d :set {:lr [:log1p :ret]})))))
      (is (= :wrong-arity
             (-> (try (read-string "#dt/e (log1p :a :b)") nil
                      (catch clojure.lang.ExceptionInfo e e))
                 ex-data :dt/error)))
      (is (= :arith-nil-literal
             (-> (try (read-string "#dt/e (expm1 nil)") nil
                      (catch clojure.lang.ExceptionInfo e e))
                 ex-data :dt/error))))
    (testing "rides the window fast path as an element-wise op"
      (with-redefs-fn {#'datajure.core/apply-set
                       (fn [& _] (throw (ex-info "general path taken" {})))}
        #(is (= 3 (count (vec (:lr (core/dt (ds/->dataset {:k [:a :a :b] :ret [0.1 0.2 0.3]})
                                            :by [:k] :set {:lr [:log1p :ret]}))))))))))

;; ---------------------------------------------------------------------------
;; win/tlag — date-value-aware lag (mbmisc lbd / statar tlag)
;; ---------------------------------------------------------------------------

(deftest win-tlag-numeric-dates
  (testing "lag by date value: gaps yield nil, row order is irrelevant"
    (let [d (ds/->dataset {:id [:a :a :a :b :b]
                           :year [2015 2016 2017 2015 2017]
                           :x [1.0 2.0 3.0 10.0 30.0]})
          r (core/dt d :set {:l #dt/e (win/tlag :x :year)} :by [:id])]
      ;; firm b has no 2016, so 2017 gets nil (win/lag would wrongly reach 2015)
      (is (= [nil 1.0 2.0 nil nil] (vec (:l r))))))
  (testing "scrambled input order gives the same match"
    (let [d (ds/->dataset {:id [:a :a :a] :year [2017 2015 2016] :x [3.0 1.0 2.0]})
          r (core/dt d :set {:l #dt/e (win/tlag :x :year)} :by [:id])]
      (is (= [2.0 nil 1.0] (vec (:l r))))))
  (testing "explicit shift and negative shift (lead)"
    (let [d (ds/->dataset {:id [:a :a :a] :year [2015 2016 2017] :x [1.0 2.0 3.0]})]
      (is (= [nil nil 1.0] (vec (:l2 (core/dt d :set {:l2 #dt/e (win/tlag :x :year 2)} :by [:id])))))
      (is (= [2.0 3.0 nil] (vec (:ld (core/dt d :set {:ld #dt/e (win/tlag :x :year -1)} :by [:id]))))))))

(deftest win-tlag-temporal-dates
  (testing "LocalDate with {:unit :month}: a gap month yields nil"
    (let [dts (mapv #(java.time.LocalDate/parse %)
                    ["2020-01-01" "2020-02-01" "2020-04-01" "2020-05-01"])
          d (ds/->dataset {:id [:a :a :a :a] :date dts :x [1.0 2.0 3.0 4.0]})
          r (core/dt d :set {:l #dt/e (win/tlag :x :date 1 {:unit :month})} :by [:id])]
      (is (= [nil 1.0 nil 3.0] (vec (:l r))))))
  (testing "default unit is :day"
    (let [dts (mapv #(java.time.LocalDate/parse %) ["2020-01-01" "2020-01-02" "2020-01-04"])
          d (ds/->dataset {:id [:a :a :a] :date dts :x [1.0 2.0 3.0]})
          r (core/dt d :set {:l #dt/e (win/tlag :x :date)} :by [:id])]
      (is (= [nil 1.0 nil] (vec (:l r)))))))

(deftest win-tlag-nil-and-errors
  (testing "nil dates yield nil and are never matched"
    (let [d (ds/->dataset {:id [:a :a :a] :year [2015 nil 2016] :x [1.0 2.0 3.0]})
          r (core/dt d :set {:l #dt/e (win/tlag :x :year)} :by [:id])]
      (is (= [nil nil 1.0] (vec (:l r))))))
  (testing "nil value at the matched date stays nil"
    (let [d (ds/->dataset {:id [:a :a] :year [2015 2016] :x [nil 2.0]})
          r (core/dt d :set {:l #dt/e (win/tlag :x :year)} :by [:id])]
      (is (= [nil nil] (vec (:l r))))))
  (testing "duplicate dates in a partition throw a structured error"
    (let [d (ds/->dataset {:id [:a :a] :year [2015 2015] :x [1.0 2.0]})]
      (is (= :tlag-duplicate-dates
             (-> (try (core/dt d :set {:l #dt/e (win/tlag :x :year)} :by [:id]) nil
                      (catch clojure.lang.ExceptionInfo e e))
                 ex-data :dt/error)))))
  (testing "unknown :unit throws a structured error"
    (let [d (ds/->dataset {:id [:a] :date [(java.time.LocalDate/parse "2020-01-01")] :x [1.0]})]
      (is (= :tlag-unknown-unit
             (-> (try (core/dt d :set {:l #dt/e (win/tlag :x :date 1 {:unit :fortnight})} :by [:id]) nil
                      (catch clojure.lang.ExceptionInfo e e))
                 ex-data :dt/error))))))

(deftest win-tlag-data-form
  (testing "[:win/tlag …] data-form matches #dt/e, including the opts map"
    (let [dts (mapv #(java.time.LocalDate/parse %) ["2020-01-01" "2020-02-01"])
          d (ds/->dataset {:id [:a :a] :date dts :x [1.0 2.0]})]
      (is (= (vec (:l (core/dt d :set {:l #dt/e (win/tlag :x :date 1 {:unit :month})} :by [:id])))
             (vec (:l (core/dt d :set [[:l [:win/tlag :x :date 1 {:unit :month}]]] :by [:id]))))))))

;; ---------------------------------------------------------------------------
;; prod — product aggregation (mbmisc mb.prod)
;; ---------------------------------------------------------------------------

(deftest prod-aggregation
  (testing "core/prod skips nil; all-missing column is nil, not 1"
    (is (= 24 (core/prod [2 3 4])))
    (is (= 8 (core/prod [2 nil 4])))
    (is (nil? (core/prod [nil nil]))))
  (testing "prod in :agg with :by, and the compounding use case"
    (let [d (ds/->dataset {:g [:a :a :b] :x [2.0 3.0 5.0]})
          r (core/dt d :agg {:p #dt/e (prod :x)} :by [:g])]
      (is (= [6.0 5.0] (vec (:p r)))))
    (let [d (ds/->dataset {:g [:a :a :a] :ret [0.10 -0.05 0.02]})
          r (core/dt d :agg {:gross #dt/e (prod (+ 1.0 :ret))} :by [:g])]
      (is (< (Math/abs (- (* 1.10 0.95 1.02) (double (first (:gross r))))) 1e-12))))
  (testing "prod as an :agg data-form"
    (let [d (ds/->dataset {:g [:a :a] :x [2.0 4.0]})]
      (is (= [8.0] (vec (:p (core/dt d :agg [[:p [:prod :x]]] :by [:g]))))))))

;; ---------------------------------------------------------------------------
;; win/fills :limit + win/bfill (mbmisc h.locf / h.nocb; pandas ffill limit)
;; ---------------------------------------------------------------------------

(deftest win-fills-limit
  (let [ds (ds/->dataset {:g [:a :a :a :a :a :a] :x [1.0 nil nil nil 4.0 nil]})]
    (testing "unlimited fill unchanged (back-compat)"
      (is (= [1.0 1.0 1.0 1.0 4.0 4.0]
             (vec (:f (core/dt ds :set {:f #dt/e (win/fills :x)} :by [:g]))))))
    (testing "partial fill: carry at most :limit positions into a run (NOT zoo all-or-nothing)"
      (is (= [1.0 1.0 1.0 nil 4.0 4.0]
             (vec (:f (core/dt ds :set {:f #dt/e (win/fills :x {:limit 2})} :by [:g]))))))
    (testing "bare number shorthand"
      (is (= [1.0 1.0 nil nil 4.0 4.0]
             (vec (:f (core/dt ds :set {:f #dt/e (win/fills :x 1)} :by [:g]))))))
    (testing "invalid limit / misspelled options key → structured error"
      (doseq [bad [{:lmit 3} 0 -1 "3"]]
        (is (= :fills-invalid-limit
               (try (vec (datajure.window/win-fills [1 nil] bad)) nil
                    (catch clojure.lang.ExceptionInfo e (-> e ex-data :dt/error)))))))))

(deftest win-bfill-basic
  (let [ds (ds/->dataset {:g [:a :a :a :a :a] :x [nil 1.0 nil nil 4.0]})]
    (testing "backward fill; leading gap filled from the next value"
      (is (= [1.0 1.0 4.0 4.0 4.0]
             (vec (:b (core/dt ds :set {:b #dt/e (win/bfill :x)} :by [:g]))))))
    (testing ":limit applies backwards"
      (is (= [1.0 1.0 nil 4.0 4.0]
             (vec (:b (core/dt ds :set {:b #dt/e (win/bfill :x {:limit 1})} :by [:g]))))))
    (testing "trailing nils remain nil"
      (let [d (ds/->dataset {:g [:a :a :a] :x [1.0 nil nil]})]
        (is (= [1.0 nil nil]
               (vec (:b (core/dt d :set {:b #dt/e (win/bfill :x)} :by [:g])))))))
    (testing "per-partition: fill does not leak across groups"
      (let [d (ds/->dataset {:g [:a :a :b :b] :x [nil 1.0 nil 2.0]})]
        (is (= [1.0 1.0 2.0 2.0]
               (vec (:b (core/dt d :set {:b #dt/e (win/bfill :x)} :by [:g])))))))))

(deftest win-fills-bfill-nesting
  (testing "NOCB→LOCF combo by nesting — no combo API needed"
    (let [d (ds/->dataset {:g [:a :a :a :a] :x [nil 2.0 nil nil]})]
      (is (= [2.0 2.0 2.0 2.0]
             (vec (:f (core/dt d :set {:f #dt/e (win/fills (win/bfill :x))} :by [:g])))))))
  (testing "data-form spelling with options map"
    (let [d (ds/->dataset {:g [:a :a :a] :x [1.0 nil nil]})]
      (is (= (vec (:f (core/dt d :set {:f #dt/e (win/fills :x {:limit 1})} :by [:g])))
             (vec (:f (core/dt d :set [[:f [:win/fills :x {:limit 1}]]] :by [:g]))))))))

;; ---------------------------------------------------------------------------
;; Elementary math ops — abs/exp/sqrt/pow/floor/ceil/round/signum
;; ---------------------------------------------------------------------------

(deftest elementary-math-ops
  (let [d (ds/->dataset {:x [-4.0 9.0 nil 2.25] :y [2 3 4 5]})]
    (testing "abs/sqrt/floor/ceil/signum are element-wise; missing stays missing"
      (is (= [4.0 9.0 nil 2.25] (vec (:a (core/dt d :set {:a #dt/e (abs :x)})))))
      (is (= [2.0 3.0 nil 1.5] (vec (:s (core/dt d :set {:s #dt/e (sqrt (abs :x))})))))
      (is (= [-4.0 9.0 nil 2.0] (vec (:f (core/dt d :set {:f #dt/e (floor :x)})))))
      (is (= [-4.0 9.0 nil 3.0] (vec (:c (core/dt d :set {:c #dt/e (ceil :x)})))))
      (is (= [-1.0 1.0 nil 1.0] (vec (:sg (core/dt d :set {:sg #dt/e (signum :x)}))))))
    (testing "pow is binary; round returns longs; exp inverts log"
      (is (= [4.0 9.0 16.0 25.0] (vec (:p (core/dt d :set {:p #dt/e (pow :y 2)})))))
      (is (= [2 3 4 5] (vec (:r (core/dt d :set {:r #dt/e (round (exp (log :y)))}))))))
    (testing "data-form spelling matches #dt/e"
      (is (= (vec (:a (core/dt d :set {:a #dt/e (abs :x)})))
             (vec (:a (core/dt d :set {:a [:abs :x]})))))
      (is (= (vec (:p (core/dt d :set {:p #dt/e (pow :y 2)})))
             (vec (:p (core/dt d :set {:p [:pow :y 2]}))))))
    (testing "usable in :where"
      (is (= 2 (ds/row-count (core/dt d :where #dt/e (> (abs :x) 3))))))
    (testing "wrong arity is a read-time :wrong-arity error"
      (is (= :wrong-arity (try (datajure.expr/data->ast [:sqrt :x :y]) nil
                               (catch clojure.lang.ExceptionInfo e (:dt/error (ex-data e))))))
      (is (= :wrong-arity (try (datajure.expr/data->ast [:pow :x]) nil
                               (catch clojure.lang.ExceptionInfo e (:dt/error (ex-data e)))))))
    (testing "literal nil in the new arithmetic ops is rejected at read time"
      (is (= :arith-nil-literal (try (datajure.expr/data->ast [:abs nil]) nil
                                     (catch clojure.lang.ExceptionInfo e (:dt/error (ex-data e)))))))))

;; ---------------------------------------------------------------------------
;; Time-unit spellings — singular and plural accepted everywhere
;; ---------------------------------------------------------------------------

(deftest time-unit-spellings
  (testing "xbar accepts singular units, in #dt/e and standalone"
    (let [d (ds/->dataset {:t [(java.time.LocalDateTime/of 2024 1 1 10 3)
                               (java.time.LocalDateTime/of 2024 1 1 10 7)]})]
      (is (= (vec (:b (core/dt d :set {:b #dt/e (xbar :t 5 :minutes)})))
             (vec (:b (core/dt d :set {:b #dt/e (xbar :t 5 :minute)})))))
      (is (= (vec (:n (core/dt d :by [(core/xbar :t 5 :minutes)] :agg {:n core/N})))
             (vec (:n (core/dt d :by [(core/xbar :t 5 :minute)] :agg {:n core/N})))))))
  (testing "win/tlag accepts plural units"
    (let [dates [(java.time.LocalDate/of 2024 1 1) (java.time.LocalDate/of 2024 2 1)
                 (java.time.LocalDate/of 2024 3 1)]
          d (ds/->dataset {:g [:a :a :a] :d dates :x [10 20 30]})]
      (is (= (vec (:l (core/dt d :by [:g] :set {:l #dt/e (win/tlag :x :d 1 {:unit :month})})))
             (vec (:l (core/dt d :by [:g] :set {:l #dt/e (win/tlag :x :d 1 {:unit :months})})))))))
  (testing "unsupported units still throw their structured errors"
    (let [d (ds/->dataset {:t [(java.time.LocalDateTime/of 2024 1 1 10 3)]})]
      (is (= :xbar-unknown-unit
             (try (vec (:b (core/dt d :set {:b #dt/e (xbar :t 5 :months)}))) nil
                  (catch clojure.lang.ExceptionInfo e (:dt/error (ex-data e)))))))))

;; ---------------------------------------------------------------------------
;; Bare max/min/count expression-head aliases (external-review follow-up)
;; ---------------------------------------------------------------------------

(deftest bare-max-min-count-aliases
  (let [d (ds/->dataset {:x [3.0 nil 7.0 1.0] :g [:a :a :b :b]})]
    (testing "(max/min/count :x) aggregate like mx/mi/ct — SQL MAX(x)/COUNT(x) muscle memory"
      (is (= [7.0] (vec (:m (core/dt d :agg {:m #dt/e (max :x)})))))
      (is (= [1.0] (vec (:m (core/dt d :agg {:m #dt/e (min :x)})))))
      (is (= [3] (vec (:m (core/dt d :agg {:m #dt/e (count :x)})))))
      (is (= (vec (:m (core/dt d :by [:g] :agg {:m #dt/e (max :x)})))
             (vec (:m (core/dt d :by [:g] :agg {:m #dt/e (mx :x)}))))))
    (testing "data-form head spellings match"
      (is (= [7.0] (vec (:m (core/dt d :agg {:m [:max :x]})))))
      (is (= [3] (vec (:m (core/dt d :agg {:m [:count :x]}))))))
    (testing "regression: scan/each-prior operator slots keep the element-wise :max/:min meaning"
      (is (= [3.0 3.0 7.0 7.0] (vec (:s (core/dt d :set {:s #dt/e (win/scan max :x)})))))
      (is (= [3.0 3.0 7.0 7.0] (vec (:s (core/dt d :set {:s [:win/scan :max :x]})))))
      (is (= [nil nil nil 7.0] (vec (:s (core/dt d :set {:s #dt/e (win/each-prior max :x)}))))))
    (testing "unary-only: 2+ args is a read-time :wrong-arity with the row/max hint"
      (let [e (try (read-string "#dt/e (max :a :b)") nil
                   (catch clojure.lang.ExceptionInfo e e))]
        (is (= :wrong-arity (:dt/error (ex-data e))))
        (is (re-find #"row/max" (.getMessage e))))
      (is (= :wrong-arity (try (datajure.expr/data->ast [:count :a :b]) nil
                               (catch clojure.lang.ExceptionInfo e (:dt/error (ex-data e)))))))
    (testing "the unary check covers the existing aggregator spellings too (was a runtime ArityException)"
      (is (= :wrong-arity (try (read-string "#dt/e (mx :a :b)") nil
                               (catch clojure.lang.ExceptionInfo e (:dt/error (ex-data e))))))
      (is (= :wrong-arity (try (read-string "#dt/e (mean :a :b)") nil
                               (catch clojure.lang.ExceptionInfo e (:dt/error (ex-data e)))))))))

;; ---------------------------------------------------------------------------
;; win/ema domain validation (external-review follow-up)
;; ---------------------------------------------------------------------------

(deftest win-ema-domain-validation
  (testing "out-of-range parameters throw structured errors instead of silent garbage"
    (is (= [:ema-invalid-param :ema-invalid-param :ema-invalid-param
            :ema-invalid-period :ema-invalid-alpha :ema-invalid-alpha]
           (mapv (fn [p] (try (vec (datajure.window/win-ema [10.0 20.0] p)) nil
                              (catch clojure.lang.ExceptionInfo e (:dt/error (ex-data e)))))
                 [0 -0.5 ##NaN {:period 0} {:alpha 2} {:alpha 0}]))))
  (testing "boundary and normal parameters still work"
    (is (= [10.0 20.0 30.0] (vec (datajure.window/win-ema [10.0 20.0 30.0] {:alpha 1.0}))))
    (is (= 10.0 (first (datajure.window/win-ema [10.0 20.0 30.0] 2))))))

;; ---------------------------------------------------------------------------
;; when-finite non-numeric guard (external-review follow-up)
;; ---------------------------------------------------------------------------

(deftest when-finite-non-numeric-guard
  (testing "a non-numeric guard throws :when-finite-non-numeric (was a raw ClassCastException)"
    (is (= :when-finite-non-numeric
           (try (vec (:y (core/dt (ds/->dataset {:c ["US" nil "HK"]})
                                  :set {:y #dt/e (when-finite :c 1.0)})))
                nil
                (catch clojure.lang.ExceptionInfo e (:dt/error (ex-data e)))))))
  (testing "numeric and nil guards keep the established semantics"
    (is (= [1.0 nil nil 1.0]
           (vec (:y (core/dt (ds/->dataset {:g [1.0 nil ##NaN 2.0]})
                             :set {:y #dt/e (when-finite :g (if (>= :g 0) 1.0 0.0))})))))))

;; ---------------------------------------------------------------------------
;; Misplaced selector markers (pre-release audit): a cut/col-range/grouping
;; marker in an expression context silently look-up-missed every row (maps are
;; callable) — all-nil :set column, zero-row :where, one-group :by. Guarded.
;; ---------------------------------------------------------------------------

(deftest misplaced-selector-markers
  (let [d (ds/->dataset {:x [10 20 30 40] :g [:a :a :b :b]})
        err (fn [f] (try (f) nil (catch clojure.lang.ExceptionInfo e
                                   [(:dt/error (ex-data e)) (:dt/selector (ex-data e))])))]
    (testing "cut marker (missing #dt/e) in :set/:where/:agg throws :selector-misplaced"
      (is (= [:selector-misplaced :cut] (err #(core/dt d :set {:q (core/cut :x 2)}))))
      (is (= [:selector-misplaced :cut] (err #(core/dt d :where (core/cut :x 2)))))
      (is (= [:selector-misplaced :cut] (err #(core/dt d :agg {:q (core/cut :x 2)})))))
    (testing "col-range / prepared grouping inside a :by vector throw :selector-misplaced"
      (is (= [:selector-misplaced :col-range]
             (err #(core/dt d :by [(core/col-range :x :g)] :agg {:n core/N}))))
      (is (= [:selector-misplaced :grouping]
             (err #(core/dt d :by [(core/prepare-grouping d [:g])]
                            :set {:z #dt/e (win/lag :x 1)})))))
    (testing "legitimate marker usages are untouched"
      (is (= 2 (ds/row-count (core/dt d :by [(core/cut :x 2)] :agg {:n core/N}))))
      (is (= 4 (ds/row-count (core/dt d :set {:z #dt/e (win/lag :x 1)}
                                      :by (core/prepare-grouping d [:g])))))
      (is (= [:x :g] (vec (ds/column-names (core/dt d :select (core/col-range :x :g)))))))))

(deftest not-a-dataset-errors
  (testing "a plain column map as the first argument throws structured :not-a-dataset (was a raw NPE)"
    (let [e (try (core/dt {:a [1 2 3]} :where [:> :a 1]) nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (= :not-a-dataset (:dt/error (ex-data e))))
      (is (re-find #"->dataset" (.getMessage e)))))
  (testing "a lone query map hints that the dataset was forgotten"
    (let [e (try (core/dt {:where [:> :a 1]}) nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (= :not-a-dataset (:dt/error (ex-data e))))
      (is (re-find #"did you forget the dataset" (.getMessage e)))))
  (testing "nil dataset gets a nil-specific hint, not a misleading :unknown-column"
    (let [e (try (core/dt nil :where [:> :a 1]) nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (= :not-a-dataset (:dt/error (ex-data e))))
      (is (re-find #"got nil" (.getMessage e)))))
  (testing "a sequence of maps, another type, and a query-key-free map are rejected too"
    (let [err (fn [f] (try (f) nil (catch clojure.lang.ExceptionInfo e (:dt/error (ex-data e)))))]
      (is (= :not-a-dataset (err #(core/dt [{:a 1} {:a 2}] :select [:a]))))
      (is (= :not-a-dataset (err #(core/dt "nope" :take 2))))
      ;; previously (dt {:a [1 2 3]}) silently returned the map unchanged
      (is (= :not-a-dataset (err #(core/dt {:a [1 2 3]}))))))
  (testing "prepare-grouping and rename are guarded"
    (let [err (fn [f] (try (f) nil (catch clojure.lang.ExceptionInfo e (:dt/error (ex-data e)))))]
      (is (= :not-a-dataset (err #(core/prepare-grouping {:a [1]} [:a]))))
      (is (= :not-a-dataset (err #(core/rename nil {:a :b})))))))

;; ---------------------------------------------------------------------------
;; Regression: a composed #dt/e var holding win/* ran over the whole dataset
;; ---------------------------------------------------------------------------

(def ^:private two-firms
  ;; prices double each day, so ret = 1.0 exactly and wealth = 2, 4
  (ds/->dataset {:permno [1 1 1 2 2 2]
                 :date [1 2 3 1 2 3]
                 :price [100.0 200.0 400.0 10.0 20.0 40.0]}))

(deftest composed-window-expr-stays-per-group
  (let [ret #dt/e (- (win/ratio :price) 1)
        log-ret #dt/e (log (+ 1 ret))
        wealth #dt/e (win/scan * (+ 1 ret))
        l2 (Math/log 2.0)]
    (testing "README headline example: composed log-ret restarts in each :by group"
      (let [r (core/dt two-firms :by [:permno] :within-order [(core/asc :date)]
                       :set {:ret ret :log-ret log-ret :wealth wealth})]
        (is (= [nil l2 l2 nil l2 l2] (vec (:log-ret r))))
        (is (= [nil 2.0 4.0 nil 2.0 4.0] (vec (:wealth r))))))
    (testing "composed and inline spellings agree"
      (is (= (vec (:a (core/dt two-firms :by [:permno] :set {:a log-ret})))
             (vec (:a (core/dt two-firms :by [:permno]
                               :set {:a #dt/e (log (+ 1 (- (win/ratio :price) 1)))}))))))
    (testing "without :by, a composed window expr follows :within-order"
      (let [shuffled (ds/->dataset {:date [3 1 2] :price [400.0 100.0 200.0]})
            r (core/dt shuffled :within-order [(core/asc :date)] :set {:log-ret log-ret})]
        (is (= [l2 nil l2] (vec (:log-ret r))))))
    (testing "a composed window expr is rejected as a computed :by key"
      (is (= :by-expr-not-elementwise
             (try (core/dt two-firms :by [{:k log-ret}] :agg {:n core/nrow}) nil
                  (catch clojure.lang.ExceptionInfo e (:dt/error (ex-data e)))))))
    (testing "a stored #dt/e literal works as a window size or quantile (was a ClassCastException)"
      (let [w #dt/e 2
            p #dt/e 0.5]
        (is (= [100.0 150.0 300.0 10.0 15.0 30.0]
               (vec (:m (core/dt two-firms :by [:permno] :set {:m #dt/e (win/mavg :price w)})))))
        (is (= [200.0 20.0]
               (vec (:q (core/dt two-firms :by [:permno] :agg {:q #dt/e (qnt :price p)})))))))))

;; ---------------------------------------------------------------------------
;; Regression: arithmetic turns a missing value into NaN, which consumers that
;; skip nil (window ops, ct/mx/nuniq, coalesce, row/*, ...) did not recognise
;; ---------------------------------------------------------------------------

(def ^:private with-gaps
  (ds/->dataset {:x [nil 1.0 nil 3.0 -4.0 2.0 nil 5.0]
                 :y [1.0 2.0 3.0 4.0 5.0 6.0 7.0 8.0]
                 :g [1 1 1 1 2 2 2 2]}))

(deftest computed-missing-reads-as-missing
  (testing "op over a computed arg equals op over the column it was computed from"
    ;; (+ 0 :x) is :x with its missing values as NaN; every consumer must agree
    (let [run (fn [mode form by]
                (try (vec (:r (if (= mode :set)
                                (core/dt with-gaps :by by :set {:r form})
                                (core/dt with-gaps :by by :agg {:r form}))))
                     (catch Throwable e (str "ERR " (ex-message e)))))
          cases [[:set #(vector :win/cumsum %)] [:set #(vector :win/cummax %)]
                 [:set #(vector :win/cummean %)] [:set #(vector :win/mavg % 2)]
                 [:set #(vector :win/mdev % 3)] [:set #(vector :win/ema % 2)]
                 [:set #(vector :win/fills %)] [:set #(vector :win/bfill %)]
                 [:set #(vector :win/scan :* %)] [:set #(vector :win/scan :max %)]
                 [:agg #(vector :ct %)] [:agg #(vector :mx %)] [:agg #(vector :mi %)]
                 [:agg #(vector :prod %)] [:agg #(vector :nuniq %)]
                 [:agg #(vector :cov % :y)] [:agg #(vector :wavg % :y)]
                 [:agg #(vector :tstat %)]
                 [:set #(vector :coalesce % 9.0)] [:set #(vector :in % #{1.0 nil})]
                 [:set #(vector :row/sum % :y)] [:set #(vector :row/count-nil % :y)]
                 [:set #(vector :row/any-nil? % :y)] [:set #(vector :stat/rescale %)]
                 [:set #(vector :cut % 2)]]]
      (doseq [[mode tmpl] cases
              by [nil [:g]]]
        (let [plain (binding [*out* (java.io.StringWriter.)] (run mode (tmpl :x) by))]
          ;; two identical errors would also compare equal, so require a result
          (is (vector? plain) (str (first (tmpl :x)) " :by " by " -> " plain))
          (is (= plain (binding [*out* (java.io.StringWriter.)] (run mode (tmpl [:+ 0 :x]) by)))
              (str (first (tmpl :x)) " :by " by))))))
  (testing "README wealth index: (win/scan * (+ 1 :ret)) skips a leading missing return"
    (let [r (core/dt (ds/->dataset {:ret [nil 1.0 1.0]})
                     :set {:w #dt/e (win/scan * (+ 1 :ret)) :wd [:win/scan :* [:+ 1 :ret]]})]
      (is (= [nil 2.0 4.0] (vec (:w r))))
      (is (= [nil 2.0 4.0] (vec (:wd r))))))
  (testing "an inline expression equals the same expression stored first (0/0 included)"
    (let [d (ds/->dataset {:x [1.0 nil 0.0 4.0] :y [1.0 1.0 0.0 1.0]})
          inline (core/dt d :set {:c #dt/e (coalesce (/ :x :y) 0.0) :n #dt/e (win/cumsum (/ :x :y))})
          stored (-> d
                     (core/dt :set {:b #dt/e (/ :x :y)})
                     (core/dt :set {:c #dt/e (coalesce :b 0.0) :n #dt/e (win/cumsum :b)}))]
      (is (= [1.0 0.0 0.0 4.0] (vec (:c inline)) (vec (:c stored))))
      (is (= [1.0 1.0 1.0 5.0] (vec (:n inline)) (vec (:n stored)))))))

;; ---------------------------------------------------------------------------
;; Unknown-column messages carry the suggestion and the available columns
;; ---------------------------------------------------------------------------

(deftest unknown-column-message-text
  (let [d (ds/->dataset {:species ["A"] :mass [3500.0] :height [40.0]})
        err (fn [f] (try (f) nil (catch clojure.lang.ExceptionInfo e e)))]
    (testing "single typo: suggestion with edit distance, then the available columns"
      (let [e (err #(core/dt d :set {:bmi #dt/e (/ :mass :hieght)}))]
        (is (= (str "Unknown column(s) #{:hieght} in :set :bmi expression\n"
                    "Did you mean: :height (edit distance 1)\n"
                    "Available: :height :mass :species")
               (ex-message e)))
        (is (= {:hieght [:height]} (:dt/closest (ex-data e))))))
    (testing "several typos name the column each suggestion is for"
      (is (re-find #"Did you mean: :height for :hieght \(edit distance 1\), :mass for :maas \(edit distance 1\)"
                   (ex-message (err #(core/dt d :set {:bmi #dt/e (/ :maas :hieght)}))))))
    (testing "no close match: no Did-you-mean line"
      (let [m (ex-message (err #(core/dt d :select [:zzzzzz])))]
        (is (not (re-find #"Did you mean" m)))
        (is (re-find #"Available: :height :mass :species$" m))))
    (testing ":within-order and prepare-grouping suggest too"
      (is (re-find #"Did you mean: :species"
                   (ex-message (err #(core/dt d :by [:species] :within-order [(core/asc :spcies)]
                                              :set {:r #dt/e (win/rank :mass)})))))
      (is (re-find #"Did you mean: :species"
                   (ex-message (err #(core/prepare-grouping d [:specie]))))))
    (testing "non-name columns and malformed specs still get the structured error"
      (let [kind (fn [f] (:dt/error (ex-data (err f))))]
        (is (= :unknown-column (kind #(core/dt d :select [1]))))
        (is (= :unknown-column (kind #(core/dt d :by [:species] :within-order [1]
                                               :set {:r #dt/e (win/rank :mass)}))))
        (is (= :unknown-column (kind #(core/dt (ds/->dataset [{0 1 :b 2}]) :select [:bb]))))
        (is (re-find #"Did you mean: :b " (ex-message (err #(core/dt (ds/->dataset [{0 1 :b 2}])
                                                                     :select [:bb])))))))
    (testing "a wide dataset lists only the first 20 available names"
      (let [wide (ds/->dataset (into {} (map (fn [i] [(keyword (format "c%02d" i)) [1]])) (range 30)))
            m (ex-message (err #(core/dt wide :select [:nope])))]
        (is (re-find #"c19 \.\.\. \(10 more in :dt/available\)$" m))
        (is (not (re-find #":c20" m)))))))

;; ---------------------------------------------------------------------------
;; mean/sum/sd/variance return nil when there is nothing to aggregate
;; (dfn gives NaN, 0.0 and -0.0 there), and coalesce/:where take scalars
;; ---------------------------------------------------------------------------

(deftest all-missing-aggregates-are-nil
  (let [d (ds/->dataset {:g [1 1 1 2 2 3] :x [1.0 nil 3.0 nil nil 5.0]})
        by-g (fn [aggs] (vec (ds/rows (core/dt d :by [:g] :agg aggs))))
        all-missing (:x (ds/->dataset {:x [nil nil]} {:parser-fn {:x :float64}}))]
    (testing "#dt/e: nil for an all-missing group; sd/variance nil below two values"
      (is (= [{:g 1 :mn 2.0 :sm 4.0 :sd (Math/sqrt 2.0) :var 2.0}
              {:g 2}
              {:g 3 :mn 5.0 :sm 5.0}]
             (by-g {:mn #dt/e (mn :x) :sm #dt/e (sm :x) :sd #dt/e (sd :x)
                    :var #dt/e (variance :x)}))))
    (testing "without :by, and via the data-form"
      (let [none (core/dt d :where #dt/e (= :g 2) :agg {:sm [:sm :x] :sd [:sd :x]})]
        (is (= [nil nil] [(first (:sm none)) (first (:sd none))]))))
    (testing "data-form with a two-key :by and :within-order (weekly bars: a week with no volume)"
      (let [daily (ds/->dataset {:id [1 1 1 1] :week-end [1 1 2 2] :date [1 2 3 4]
                                 :volume [100.0 200.0 nil nil]})]
        (is (= [{:id 1 :week-end 1 :volume 300.0 :days 2}
                {:id 1 :week-end 2 :days 2}]
               (vec (ds/rows (core/dt daily :by [:id :week-end] :within-order [(core/asc :date)]
                                      :agg {:volume [:sm :volume] :days [:nrow]})))))))
    (testing "the scalar reaches the enclosing expression as nil, so coalesce applies"
      (is (= [4.0 0.0 5.0] (mapv :s (by-g {:s #dt/e (coalesce (sm :x) 0.0)}))))
      (is (= [2.0 -1.0 5.0] (mapv :m (by-g {:m #dt/e (coalesce (mn :x) -1.0)}))))
      (is (= [(Math/sqrt 2.0) 0.0 0.0] (mapv :s (by-g {:s #dt/e (coalesce (sd :x) 0.0)})))))
    (testing "plain helpers: nil instead of NaN / 0.0 / -0.0"
      (is (= [nil nil nil nil]
             (mapv #(% all-missing) [core/mean core/sum core/stddev core/variance])))
      (is (nil? (core/stddev (:x (ds/->dataset {:x [nil 2.0]})))))
      (is (= [3.0 9.0 2.0 4.0]
             (mapv #(% (:x d)) [core/mean core/sum core/stddev core/variance]))))
    (testing "a real zero stays zero"
      (is (= 0.0 (core/variance (:x (ds/->dataset {:x [2.0 2.0 nil]})))))
      (is (= 0.0 (core/sum (:x (ds/->dataset {:x [-1.0 1.0]}))))))))

(deftest coalesce-and-where-take-scalars
  (let [d (ds/->dataset {:g [1 1 2] :x [1.0 3.0 nil]})]
    (testing "coalesce over scalars in :agg yields a scalar, not a row-length column"
      (is (= [4.0 0.0] (vec (:s (core/dt d :by [:g] :agg {:s #dt/e (coalesce (sm :x) 0.0)})))))
      (is (= [3.0 "none"] (vec (:s (core/dt d :by [:g] :agg {:s #dt/e (coalesce (mx :x) "none")}))))))
    (testing "a scalar coalesce in :set is broadcast per group; row-wise coalesce unchanged"
      (is (= [4.0 4.0 0.0] (vec (:s (core/dt d :by [:g] :set {:s #dt/e (coalesce (sm :x) 0.0)})))))
      (is (= [1.0 3.0 0.0] (vec (:c (core/dt d :set {:c #dt/e (coalesce :x 0.0)}))))))
    (testing "a :where predicate that is one boolean keeps every row or none"
      (is (= 3 (ds/row-count (core/dt d :where #dt/e (> (sm :x) 1)))))
      (is (= 0 (ds/row-count (core/dt d :where #dt/e (> (sm :x) 100)))))
      (is (= 3 (ds/row-count (core/dt d :where #dt/e (> (coalesce (sm :x) 0.0) 1)))))
      (is (= 3 (ds/row-count (core/dt d :where [:> [:sm :x] 1]))))
      (is (= [:g :x] (vec (ds/column-names (core/dt d :where #dt/e (> (sm :x) 100)))))))))

;; ---------------------------------------------------------------------------
;; dt never hashes its input: hashing a dataset reads every value of every
;; column, which cost seconds on large panels and threw on an all-missing lazy
;; comparison column (the not-a-dataset hint was built on every call)
;; ---------------------------------------------------------------------------

(deftest dt-does-not-read-untouched-columns
  (testing "an all-missing lazy comparison column no longer throws"
    (let [d (-> (ds/->dataset {:x [1.0 2.0 3.0]})
                (core/dt :set {:sma [:win/mavg :x 5 {:min-periods 5}]})
                (core/dt :set {:up? [:> :x :sma]}))]
      (is (= [1.0 2.0 3.0] (vec (:x (core/dt d :select [:x])))))))
  (testing "a query reads no value of a column it does not use"
    (let [reads (atom 0)
          counting-ds (fn []
                        (ds/new-dataset
                         [(ds-col/new-column :x (dtype/make-reader :float64 1000
                                                                   (do (swap! reads inc) (double idx)))
                                             {} (org.roaringbitmap.RoaringBitmap.))
                          (ds-col/new-column :y (dtype/make-reader :int64 1000 (rem idx 10))
                                             {} (org.roaringbitmap.RoaringBitmap.))]))
          x-reads (fn [f] (reset! reads 0) (f (counting-ds)) @reads)]
      (is (= 0 (x-reads #(core/dt % :select [:y]))))
      (is (= 0 (x-reads #(core/dt % :set {:z #dt/e (* :y 2)}))))
      (is (= 0 (x-reads #(core/dt % :by [:y] :agg {:n #dt/e (nrow)}))))
      (is (= 0 (x-reads #(core/prepare-grouping % [:y]))))
      (is (= 0 (x-reads #(core/rename % {:y :yy}))))))
  (testing "the misplaced-query hint still fires for a non-dataset"
    (is (re-find #"did you forget the dataset"
                 (ex-message (try (core/dt {:where [:> :x 1]}) (catch Exception e e)))))
    (is (re-find #"did you forget the dataset"
                 (ex-message (try (core/dt :where) (catch Exception e e)))))))

;; ---------------------------------------------------------------------------
;; wrds-scratch DATAJURE-NOTES §9 (FF92 replication papercuts)
;; ---------------------------------------------------------------------------

(defn- notes-printed
  "The NOTE lines `f` prints, starting from a clean slate."
  [f]
  (core/reset-notes!)
  (vec (re-seq #"NOTE: [^\n]*" (with-out-str (f)))))

(deftest quot-rem-mod-ops
  (let [d (ds/->dataset {:a [-7 7 nil 7 10] :b [2 2 2 0 3] :f [-7.5 7.5 ##NaN 1.0 ##Inf]})
        r (core/dt d :set {:q #dt/e (quot :a :b) :r #dt/e (rem :a :b) :m #dt/e (mod :a :b)
                           :fq #dt/e (quot :f 2) :fm #dt/e (mod :f 2)})]
    (testing "Clojure semantics: quot/rem truncate, mod floors; long in, long out"
      (is (= [-3 3 nil nil 3] (vec (:q r))))
      (is (= [-1 1 nil nil 1] (vec (:r r))))
      (is (= [1 1 nil nil 1] (vec (:m r))))
      (is (= :int64 (dtype/elemwise-datatype (:q r)))))
    (testing "doubles give doubles; NaN, ±Inf and a zero divisor give missing"
      (is (= [-3.0 3.0 nil 0.0 nil] (vec (:fq r))))
      (is (= [0.5 1.5 nil 1.0 nil] (vec (:fm r)))))
    (testing "month-index arithmetic: year and month-of-year from year*12 + month-1"
      (let [p (ds/->dataset {:mindex [24239 24240 24245]})
            r (core/dt p :set {:yr #dt/e (quot :mindex 12) :mo #dt/e (+ 1 (mod :mindex 12))})]
        (is (= [2019 2020 2020] (vec (:yr r))))
        (is (= [12 1 6] (vec (:mo r))))))
    (testing "scalars, data-forms and computed :by keys"
      (is (= -1 (:m (core/dt1 d :agg {:m #dt/e (mod 7 -2)}))))
      (is (= [-3 3 nil 3 5] (vec (:q (core/dt d :set {:q [:quot :a 2]})))))
      (is (= [[0 4] [1 1]]
             (mapv vec (ds/rowvecs (core/dt d :by [{:k #dt/e (mod :b 2)}] :agg {:n #dt/e (nrow)}))))))
    (testing "read-time checks"
      (is (= :wrong-arity (:dt/error (ex-data (try (read-string "#dt/e (quot :a)")
                                                   (catch Exception e e))))))
      (is (= :arith-nil-literal (:dt/error (ex-data (try (read-string "#dt/e (mod :a nil)")
                                                         (catch Exception e e)))))))))

(deftest sm-integer-sum-is-long
  (let [d (ds/->dataset {:g [1 1 2] :i (long-array [1 1 1]) :n (int-array [1 2 3])
                         :x [1.0 2.0 3.0] :b [true false true] :im [1 nil 3]})]
    (testing "integer columns and integer-valued expressions sum to a long, like R"
      (let [s (core/dt1 d :agg {:i #dt/e (sm :i) :n #dt/e (sm :n) :im #dt/e (sm :im)
                                :ind #dt/e (sm (if (> :x 1.5) 1 0)) :plus #dt/e (sm (+ :i 1))})]
        (is (= {:i 3 :n 6 :im 4 :ind 2 :plus 6} s))
        (is (every? #(instance? Long %) (vals s)))))
    (testing "booleans count their trues"
      (is (= {:b 2 :c 2} (core/dt1 d :agg {:b #dt/e (sm :b) :c #dt/e (sm (> :x 1.5))}))))
    (testing "any double makes it a double"
      (is (= 6.0 (:x (core/dt1 d :agg {:x #dt/e (sm :x)}))))
      (is (= 4.0 (:s (core/dt1 d :agg {:s #dt/e (sm (+ :im 0.0))})))))
    (testing "per group, broadcast in :set, and core/sum"
      (is (= [[1 2 1] [2 1 3]]
             (mapv vec (ds/rowvecs (core/dt d :by [:g] :agg {:i #dt/e (sm :i) :im #dt/e (sm :im)})))))
      (is (= [1 1 3] (vec (:s (core/dt d :by [:g] :set {:s #dt/e (sm :im)})))))
      (is (= 3 (core/sum (:i d)))))
    (testing "all-missing is still nil; a sum too big for a long falls back to a double"
      (is (nil? (:s (core/dt1 (ds/->dataset [{:x nil} {:x nil}]) :agg {:s #dt/e (sm :x)}))))
      (is (= (+ (double Long/MAX_VALUE) 1.0)
             (:s (core/dt1 (ds/->dataset {:i (long-array [Long/MAX_VALUE 1])})
                           :agg {:s #dt/e (sm :i)})))))))

(deftest dt1-keeps-every-key
  (testing "a missing aggregate is a nil value, not an absent key"
    (is (= {:s nil :n 0}
           (core/dt1 (ds/->dataset {:x (double-array 0)}) :agg {:s #dt/e (sm :x) :n #dt/e (nrow)})))
    (is (= {:s nil :m nil}
           (core/dt1 (ds/->dataset [{:x nil} {:x nil}]) :agg {:s #dt/e (sm :x) :m #dt/e (mn :x)})))))

(deftest notes-only-when-they-apply
  (let [d (ds/->dataset {:g [1 1 2] :x [1.0 2.0 3.0]})]
    (testing "dt1 is whole-table by design: no :agg-without-:by note"
      (is (empty? (notes-printed #(core/dt1 d :agg {:n #dt/e (nrow)}))))
      (is (= 1 (count (notes-printed #(core/dt d :agg {:n #dt/e (nrow)}))))))
    (testing "the :within-order hint only fires when row order can change the result"
      (let [hint? (fn [f] (boolean (some #(re-find #"Use :within-order" %) (notes-printed f))))]
        (is (not (hint? #(core/dt d :by [:g] :set {:w #dt/e (stat/winsorize :x 0.1)}))))
        (is (not (hint? #(core/dt d :by [:g] :set {:m #dt/e (- :x (mn :x))}))))
        (is (hint? #(core/dt d :by [:g] :set {:c #dt/e (win/cumsum :x)})))
        (is (hint? #(core/dt d :by [:g] :set {:f #dt/e (fst :x)})))
        (is (hint? #(core/dt d :by [:g] :set {:f (fn [sub] (:x sub))})))
        (is (not (hint? #(core/dt d :by [:g] :set {:c #dt/e (win/cumsum :x)}
                                  :within-order [(core/asc :x)]))))))))

(deftest set-bare-keyword-copies-column
  (let [d (ds/->dataset {:g [1 1 2] :x [1.0 2.0 3.0] :im [1 nil 3]})]
    (testing "{:y :x} is #dt/e :x"
      (is (= [1.0 2.0 3.0] (vec (:y (core/dt d :set {:y :x})))))
      (is (= [1 nil 3] (vec (:y (core/dt d :by [:g] :set {:y :im})))))
      (is (= [2.0 4.0 6.0] (vec (:y (core/dt d :set [[:a #dt/e (* 2 :x)] [:y :a]]))))))
    (testing "a misspelt name is an unknown-column error, not an all-missing column"
      (is (= :unknown-column
             (:dt/error (ex-data (try (core/dt d :set {:y :nope}) (catch Exception e e)))))))))

(deftest group-set-copies-keep-missing
  ;; the :by window-mode fast path rebuilt a derived column that IS a source
  ;; column (#dt/e :x, or an `if` that picks one) without its missing-set, so an
  ;; int column's missing sentinel came back as a value (Long/MIN_VALUE)
  (let [d (ds/->dataset {:g [1 1 2] :x [1.0 2.0 3.0] :im [1 nil 3] :s ["a" nil "c"]})]
    (doseq [off-heap [true false]]
      (testing (str ":off-heap " off-heap)
        (let [r (core/dt d :by [:g] :off-heap off-heap
                         :set {:a #dt/e :im :b #dt/e (if (> :x 1.5) :im 0) :c #dt/e :s})]
          (is (= [1 nil 3] (vec (:a r))))
          (is (= [0 nil 3] (vec (:b r))))
          (is (= ["a" nil "c"] (vec (:c r))))
          (is (= [1 1 1] (mapv #(.getCardinality ^org.roaringbitmap.RoaringBitmap (ds-col/missing (% r)))
                               [:a :b :c]))))))))

(deftest nil?-some?-ops
  (let [d (ds/->dataset {:g [1 1 2 2] :x [1.0 nil ##NaN 4.0] :i [1 nil 3 4]
                         :s ["a" nil "c" "d"] :y [0.0 1.0 2.0 3.0]})]
    (testing "nil? and some? test each value; NaN in a float column is missing"
      (let [r (core/dt d :set {:xn #dt/e (nil? :x) :in #dt/e (nil? :i)
                               :sn #dt/e (some? :s) :xs #dt/e (some? :x)})]
        (is (= [false true true false] (vec (:xn r))))
        (is (= [false true false false] (vec (:in r))))
        (is (= [true false true true] (vec (:sn r))))
        (is (= [true false false true] (vec (:xs r))))))
    (testing "in if, :where and data-forms"
      (is (= [1 0 3 4] (vec (:f (core/dt d :set {:f #dt/e (if (nil? :i) 0 :i)})))))
      (is (= 2 (ds/row-count (core/dt d :where #dt/e (some? :x)))))
      (is (= [false true false false] (vec (:z (core/dt d :set {:z [:nil? :s]}))))))
    (testing "under :by :set, same as without :by"
      (core/reset-notes!)
      (is (= [false true true false]
             (vec (:m (core/dt d :by [:g] :set {:m #dt/e (nil? :x)}))))))
    (testing "a computed argument: missing (NaN) is nil?, Inf is not"
      (is (= [false true false false]
             (vec (:c (core/dt d :set {:c #dt/e (nil? (/ :i :y))}))))))
    (testing "scalar arguments: aggregates and a nil literal"
      (core/reset-notes!)
      (let [r (core/dt d :by [:g] :agg {:a #dt/e (nil? (wavg :y :x))
                                        :b #dt/e (some? (mn :i))})]
        (is (= [true false] (vec (:a r))))
        (is (= [true true] (vec (:b r)))))
      (is (= [true true true true] (vec (:z (core/dt d :set {:z #dt/e (nil? nil)}))))))
    (testing "exactly one argument, and a misspelling suggests nil?"
      (let [ed (try (read-string "#dt/e (nil? :x :y)") nil
                    (catch Exception ex (ex-data ex)))]
        (is (= :wrong-arity (:dt/error ed))))
      (let [ed (try (read-string "#dt/e (nill? :x)") nil
                    (catch Exception ex (ex-data ex)))]
        (is (= :unknown-op (:dt/error ed)))
        (is (some #{'nil?} (:dt/suggestions ed)))))))

;; ---------------------------------------------------------------------------
;; Grouped :agg segment path: per-group reductions without sub-datasets must
;; give exactly what the sub-dataset path gives (values, order, column types).
;; ---------------------------------------------------------------------------

(defn- result-cols
  "Each result column as [name dtype printed-values], so doubles compare bit
  for bit and NaN compares equal to itself."
  [r]
  (mapv (fn [c] [(ds-col/column-name c) (dtype/elemwise-datatype c) (mapv pr-str c)])
        (ds/columns r)))

(defn- both-agg-paths
  "[segment-path-result sub-dataset-path-result] of a grouped :agg."
  [d & args]
  (core/reset-notes!)
  [(result-cols (apply core/dt d args))
   (with-bindings {#'datajure.core/*segment-aggs* false}
     (result-cols (apply core/dt d args)))])

(defn- random-agg-ds [seed n ngroups]
  (let [r (java.util.Random. seed)
        maybe (fn [p f] (fn [] (when (>= (.nextDouble r) p) (f))))]
    (ds/->dataset
     {:g (vec (repeatedly n #(.nextInt r ngroups)))
      :h (vec (repeatedly n #(.nextInt r 2)))
      :x (vec (repeatedly n (maybe 0.2 #(if (< (.nextDouble r) 0.05)
                                          ##NaN
                                          (- (* 100 (.nextDouble r)) 50)))))
      :i (vec (repeatedly n (maybe 0.2 #(long (- (.nextInt r 1000) 500)))))
      :big (vec (repeatedly n (maybe 0.1 #(if (< (.nextDouble r) 0.5)
                                            Long/MAX_VALUE
                                            (long (.nextInt r 10))))))
      :s (vec (repeatedly n (maybe 0.2 #(["a" "b" "c"] (.nextInt r 3)))))
      :w (vec (repeatedly n (maybe 0.2 #(double (- (.nextInt r 3) 1)))))
      :o (vec (repeatedly n #(.nextInt r 4)))})))

(deftest segment-agg-matches-subdataset-path
  (let [aggs [{:n #dt/e (nrow) :n2 core/nrow :ct #dt/e (ct :x) :cts #dt/e (ct :s)
               :mn #dt/e (mn :x) :mni #dt/e (mn :i) :sm #dt/e (sm :x) :smi #dt/e (sm :i)
               :smb #dt/e (sm :big)}
              {:mx #dt/e (mx :x) :mi #dt/e (mi :i) :sd #dt/e (sd :x) :var #dt/e (variance :i)
               :fv #dt/e (first-val :s) :lv #dt/e (last-val :x) :fvi #dt/e (first-val :i)
               :fs #dt/e (first-some :x) :ls #dt/e (last-some :s) :fsi #dt/e (first-some :i)}
              {:wa #dt/e (wavg :w :x) :wai #dt/e (wavg :i :w) :md #dt/e (md :x)
               :q #dt/e (qnt :i 0.3) :q2 #dt/e (qnt :x [0.1 0.9]) :q3 #dt/e (qnt :x 0.5 3)}
              {:cf #dt/e (coalesce-finite (wavg :w :x) (mn :x) -1.0)
               :c #dt/e (coalesce (mx :i) 0)
               :p #dt/e (> (mn :x) 0)
               :ar #dt/e (+ (sm :i) (nrow))
               :dv #dt/e (div0 (sm :x) (ct :x))
               :if #dt/e (if (nil? (mn :x)) "none" (first-val :s))
               :cnd #dt/e (cond (> (nrow) 3) (lit :many) :else (lit :few))
               :nn #dt/e (some? (sd :x))}
              ;; data-forms on the segment path, next to aggs it doesn't cover
              {:data [:mn :x] :data2 [:coalesce-finite [:wavg :w :x] 0.0]
               :gen #dt/e (nuniq :s) :gen2 #dt/e (sm (* :x 2)) :pf (fn [d] (ds/row-count d))}]]
    (testing "random data with missing values, NaN, zero weights and long overflow"
      (doseq [seed (range 6)
              [n ng] [[30 8] [200 60] [500 3]]
              :let [d (random-agg-ds seed n ng)]
              by [[:g] [:g :h]]
              opts [[] [:within-order [(core/desc :o)]] [:within-order [:o (core/desc :x)]]]
              agg aggs]
        (let [[seg sub] (apply both-agg-paths d :by by :agg agg opts)]
          (is (= sub seg) (str "seed " seed ", " n " rows, :by " by " " opts)))))
    (testing "groups on both sides of the array/column-view size threshold"
      (let [r (java.util.Random. 11)
            n 6000
            d (ds/->dataset {:g (vec (repeatedly n #(.nextInt r 12)))
                             :x (vec (repeatedly n #(when (>= (.nextDouble r) 0.1)
                                                      (* 1e6 (- (.nextDouble r) 0.5)))))
                             :o (vec (repeatedly n #(.nextInt r 50)))})
            agg {:mn #dt/e (mn :x) :sm #dt/e (sm :x) :sd #dt/e (sd :x)
                 :var #dt/e (variance :x)}]
        (doseq [by [[:g] [:o]]
                opts [[] [:within-order [:o]]]]
          (let [[seg sub] (apply both-agg-paths d :by by :agg agg opts)]
            (is (= sub seg) (str ":by " by " " opts))))))
    (testing "a prepared grouping"
      (let [d (random-agg-ds 3 400 40)
            g (core/prepare-grouping d [:g] [(core/desc :o)])]
        (doseq [agg aggs]
          (let [[seg sub] (both-agg-paths d :by g :agg agg)]
            (is (= sub seg))))))))

(deftest agg-scalar-comparison-over-missing
  ;; Regression: a comparison whose scalar argument is nil returned a reader as
  ;; long as the group, which :agg stored as the cell value.
  (core/reset-notes!)
  (let [d (ds/->dataset {:g [1 1 2 2] :x [nil nil 1.0 2.0]})
        r (core/dt d :by [:g] :agg {:p #dt/e (> (mn :x) 0)})]
    (is (= [false true] (vec (:p r))))
    (is (= :boolean (dtype/elemwise-datatype (:p r))))))

;; ---------------------------------------------------------------------------
;; wrds-scratch DATAJURE-NOTES §14 (the import.R port): comparisons on missing
;; values, mx/mi on dates and strings, first-some/last-some, round/rint
;; ---------------------------------------------------------------------------

(deftest comparison-false-on-missing
  ;; dfn compares the raw slot of a missing value: a leftover number (the
  ;; smallest long) in an integer or date column, and it calls two missing
  ;; values equal. Every comparison is false where an operand is missing.
  (core/reset-notes!)
  (let [date #(java.time.LocalDate/of (int %) 1 1)
        d (ds/->dataset {:id [1 2 3 4 5]
                         :a [1.0 nil 2.5 nil -3.0] :b [1.0 nil 2.0 3.0 nil]
                         :i [1 nil 2 nil -3] :j [1 nil 3 4 nil]
                         :s ["x" nil "y" nil "z"] :u ["x" nil "q" "r" nil]
                         :k [:x nil :y nil :z]
                         :p [true nil false nil true]
                         :d [(date 2020) nil (date 2021) nil (date 2019)]
                         :e [(date 2020) nil (date 2022) (date 2022) nil]})
        col (fn [expr] (vec (:r (core/dt d :set {:r expr}))))]
    (testing "= is false where either side is missing, for every column type"
      (is (= [true false false false false] (col #dt/e (= :a :b))))
      (is (= [true false false false false] (col #dt/e (= :i :j))))
      (is (= [true false false false false] (col #dt/e (= :s :u))))
      (is (= [true false false false false] (col #dt/e (= :d :e))))
      (is (= [true false true false true] (col #dt/e (= :k :k))))
      (is (= [true false true false true] (col #dt/e (= :p :p))))
      (is (= [true false true false true] (col [:= :a :a])) "data-form spelling"))
    (testing "a self-comparison is not true on missing rows (the §14 repro)"
      (is (= [true false false false true] (col #dt/e (= :a (floor :a)))))
      (is (= [true false true false true] (col #dt/e (= (+ :i 1) (+ :i 1))))))
    (testing "= against a literal, and by value across number types"
      (is (= [true false false false false] (col #dt/e (= :i 1.0))))
      (is (= [false false false false false] (col #dt/e (= :s ""))))
      (is (= [false false false false false] (col #dt/e (= :i 0)))))
    (testing "ordering comparisons on integer and date columns"
      (is (= [false false false false true] (col #dt/e (< :i 0))))
      (is (= [true false true false false] (col #dt/e (<= :i :j))))
      (is (= [true false false false false] (col #dt/e (>= :i :j))))
      (is (= [true false true false true] (col #dt/e (> :i -100))))
      (is (= [true false true false true] (col #dt/e (between? :i -10 10))))
      (is (= [false false true false false] (col #dt/e (< :d :e))))
      (is (= [true false true false false] (col #dt/e (<= :d :e)))))
    (testing ":where keeps no row whose operand is missing"
      (is (= [5] (vec (:id (core/dt d :where #dt/e (< :i 0))))))
      (is (= [1] (vec (:id (core/dt d :where #dt/e (= :a :b))))))
      (is (= [1 3] (vec (:id (core/dt d :by [:p] :where #dt/e (<= :i :j)
                                      :agg {:id #dt/e (mi :id)}
                                      :order-by [:id]))))))
    (testing "not stays two-valued, and if sends missing rows to the else branch"
      (is (= [false true true true true] (col #dt/e (not (= :a :b)))))
      (is (= [1 0 0 0 0] (col #dt/e (if (= :i :j) 1 0)))))
    (testing "columns without missing values are unaffected"
      (is (= [false false true true true] (col #dt/e (> :id 2))))
      (is (= [false false true false false] (col #dt/e (= :id 3)))))
    (testing "an all-missing column compares false instead of throwing"
      (let [m (core/dt (ds/->dataset {:x [1.0 2.0 3.0]})
                       :set [[:sma [:win/mavg :x 5 {:min-periods 5}]]
                             [:up? [:> :x :sma]]
                             [:same? [:= :x :sma]]])]
        (is (= [false false false] (vec (:up? m))))
        (is (= [false false false] (vec (:same? m))))
        (is (= 0 (ds/row-count (core/dt m :where #dt/e (<= :x :sma)))))))))

(deftest mx-mi-on-dates-and-strings
  (core/reset-notes!)
  (let [date #(java.time.LocalDate/of 2020 (int %) 1)
        d (ds/->dataset {:g ["a" "a" "a" "b" "b" "c"]
                         :d [(date 3) nil (date 7) (date 5) (date 2) nil]
                         :s ["m" "z" nil "b" "k" nil]
                         :x [3.0 nil 7.0 5.0 2.0 nil]})]
    (testing "latest and earliest date per group, nil for an all-missing group"
      (let [r (core/dt d :by [:g] :agg {:hi #dt/e (mx :d) :lo #dt/e (mi :d)})]
        (is (= [(date 7) (date 5) nil] (vec (:hi r))))
        (is (= [(date 3) (date 2) nil] (vec (:lo r))))))
    (testing "strings, the data-form and the bare max/min heads"
      (let [r (core/dt d :by [:g] :agg {:hi [:mx :s] :lo [:min :s]})]
        (is (= ["z" "k" nil] (vec (:hi r))))
        (is (= ["m" "b" nil] (vec (:lo r))))))
    (testing "whole table, and the plain helpers"
      (let [r (core/dt d :agg {:hi #dt/e (mx :d) :lo #dt/e (mi :s)})]
        (is (= [(date 7)] (vec (:hi r))))
        (is (= ["b"] (vec (:lo r)))))
      (is (= (date 7) (core/max* (:d d))))
      (is (= (date 2) (core/min* (:d d))))
      (is (= "z" (core/max* (:s d)))))
    (testing "numbers are as before"
      (let [r (core/dt d :by [:g] :agg {:hi #dt/e (mx :x) :lo #dt/e (mi :x)})]
        (is (= [7.0 5.0 nil] (vec (:hi r))))
        (is (= [3.0 2.0 nil] (vec (:lo r))))))))

(deftest first-some-last-some
  (core/reset-notes!)
  (let [d (ds/->dataset {:g ["a" "a" "a" "b" "b" "c"]
                         :o [3 1 2 1 2 1]
                         :x [nil 1.0 2.0 nil nil 3.0]
                         :s [nil "p" "q" nil nil "z"]
                         :i [nil 4 5 nil nil nil]})]
    (testing "the first and last non-missing value per group; nil when all are missing"
      (let [r (core/dt d :by [:g] :agg {:fx #dt/e (first-some :x) :lx #dt/e (last-some :x)
                                        :fs [:first-some :s] :ls [:last-some :s]
                                        :fi #dt/e (first-some :i)
                                        :f0 #dt/e (first-val :x)})]
        (is (= [1.0 nil 3.0] (vec (:fx r))))
        (is (= [2.0 nil 3.0] (vec (:lx r))))
        (is (= ["p" nil "z"] (vec (:fs r))))
        (is (= ["q" nil "z"] (vec (:ls r))))
        (is (= [4 nil nil] (vec (:fi r))))
        (is (= [nil nil 3.0] (vec (:f0 r))) "first-val still returns a leading nil")))
    (testing ":within-order sets which value is first"
      (let [r (core/dt d :by [:g] :within-order [(core/desc :o)]
                       :agg {:fx #dt/e (first-some :x) :lx #dt/e (last-some :x)})]
        (is (= [2.0 nil 3.0] (vec (:fx r))))
        (is (= [1.0 nil 3.0] (vec (:lx r))))))
    (testing "whole table, a computed argument, and NaN counts as missing"
      (let [r (core/dt d :agg {:fx #dt/e (first-some :x) :c #dt/e (last-some (* :x 2))
                               :n #dt/e (first-some (/ (- :x :x) (- :x :x)))})]
        (is (= [1.0] (vec (:fx r))))
        (is (= [6.0] (vec (:c r))))
        (is (= [nil] (vec (:n r))))))
    (testing "broadcast in a grouped :set"
      (is (= [1.0 1.0 1.0 nil nil 3.0]
             (vec (:f (core/dt d :by [:g] :set {:f #dt/e (first-some :x)}))))))
    (testing "arity"
      (is (= :wrong-arity
             (:dt/error (try (datajure.expr/read-expr '(first-some :x :s)) nil
                             (catch clojure.lang.ExceptionInfo e (ex-data e)))))))))

(deftest round-missing-and-rint
  (core/reset-notes!)
  (let [d (ds/->dataset {:x [0.5 1.5 2.5 -0.5 -1.5 nil 2.4] :i [1 2 nil 4 5 6 7]})
        col (fn [expr] (vec (:r (core/dt d :set {:r expr}))))]
    (testing "round of a missing value is missing, not 0"
      (is (= [1 2 3 0 -1 nil 2] (col #dt/e (round :x))))
      (is (= :int64 (dtype/elemwise-datatype (:r (core/dt d :set {:r #dt/e (round :x)})))))
      (is (= [0.5 1.5 2.5 -0.5 -1.5 nil 2.4] (col #dt/e (/ (round (* :x 100)) 100))))
      (is (= [false true true false false false true] (col #dt/e (> (round :x) 1)))))
    (testing "round of an integer column, of a non-finite value and of a scalar"
      (is (= [1 2 nil 4 5 6 7] (col #dt/e (round :i))))
      (is (= [nil nil nil nil nil nil nil] (col #dt/e (round (/ :x 0)))))
      (is (= [5] (vec (:r (core/dt d :agg {:r #dt/e (round (sm :x))}))))))
    (testing "rint rounds half to even, to a double, like R's round"
      (is (= [0.0 2.0 2.0 -0.0 -2.0 nil 2.0] (col #dt/e (rint :x))))
      (is (= [0.0 2.0 2.0 -0.0 -2.0 nil 2.0] (col [:rint :x])))
      (is (= :float64 (dtype/elemwise-datatype (:r (core/dt d :set {:r #dt/e (rint :x)}))))))
    (testing "rint is unary and rejects a nil literal"
      (is (= :wrong-arity
             (:dt/error (try (datajure.expr/read-expr '(rint :x 2)) nil
                             (catch clojure.lang.ExceptionInfo e (ex-data e))))))
      (is (= :arith-nil-literal
             (:dt/error (try (datajure.expr/read-expr '(rint nil)) nil
                             (catch clojure.lang.ExceptionInfo e (ex-data e)))))))))
