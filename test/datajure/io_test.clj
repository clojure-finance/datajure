(ns datajure.io-test
  (:require [clojure.test :refer [deftest is testing]]
            [tech.v3.dataset :as ds]
            [datajure.io :as dio])
  (:import java.io.File))

(def ^:private test-ds
  (ds/->dataset {:species ["Adelie" "Gentoo" "Chinstrap"]
                 :mass [3750 5000 3500]
                 :year [2007 2008 2007]}))

(defn- tmp [filename]
  (str (System/getProperty "java.io.tmpdir") "/" filename))

(deftest csv-round-trip
  (testing "write and read CSV"
    (let [path (tmp "datajure-test.csv")]
      (dio/write test-ds path)
      (let [result (dio/read path)]
        (is (= 3 (ds/row-count result)))
        (is (= #{:species :mass :year} (set (ds/column-names result))))
        (.delete (File. path))))))

(deftest csv-column-filter-accepts-keywords
  ;; CSV/TSV (charred) match allow/block lists against raw header strings before
  ;; :key-fn, so a keyword allowlist used to silently yield 0 columns. dio/read
  ;; normalises keyword entries to raw names for text formats.
  (testing "keyword :column-allowlist works (the natural datajure form)"
    (let [path (tmp "datajure-test-allow.csv")]
      (dio/write test-ds path)
      (is (= #{:species :mass}
             (set (ds/column-names (dio/read path {:column-allowlist [:species :mass]})))))
      (.delete (File. path))))
  (testing "keyword :column-blocklist works"
    (let [path (tmp "datajure-test-block.csv")]
      (dio/write test-ds path)
      (is (= #{:species :mass}
             (set (ds/column-names (dio/read path {:column-blocklist [:year]})))))
      (.delete (File. path))))
  (testing "string :column-allowlist still works"
    (let [path (tmp "datajure-test-allow-str.csv")]
      (dio/write test-ds path)
      (is (= #{:species :mass}
             (set (ds/column-names (dio/read path {:column-allowlist ["species" "mass"]})))))
      (.delete (File. path)))))

(deftest parquet-keyword-column-filter-normalization
  ;; Parquet/Arrow apply :key-fn to column names BEFORE matching allow/block
  ;; lists, so a string entry silently matches nothing under datajure's keyword
  ;; key-fn. dio/read normalises string entries to keywords (mirror of the
  ;; CSV/TSV keyword->string fix). Tested at the normaliser since parquet read
  ;; needs an optional dep not present in the CI suite.
  (let [norm #'dio/normalize-keyword-column-filters]
    (testing "string entries become keywords; keyword entries are left as-is"
      (is (= {:column-allowlist [:species :mass]}
             (norm {:column-allowlist ["species" :mass]}))))
    (testing "covers all four allow/block-list option keys"
      (is (= {:column-blocklist [:year] :column-whitelist [:a] :column-blacklist [:b]}
             (norm {:column-blocklist ["year"] :column-whitelist [:a] :column-blacklist ["b"]}))))
    (testing "options without column filters pass through untouched"
      (is (= {:key-fn keyword} (norm {:key-fn keyword}))))))

(deftest parquet-read-seq-allowlist-prep
  ;; read-seq's Parquet path must apply the SAME prep as read: default
  ;; :key-fn keyword, THEN normalise string allow/blocklist entries to keywords.
  ;; Without both halves a string :column-allowlist silently projects to a
  ;; 0-column dataset on the streaming reader (read got the fix in 2.0.13; this
  ;; extends it to read-seq). Tested at the helper since Parquet read needs an
  ;; optional dep absent from the CI suite; verified end-to-end against a real
  ;; parquet via repro/readseq_allowlist.clj.
  (let [prep #'dio/parquet-read-opts]
    (testing "defaults :key-fn keyword AND normalises a string allowlist to keywords"
      (is (= {:key-fn keyword :column-allowlist [:a :b]}
             (prep {:column-allowlist ["a" "b"]}))))
    (testing "a keyword allowlist is preserved (and :key-fn defaulted)"
      (is (= {:key-fn keyword :column-allowlist [:a :b]}
             (prep {:column-allowlist [:a :b]}))))
    (testing "bare options just get the :key-fn keyword default"
      (is (= {:key-fn keyword} (prep {}))))
    (testing "a caller-supplied :key-fn is not overridden"
      (is (= identity (:key-fn (prep {:key-fn identity})))))))

(deftest csv-gz-round-trip
  (testing "write and read gzipped CSV"
    (let [path (tmp "datajure-test.csv.gz")]
      (dio/write test-ds path)
      (let [result (dio/read path)]
        (is (= 3 (ds/row-count result)))
        (is (= #{:species :mass :year} (set (ds/column-names result))))
        (.delete (File. path))))))

(deftest tsv-round-trip
  (testing "write and read TSV"
    (let [path (tmp "datajure-test.tsv")]
      (dio/write test-ds path)
      (let [result (dio/read path)]
        (is (= 3 (ds/row-count result)))
        (.delete (File. path))))))

(deftest tsv-gz-round-trip
  (testing "write and read gzipped TSV"
    (let [path (tmp "datajure-test.tsv.gz")]
      (dio/write test-ds path)
      (let [result (dio/read path)]
        (is (= 3 (ds/row-count result)))
        (.delete (File. path))))))

(deftest nippy-round-trip
  (testing "write and read nippy"
    (let [path (tmp "datajure-test.nippy")]
      (dio/write test-ds path)
      (let [result (dio/read path)]
        (is (= 3 (ds/row-count result)))
        (is (= #{:species :mass :year} (set (ds/column-names result))))
        (.delete (File. path))))))

(deftest json-round-trip
  (testing "write and read JSON"
    (let [path (tmp "datajure-test.json")]
      (dio/write test-ds path)
      (let [result (dio/read path)]
        (is (= 3 (ds/row-count result)))
        (is (= #{:species :mass :year} (set (ds/column-names result))))
        (.delete (File. path))))))

(deftest json-gz-round-trip
  (testing "write and read gzipped JSON"
    (let [path (tmp "datajure-test.json.gz")]
      (dio/write test-ds path)
      (let [result (dio/read path)]
        (is (= 3 (ds/row-count result)))
        (is (= #{:species :mass :year} (set (ds/column-names result))))
        (.delete (File. path))))))

(deftest jsonl-round-trip
  (testing "write and read JSON Lines"
    (let [path (tmp "datajure-test.jsonl")]
      (dio/write test-ds path)
      (let [result (dio/read path)]
        (is (= 3 (ds/row-count result)))
        (is (= #{:species :mass :year} (set (ds/column-names result))))
        (.delete (File. path))))))

(deftest jsonl-gz-round-trip
  (testing "write and read gzipped JSON Lines"
    (let [path (tmp "datajure-test.jsonl.gz")]
      (dio/write test-ds path)
      (let [result (dio/read path)]
        (is (= 3 (ds/row-count result)))
        (is (= #{:species :mass :year} (set (ds/column-names result))))
        (.delete (File. path))))))

(deftest ndjson-extension-alias
  (testing ".ndjson is treated as JSON Lines"
    (let [path (tmp "datajure-test.ndjson")]
      (dio/write test-ds path)
      (let [result (dio/read path)]
        (is (= 3 (ds/row-count result)))
        (is (= #{:species :mass :year} (set (ds/column-names result))))
        (.delete (File. path))))))

(deftest jsonl-read-seq-streams-in-batches
  (testing "read-seq on JSONL yields multiple chunks sized by :batch-size, in order"
    (let [big  (ds/->dataset {:i (vec (range 10)) :v (mapv #(str "v" %) (range 10))})
          path (tmp "datajure-test-stream.jsonl")]
      (dio/write big path)
      (let [chunks (dio/read-seq path {:batch-size 4})]   ;; 10 rows / 4 -> [4 4 2]
        (is (= 3 (count chunks)))
        (is (= [4 4 2] (mapv ds/row-count chunks)))
        (is (= 10 (reduce + (map ds/row-count chunks))))
        (is (= (vec (range 10)) (vec (mapcat #(seq (% :i)) chunks))))
        ;; reader is released after full realization: a fresh read still works
        (is (= 10 (ds/row-count (dio/read path)))))
      (.delete (File. path)))))

(deftest jsonl-read-seq-default-single-chunk
  (testing "small JSONL fits in one chunk under the default batch size"
    (let [path (tmp "datajure-test-stream1.jsonl")]
      (dio/write test-ds path)
      (is (= 1 (count (dio/read-seq path))))
      (.delete (File. path)))))

(deftest jsonl-sparse-rows-and-blank-lines
  (testing "missing keys become nil; blank lines are skipped"
    (let [path (tmp "datajure-test-sparse.jsonl")]
      (spit path "{\"a\":1,\"b\":\"x\"}\n\n{\"a\":2}\n{\"a\":3,\"b\":\"z\"}\n")
      (let [result (dio/read path)]
        (is (= 3 (ds/row-count result)))            ;; blank line skipped
        (is (= ["x" nil "z"] (vec (result :b)))))    ;; missing :b -> nil
      (.delete (File. path)))))

(deftest json-read-seq
  (testing "read-seq on JSON yields a one-element seq of the whole dataset"
    (let [path (tmp "datajure-test-seq.json")]
      (dio/write test-ds path)
      (let [chunks (dio/read-seq path)]
        (is (= 1 (count chunks)))
        (is (= 3 (ds/row-count (first chunks))))
        (is (= #{:species :mass :year} (set (ds/column-names (first chunks)))))
        (.delete (File. path))))))

(deftest read-seq-unsupported-format
  (testing "read-seq on a non-Parquet/non-JSON format throws :unsupported-format"
    (let [e (try (dio/read-seq "data.csv") nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (some? e))
      (is (= :unsupported-format (-> e ex-data :dt/error)))
      (is (= :csv (-> e ex-data :dt/ext))))))

(deftest keyword-columns-by-default
  (testing "read returns keyword column names by default"
    (let [path (tmp "datajure-test-kw.csv")]
      (dio/write test-ds path)
      (let [result (dio/read path)]
        (is (every? keyword? (ds/column-names result)))
        (.delete (File. path))))))

(deftest read-options-passthrough
  (testing "options are passed through to underlying reader"
    (let [path (tmp "datajure-test-opts.csv")]
      (dio/write test-ds path)
      (let [result (dio/read path {:n-initial-skip-rows 0})]
        (is (= 3 (ds/row-count result)))
        (.delete (File. path))))))

(deftest unsupported-format-read
  (testing "unsupported extension throws :unsupported-format"
    (let [e (try (dio/read "data.xml") nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (some? e))
      (is (= :unsupported-format (-> e ex-data :dt/error)))
      (is (= :xml (-> e ex-data :dt/ext))))))

(deftest unsupported-format-write
  (testing "unsupported extension on write throws :unsupported-format"
    (let [e (try (dio/write test-ds "output.xml") nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (some? e))
      (is (= :unsupported-format (-> e ex-data :dt/error))))))

(deftest missing-parquet-dep
  (testing "parquet without dep throws :missing-dep"
    (let [e (try (dio/read "data.parquet") nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (when (some? e)
        (is (= :missing-dep (-> e ex-data :dt/error)))))))

(deftest write-not-a-dataset-error
  (testing "a non-dataset first argument throws before touching the filesystem"
    (is (= :not-a-dataset
           (:dt/error (try (dio/write {:a [1]} "never-written.csv") nil
                           (catch clojure.lang.ExceptionInfo e (ex-data e))))))))

(deftest file-type-option-overrides-extension
  ;; wrds-scratch DATAJURE-NOTES §14.4: a dump named without a telling
  ;; extension. :file-type used to be ignored for dispatch, so `x.dat` threw
  ;; and an extension-less name skipped the keyword allowlist normalisation.
  (let [tsv "gvkey\tname\tx\n1\tfirst\t1.5\n2\tsecond\t2.5\n"
        dat (tmp "datajure-test-filetype.dat")
        gz (tmp "datajure-test-filetype.gz")]
    (spit dat tsv)
    (with-open [o (java.util.zip.GZIPOutputStream. (java.io.FileOutputStream. ^String gz))]
      (.write o (.getBytes tsv "UTF-8")))
    (testing "an unknown extension reads as the given type"
      (let [r (dio/read dat {:file-type :tsv})]
        (is (= [:gvkey :name :x] (vec (ds/column-names r))))
        (is (= [1.5 2.5] (vec (:x r))))))
    (testing "a string :file-type works too"
      (is (= 2 (ds/row-count (dio/read dat {:file-type "tsv"})))))
    (testing "a gzipped dump with no extension takes a keyword allowlist"
      (let [r (dio/read gz {:file-type :tsv :column-allowlist [:gvkey :x]})]
        (is (= [:gvkey :x] (vec (ds/column-names r))))
        (is (= [1 2] (vec (:gvkey r))))))
    (testing "write dispatches on :file-type"
      (dio/write test-ds dat {:file-type :tsv})
      (is (= "species\tmass\tyear" (first (clojure.string/split-lines (slurp dat))))))
    (testing "without :file-type an unknown extension still throws, with the hint"
      (let [e (try (dio/read dat) nil (catch clojure.lang.ExceptionInfo e e))]
        (is (= :unsupported-format (-> e ex-data :dt/error)))
        (is (re-find #":file-type" (ex-message e)))))
    (.delete (File. ^String dat))
    (.delete (File. ^String gz))))

(deftest raw-tsv-needs-quoting-and-comments-off
  ;; §14.5: with the defaults a field starting with a double quote swallows the
  ;; rows up to the next quote, and a row starting with # is dropped.
  (let [path (tmp "datajure-test-raw.tsv")]
    (spit path "id\tname\n1\t\"Acme\n2\tplain\n#3\thash\n4\tend\"\n")
    (testing "the defaults lose rows without an error"
      (is (> 4 (ds/row-count (dio/read path)))))
    (testing ":quote and :comment-char set to the NUL character read it verbatim"
      (let [r (dio/read path {:quote (char 0) :comment-char (char 0)})]
        (is (= ["1" "2" "#3" "4"] (mapv str (:id r))))
        (is (= ["\"Acme" "plain" "hash" "end\""] (vec (:name r))))))
    (.delete (File. ^String path))))
