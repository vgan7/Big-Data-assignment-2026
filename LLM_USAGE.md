LLM Usage Declaration
Δηλώνεται η χρήση εργαλείων LLM στο πλαίσιο της εξαμηνιαίας εργασίας,
σύμφωνα με τις οδηγίες του μαθήματος.
---
Εργαλεία που χρησιμοποιήθηκαν
Claude (Anthropic) — για βοήθεια σε τμήματα κώδικα
---
Πίνακας Χρήσης
Ενότητα	Εργαλείο	Έκταση Χρήσης	Τι έγινε χωρίς LLM
`convert_to_parquet.py`	Claude	Βοήθεια στη δομή της `for` loop (iteration ανά dataset, timing, row count)	Ορισμός του `DATASETS` dictionary με τα paths και delimiters, λογική μετατροπής
`Q1_df.py`	Claude	Βοήθεια στη γενική δομή του script (argparse, build_path, SparkSession builder)	Λογική query (filter STREET, περίοδοι ημέρας, groupBy, percentage)
`Q1_csv.py`	Claude	Ίδια δομή με `Q1_df.py`	Προσαρμογή για ανάγνωση από CSV αντί Parquet
`Q1_df_udf.py`	Claude	Βοήθεια στη γενική δομή	Συνάρτηση `classify_period` και λογική UDF
`Q1_rdd.py`	Claude	Βοήθεια στις συναρτήσεις `get_header_map`, `build_records`, `skip_header_partition` και στη δομή της αλυσίδας RDD (union, map, filter, cache)	Λογική query, συνάρτηση `classify_period`, `reduceByKey`, `sortBy`
`Q2_df.py`	Claude	Εισαγωγή και επεξήγηση της Window function (`rank().over(Window.partitionBy("year"))`)	Λογική query (groupBy year/month, count, top 3 ανά χρόνο)
`Q2_sql.py`	Claude	Βοήθεια στη γενική δομή	SQL query (CTE, RANK() OVER PARTITION BY)
`Q3_df.py`	Claude	Βοήθεια στον καθαρισμό δεδομένων εισοδήματος (`regexp_replace` για `$` και `,`) και στη δομή της `run_strategy` (loop repetitions, median timing, explain)	Λογική query (join, per_capita υπολογισμός), δομή cold run vs strategy benchmark
`Q3_rdd.py`	Claude	Βοήθεια στη δομή των nested tuples μετά το RDD join (`item[1][0][0]` κλπ)	Λογική query, join, per_capita υπολογισμός, sort
`Q4_df.py`	Claude	Βοήθεια στην υλοποίηση του Haversine formula ως Spark column expressions και στη δομή της `run_strategy`	Λογική query (cross join με `lit(1)`, nearest station με `row_number().over(window)`, groupBy division)
`Q4_df_scale.py`	Claude	Βοήθεια στην υλοποίηση του Haversine formula ως Spark column expressions	Λογική query, μέτρηση συνολικού χρόνου, απόφαση να μην γίνει cache για το scalability experiment
Αναφορά	—	Δεν χρησιμοποιήθηκε LLM	Γράφτηκε εξ ολοκλήρου

