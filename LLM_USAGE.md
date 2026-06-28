# LLM Usage Declaration

Δηλώνεται η χρήση εργαλείων LLM στο πλαίσιο της εξαμηνιαίας εργασίας,
σύμφωνα με τις οδηγίες του μαθήματος.

\---

## Εργαλεία που χρησιμοποιήθηκαν

* **Claude** (Anthropic) — για βοήθεια σε τμήματα κώδικα

\---

## Πίνακας Χρήσης

|Ενότητα|Εργαλείο|Έκταση Χρήσης|Τι έγινε χωρίς LLM|
|-|-|-|-|
|`convert\_to\_parquet.py`|Claude|Βοήθεια στη δομή της `for` loop (iteration ανά dataset, timing, row count)|Ορισμός του `DATASETS` dictionary με τα paths και delimiters, λογική μετατροπής|
|`Q1\_df.py`|Claude|Βοήθεια στη γενική δομή του script (argparse, build\_path, SparkSession builder)|Λογική query (filter STREET, περίοδοι ημέρας, groupBy, percentage)|
|`Q1\_csv.py`|Claude|Ίδια δομή με `Q1\_df.py`|Προσαρμογή για ανάγνωση από CSV αντί Parquet|
|`Q1\_df\_udf.py`|Claude|Βοήθεια στη γενική δομή|Συνάρτηση `classify\_period` και λογική UDF|
|`Q1\_rdd.py`|Claude|Βοήθεια στις συναρτήσεις `get\_header\_map`, `build\_records`, `skip\_header\_partition` και στη δομή της αλυσίδας RDD (union, map, filter, cache)|Λογική query, συνάρτηση `classify\_period`, `reduceByKey`, `sortBy`|
|`Q2\_df.py`|Claude|Εισαγωγή και επεξήγηση της Window function (`rank().over(Window.partitionBy("year"))`)|Λογική query (groupBy year/month, count, top 3 ανά χρόνο)|
|`Q2\_sql.py`|Claude|Βοήθεια στη γενική δομή|SQL query (CTE, RANK() OVER PARTITION BY)|
|`Q3\_df.py`|Claude|Βοήθεια στον καθαρισμό δεδομένων εισοδήματος (`regexp\_replace` για `$` και `,`) και στη δομή της `run\_strategy` (loop repetitions, median timing, explain)|Λογική query (join, per\_capita υπολογισμός), δομή cold run vs strategy benchmark|
|`Q3\_rdd.py`|Claude|Βοήθεια στη δομή των nested tuples μετά το RDD join (`item\[1]\[0]\[0]` κλπ)|Λογική query, join, per\_capita υπολογισμός, sort|
|`Q4\_df.py`|Claude|Βοήθεια στην υλοποίηση του Haversine formula ως Spark column expressions και στη δομή της `run\_strategy`|Λογική query (cross join με `lit(1)`, nearest station με `row\_number().over(window)`, groupBy division)|
|`Q4\_df\_scale.py`|Claude|Βοήθεια στην υλοποίηση του Haversine formula ως Spark column expressions|Λογική query, μέτρηση συνολικού χρόνου, απόφαση να μην γίνει cache για το scalability experiment|
|Αναφορά|—|Δεν χρησιμοποιήθηκε LLM|Γράφτηκε εξ ολοκλήρου|



