# LLM Usage 

Δηλώνεται η χρήση εργαλείων LLM στο πλαίσιο της εξαμηνιαίας εργασίας,
σύμφωνα με τις οδηγίες του μαθήματος.

\---

## Εργαλεία που χρησιμοποιήθηκαν

* **Claude** — για βοήθεια σε τμήματα κώδικα

\---

## Πίνακας Χρήσης

|Ενότητα|Εργαλείο|Έκταση Χρήσης|Τι έγινε χωρίς LLM|
|-|-|-|-|
|`convert\_to\_parquet.py`|Claude|Βοήθεια στη δομή της `for` loop (iteration ανά dataset, timing, row count)|Ορισμός του `DATASETS` dictionary με τα paths και delimiters, λογική μετατροπής|
|`Q1\_df.py`|Claude| Μικρή βοήθεια στη γενική δομή του script |Λογική query (filter STREET, περίοδοι ημέρας, groupBy, percentage) και οι υπόλοιπες συναρτήσεις|
|`Q1\_csv.py`|Claude|Ίδια δομή με `Q1\_df.py`|Προσαρμογή για ανάγνωση από CSV αντί Parquet|
|`Q1\_df\_udf.py`|Claude|Ίδια δομή με `Q1\_df.py`|Συνάρτηση `classify\_period` και οι υπόλοιπες συναρτήσεις|
|`Q1\_rdd.py`|Claude|Βοήθεια στις συναρτήσεις  `build\_records`, `skip\_header\_partition` και στη δομή της αλυσίδας RDD (union, map, filter, cache)|Λογική query(`reduceByKey`, `sortBy` κλπ), συνάρτηση `classify\_period`|
|`Q2\_df.py`|Claude|Χρήση της Window function)|Λογική query (groupBy year/month, count, top 3 ανά χρόνο)και οι υπόλοιπες συναρτήσεις|
|`Q2\_sql.py`|Claude|Βοήθεια στη γενική δομή|SQL query (CTE, RANK() OVER PARTITION BY)|
|`Q3\_df.py`|Claude|Βοήθεια στον καθαρισμό δεδομένων εισοδήματος (`regexp\_replace` για `$` και `,`) και στη δομή της `run\_strategy`|Λογική query (join, υπολογισμός κατά κεφαλήν εισοδήματος), δομή : σύγκριση με RDD + επιλογή join στρατηγικής|
|`Q3\_rdd.py`|Claude|Βοήθεια στη δομή των nested tuples μετά το RDD join (`item\[1]\[0]\[0]` κλπ)|Λογική query, join, υπολογισμός κατά κεφαλήν εισοδήματος |
|`Q4\_df.py`|Claude|Βοήθεια στο γενικό χτίσιμο του script (στην main) και πιο συγκεκριμένα  στην υλοποίηση του Haversine formula ως Spark column expressions και στη δομή της `run\_strategy`+ join key μέθοδο αντί cross join| Λογική query και οι υπόλοιπες συναρτήσεις
|`Q4\_df\_scale.py`|Claude|Βοήθεια στην υλοποίηση του Haversine formula ως Spark column expressions+ join key μέθοδο|Λογική query και οι υπόλοιπες συναρτήσεις
|Αναφορά|—|Δεν χρησιμοποιήθηκε LLM|Γράφτηκε χωρίς χρήση LLM|



