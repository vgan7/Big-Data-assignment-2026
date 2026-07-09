# Big Data Assignment 2026



---

## Περιεχόμενα

- [Προαπαιτούμενα](#προαπαιτούμενα)
- [Scripts](#scripts)
- [Εκτέλεση](#εκτέλεση)
- [Αποτελέσματα στο HDFS](#αποτελέσματα-στο-hdfs)

---

## Προαπαιτούμενα
Όλες οι παρακάτω εντολές εκτελούνται μέσα από τον φάκελο `code/assignment/`.
```bash
git clone https://github.com/vgan7/Big-Data-assignment-2026.git
cd ~/bigdata-dsml/code/assignment
source ~/bigdata-env.sh
```

---

## Scripts

| Script | Περιγραφή | Ζητούμενο |
|---|---|---|
| `convert_to_parquet.py` | Μετατροπή CSV datasets σε Parquet | 1 |
| `Q1_df.py` | Query 1 με DataFrame API (no UDF) + CSV | 1, 2 |
| `Q1_df_udf.py` | Query 1 με DataFrame API (UDF) | 2 |
| `Q1_csv.py` | Query 1 με DataFrame API + CSV | 1 |
| `Q1_rdd.py` | Query 1 με RDD API | 2 |
| `Q2_df.py` | Query 2 με DataFrame API | 3 |
| `Q2_sql.py` | Query 2 με Spark SQL | 3 |
| `Q3_df.py` | Query 3 με DataFrame API + join strategies | 4, 6 |
| `Q3_rdd.py` | Query 3 με RDD API | 4 |
| `Q4_df.py` | Query 4 με DataFrame API + join strategies | 5, 6 |
| `Q4_df_scale.py` | Query 4 για κλιμακωσιμότητα | 5 |

---

## Εκτέλεση

### Βήμα 0 — Μετατροπή CSV σε Parquet

Εκτελείται μία φορά πριν από οτιδήποτε άλλο.

```bash
spark-submit convert_to_parquet.py \
  --base-path hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/$DSML_USER
```

---

### Ζητούμενο 1 — Σύγκριση CSV vs Parquet

**2 executors · 1 core · 2 GB**

```bash
# DataFrame + Parquet
spark-submit \
  --conf spark.executor.instances=2 \
  --conf spark.executor.cores=1 \
  --conf spark.executor.memory=2g \
  Q1_df.py --base-path hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/$DSML_USER

# DataFrame + CSV
spark-submit \
  --conf spark.executor.instances=2 \
  --conf spark.executor.cores=1 \
  --conf spark.executor.memory=2g \
  Q1_csv.py --base-path hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/$DSML_USER
```

---

### Ζητούμενο 2 — Query 1

**2 executors · 1 core · 2 GB**

```bash
# DataFrame no UDF
spark-submit \
  --conf spark.executor.instances=2 \
  --conf spark.executor.cores=1 \
  --conf spark.executor.memory=2g \
  Q1_df.py --base-path hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/$DSML_USER

# DataFrame UDF
spark-submit \
  --conf spark.executor.instances=2 \
  --conf spark.executor.cores=1 \
  --conf spark.executor.memory=2g \
  Q1_df_udf.py --base-path hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/$DSML_USER

# RDD
spark-submit \
  --conf spark.executor.instances=2 \
  --conf spark.executor.cores=1 \
  --conf spark.executor.memory=2g \
  Q1_rdd.py --output hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/$DSML_USER/Q1_rdd_result
```

---

### Ζητούμενο 3 — Query 2

**4 executors · 1 core · 2 GB**

```bash
# DataFrame
spark-submit \
  --conf spark.executor.instances=4 \
  --conf spark.executor.cores=1 \
  --conf spark.executor.memory=2g \
  Q2_df.py --base-path hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/$DSML_USER

# SQL
spark-submit \
  --conf spark.executor.instances=4 \
  --conf spark.executor.cores=1 \
  --conf spark.executor.memory=2g \
  Q2_sql.py --base-path hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/$DSML_USER
```

---

### Ζητούμενο 4 — Query 3

**3 executors · 1 core · 2 GB**

```bash
# DataFrame + join strategies
spark-submit \
  --conf spark.executor.instances=3 \
  --conf spark.executor.cores=1 \
  --conf spark.executor.memory=2g \
  Q3_df.py --base-path hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/$DSML_USER

# RDD
spark-submit \
  --conf spark.executor.instances=3 \
  --conf spark.executor.cores=1 \
  --conf spark.executor.memory=2g \
  Q3_rdd.py --output hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/$DSML_USER/Q3_rdd_result
```

---

### Ζητούμενο 5 — Query 4 · Κλιμακωσιμότητα

```bash
# Join strategies
spark-submit \
  --conf spark.executor.instances=2 \
  --conf spark.executor.cores=1 \
  --conf spark.executor.memory=2g \
  Q4_df.py --base-path hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/$DSML_USER

# Κλιμακωσιμότητα
spark-submit \
  --conf spark.executor.instances=2 \
  --conf spark.executor.cores=1 \
  --conf spark.executor.memory=2g \
  Q4_df_scale.py --base-path hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/$DSML_USER
```

---

## Αποτελέσματα στο HDFS

Base path: `hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/vassilisganetsos/`

| Ζητούμενο | Script | Output Path |
|---|---|---|
| 1 | Q1_df.py (Parquet) | `Q1_df_parquet_run1/`, `Q1_df_parquet_run2/`, `Q1_df_parquet_run3/` |
| 1 | Q1_csv.py (CSV) | `Q1_csv_run1/`, `Q1_csv_run2/`, `Q1_csv_run3/` |
| 2 | Q1_df.py | `Q1_df_parquet_run1/`, `Q1_df_parquet_run2/`, `Q1_df_parquet_run3/` |
| 2 | Q1_df_udf.py | `Q1_df_udf_run1/`, `Q1_df_udf_run2/`, `Q1_df_udf_run3/` |
| 2 | Q1_rdd.py | `Q1_rdd_run1/`, `Q1_rdd_run2/`, `Q1_rdd_run3/` |
| 3 | Q2_df.py | `Q2_df_run1/`, `Q2_df_run2/`, `Q2_df_run3/` |
| 3 | Q2_sql.py | `Q2_sql_run1/`, `Q2_sql_run2/`, `Q2_sql_run3/` |
| 4 | Q3_df.py | `Q3_df_run1/`, `Q3_df_run2/`, `Q3_df_run3/` |
| 4 | Q3_rdd.py | `Q3_rdd_run1/`, `Q3_rdd_run2/`, `Q3_rdd_run3/` |
| 5 | Q4_df_scale.py | `Q4_scale_2ex_1c_2g_run1/`, `Q4_scale_2ex_1c_2g_run2/`, `Q4_scale_2ex_1c_2g_run3/`, `Q4_scale_2ex_2c_4g_run1/`, `Q4_scale_2ex_2c_4g_run2/`, `Q4_scale_2ex_2c_4g_run3/`, `Q4_scale_2ex_4c_8g_run1/`, `Q4_scale_2ex_4c_8g_run2/`, `Q4_scale_2ex_4c_8g_run3/`, `Q4_scale_B_4ex_2c_4g_run1/`, `Q4_scale_B_4ex_2c_4g_run2/`, `Q4_scale_B_4ex_2c_4g_run3/`, `Q4_scale_B_8ex_1c_2g_run1/`, `Q4_scale_B_8ex_1c_2g_run2/`, `Q4_scale_B_8ex_1c_2g_run3/` |
| 6 | Q4_df.py | `Q4_df_2ex_1c_2g/` |
