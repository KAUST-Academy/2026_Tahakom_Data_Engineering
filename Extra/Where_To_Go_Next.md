# Where to go next

KAUST Academy · Advanced Data Engineering. The five days end here; the platform you ran does not.

## Read

- [Designing Data-Intensive Applications](https://dataintensive.net/): Kleppmann and Riccomini, 2nd edition, O'Reilly, 2026. The ideas under all five days.
- Fundamentals of Data Engineering: Reis and Housley, O'Reilly, 2022. The lifecycle this course is drawn on.
- [The Data Warehouse Toolkit](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/books/data-warehouse-dw-toolkit/): Kimball and Ross, 3rd edition, Wiley, 2013. Grain, facts, dimensions and history.

## Day 1: a query costs what it has to read

- [PostgreSQL: using EXPLAIN](https://www.postgresql.org/docs/current/using-explain.html): read the plan before changing anything.
- [Apache Parquet file format](https://parquet.apache.org/docs/file-format/): what lets a reader skip.
- [Trino: cost in EXPLAIN](https://trino.io/docs/current/optimizer/cost-in-explain.html): the planner's estimates, before you run.
- [Spark SQL performance tuning](https://spark.apache.org/docs/latest/sql-performance-tuning.html): adaptive execution, joins and skew.

## Day 2: a cheap test first, the exact one after

- [Neo4j GraphAcademy](https://graphacademy.neo4j.com/): free courses, starting with Cypher.
- [Apache Kafka documentation](https://kafka.apache.org/documentation/): partitions, consumer groups, delivery.
- [Flink: timely stream processing](https://nightlies.apache.org/flink/flink-docs-stable/docs/concepts/time/): event time and watermarks.
- [PostGIS](https://postgis.net/documentation/) and [Apache Sedona](https://sedona.apache.org/): spatial indexes, on one machine and on many.

## Day 3: a rerun must not change the answer

- [Airflow best practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html): tasks that are safe to rerun.
- [Debezium for PostgreSQL](https://debezium.io/documentation/reference/stable/connectors/postgresql.html): snapshots, the log, deletes.
- [Apache Iceberg specification](https://iceberg.apache.org/spec/): the metadata tree in full.
- [Delta Lake documentation](https://docs.delta.io/): the other table format you are likely to meet.

## Day 4: isolation holds only if every path is tested

- [FinOps Framework](https://www.finops.org/framework/): who pays for what, and unit cost.
- [Trino: EXPLAIN ANALYZE](https://trino.io/docs/current/sql/explain-analyze.html): where a query's time went.
- [PostgreSQL row security](https://www.postgresql.org/docs/current/ddl-rowsecurity.html): including who bypasses it.
- [OpenLineage](https://openlineage.io/docs/): the events behind a lineage graph.

## Day 5: a green run is not fresh data

- [Open Data Contract Standard](https://bitol-io.github.io/open-data-contract-standard/latest/): the format of the course's contracts.
- [Google SRE Workbook: alerting on SLOs](https://sre.google/workbook/alerting-on-slos/): why two windows.
- [Feast: point-in-time joins](https://docs.feast.dev/getting-started/concepts/point-in-time-joins): features without leakage.
- [pgvector](https://github.com/pgvector/pgvector): index settings, recall and filtering.
- [Ragas](https://docs.ragas.io/en/stable/): measuring retrieval and answers.

## Join

- [DataTalks.Club](https://datatalks.club/): free courses and a community of data engineers.
- [Apache Airflow community](https://airflow.apache.org/community/): mailing lists and Slack.
- [Apache Iceberg community](https://iceberg.apache.org/community/): where the format is discussed.
- [FinOps community](https://www.finops.org/community/): practitioners comparing what a platform costs.

## Keep going

Keep the lab kit, `Labs.zip` on the course site. It is the whole platform on one laptop: rerun a lab, raise the data volume, break a service and watch what tells you.
