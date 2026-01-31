================================================================================
TITLE: HYBRID END-TO-END DATA PIPELINE (BATCH & STREAMING)
ARCHITECT: [Naϊm]
TECHNOLOGY STACK: Linux, Apache Spark (PySpark), PostgreSQL, Netcat, Java/Python
================================================================================

1. SOLUTION DESIGN & ARCHITECTURE
--------------------------------------------------------------------------------
The system implements a "Lambda-Lite" architecture designed to ingest, process, 
and persist data from disparate sources into a centralized Data Warehouse. 

- BATCH LAYER: Processes high-volume historical CSV data using Spark's 
  distributed processing capabilities.
- STREAMING LAYER: Handles real-time event ingestion via a TCP/IP Socket 
  (Netcat), providing low-latency data availability for immediate analysis.
- PERSISTENCE LAYER: A relational PostgreSQL instance serving as the Gold-Standard 
  Data Warehouse for downstream business intelligence.



2. DATA MODEL (WAREHOUSE SCHEMA)
--------------------------------------------------------------------------------
The warehouse utilizes a structured schema to ensure transactional integrity. 
The pipeline dynamically calculates analytical fields during the "Transform" 
phase of the ETL process.

Table Name: staging_sales
+--------------+------------------+--------------------------------------------+
| Column Name  | Data Type        | Description                                |
+--------------+------------------+--------------------------------------------+
| event_id     | INTEGER (PK)     | Unique Transaction Identifier              |
| product      | VARCHAR(255)     | Product Description                        |
| quantity     | INTEGER          | Units per transaction                      |
| price        | DOUBLE PRECISION | Unit Price                                 |
| total_amount | DOUBLE PRECISION | Calculated Enrichment: (Price * Quantity)  |
+--------------+------------------+--------------------------------------------+

3. TECHNICAL IMPLEMENTATION DETAILS
--------------------------------------------------------------------------------
A. REAL-TIME STREAMING INGESTION
- Source: Raw JSON objects pushed via Netcat (Port 9999).
- Engine: Spark Structured Streaming with Schema-on-Read validation.
- Checkpointing: Enabled via /tmp/checkpoints/ to ensure fault-tolerance and 
  exactly-once processing semantics.
- Sink: Custom foreachBatch() logic to manage JDBC connection pooling and 
  writing to PostgreSQL.

B. BATCH ETL PROCESSING
- Source: Local CSV filesystem.
- Transform: Type casting, data normalization, and schema alignment.
- Sink: JDBC Batch Write mode to PostgreSQL for high-throughput persistence.



4. SYSTEM REVIEW & OPTIMIZATION PROPOSALS
--------------------------------------------------------------------------------
While the current implementation is stable, the following optimizations are 
proposed for production scaling:

- ERROR HANDLING (DEAD LETTER QUEUE): 
  Implement a validation layer to intercept NULL values or malformed JSON strings. 
  Non-compliant data should be diverted to a "Dead Letter" file for auditing 
  rather than causing pipeline stalls.

- IDEMPOTENCY & DEDUPLICATION: 
  Implement 'UPSERT' (ON CONFLICT) logic at the database level to ensure data 
  consistency in the event of Spark job retries or network latencies.

- WATERMARKING: 
  Incorporate event-time watermarking to allow the engine to manage stateful 
  aggregation and handle data that arrives out of order.

5. DEPLOYMENT STEPS (LINUX)
--------------------------------------------------------------------------------
1. Initialize the Target Warehouse: 
   psql -U [user] -d db -f create_tables.sql

2. Launch the Ingestion Socket:
   nc -lk 9999

3. Execute the Processing Engine:
   spark-submit --packages org.postgresql:postgresql:42.7.3 stream_ingest.py

4. Verify Persistence:
   SELECT * FROM staging_sales ORDER BY event_id DESC;

================================================================================
END OF DOCUMENT
================================================================================

## Author
Naïm
