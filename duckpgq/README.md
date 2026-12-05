# DuckPGQ graph

This section describes how to build and query a graph of the social network data in [DuckDB](https://duckdb.org/) using the [DuckPGQ](https://duckpgq.org/) community extension. DuckPGQ adds SQL/PGQ (the graph query extension of the SQL:2023 standard) to DuckDB, so the graph is declared as a *property graph* over regular DuckDB tables and queried with `GRAPH_TABLE (... MATCH ...)` clauses embedded in SQL.

> [!NOTE]
> All timing numbers shown below are on an M5 MacBook Pro (10-core CPU: 4 performance + 6 efficiency cores) with 24 GB of RAM, running macOS 27.2.1, using DuckDB 2.0.1 and the DuckPGQ community extension (`7e300af5`).

## Setup

DuckDB is an embedded database, so there is no server to run. The `duckdb` Python package is part of the project dependencies (`uv sync`), and the DuckPGQ extension is installed from the DuckDB community extension repository the first time the scripts run:

```sql
INSTALL duckpgq FROM community;
LOAD duckpgq;
SET active_grammar_extensions = ['duckpgq'];
```

### Using a locally built DuckPGQ

To benchmark a locally built extension (for example from DuckPGQ's `main` branch), point the `DUCKPGQ_EXTENSION_PATH` environment variable at the `duckpgq.duckdb_extension` binary. The scripts then `LOAD` it directly (with `allow_unsigned_extensions` enabled) instead of installing the community build. The installed `duckdb` Python package must match the DuckDB version the extension was built against.

```sh
DUCKPGQ_EXTENSION_PATH=/path/to/duckpgq.duckdb_extension uv run query.py
```

## Build graph

The script `build_graph.py` reads the Parquet node/edge files under `data/output` into DuckDB tables and declares a property graph named `social_network` on top of them. The edge files use `from`/`to` as column names, which are reserved words in SQL, so they are renamed to `src`/`dst` during ingestion.

```sh
uv run build_graph.py
```

The property graph definition looks like this:

```sql
CREATE PROPERTY GRAPH social_network
VERTEX TABLES (Person, City, State, Country, Interest)
EDGE TABLES (
    Follows     SOURCE KEY (src) REFERENCES Person (id) DESTINATION KEY (dst) REFERENCES Person (id)   LABEL Follows,
    LivesIn     SOURCE KEY (src) REFERENCES Person (id) DESTINATION KEY (dst) REFERENCES City (id)     LABEL LivesIn,
    HasInterest SOURCE KEY (src) REFERENCES Person (id) DESTINATION KEY (dst) REFERENCES Interest (id) LABEL HasInterest,
    CityIn      SOURCE KEY (src) REFERENCES City (id)   DESTINATION KEY (dst) REFERENCES State (id)    LABEL CityIn,
    StateIn     SOURCE KEY (src) REFERENCES State (id)  DESTINATION KEY (dst) REFERENCES Country (id)  LABEL StateIn
);
```

## Ingestion performance

The numbers shown below are for when we ingest 100K person nodes, ~10K location nodes and ~2.4M edges into the graph. DuckDB reads the Parquet files directly, so ingestion is very fast.

```bash
# Graph has 100K nodes and ~2.4M edges
$ uv run build_graph.py
Nodes loaded in 0.0376s
Edges loaded in 0.0284s
Created property graph 'social_network'
Successfully loaded nodes and edges into DuckDB
```

## Query graph

The script `query.py` contains a suite of queries that can be run to benchmark various aspects of the DB's performance. The queries are the same as the Cypher queries used for the other systems, translated to SQL/PGQ.

```sh
uv run query.py
```

A few notes on the translation:

* The pattern inside `GRAPH_TABLE` returns a table via the `COLUMNS (...)` clause. Aggregations, `ORDER BY` and `LIMIT` are expressed in the surrounding SQL.
* DuckPGQ currently requires every edge pattern to bind a variable, so `-[:Follows]->` is written as `-[f:Follows]->`.
* Prepared-statement parameters (`$param`) are not yet supported inside `GRAPH_TABLE` clauses, so query parameters are passed as DuckDB session variables (`SET VARIABLE` + `getvariable()`). The values are constant-folded during planning, so filters are pushed down into the scans as if they were literals.

### Results
```
Query 1:
 
        SELECT personID, name, count(*) AS numFollowers
        FROM GRAPH_TABLE (social_network
            MATCH (follower:Person)-[f:Follows]->(person:Person)
            COLUMNS (person.id AS personID, person.name AS name)
        )
        GROUP BY personID, name
        ORDER BY numFollowers DESC LIMIT 3;
    
Top 3 most-followed persons:
shape: (3, 3)
┌──────────┬─────────────────┬──────────────┐
│ personID ┆ name            ┆ numFollowers │
│ ---      ┆ ---             ┆ ---          │
│ i64      ┆ str             ┆ i64          │
╞══════════╪═════════════════╪══════════════╡
│ 85723    ┆ Katherine Ewing ┆ 4998         │
│ 68753    ┆ Devon Pineda    ┆ 4985         │
│ 54696    ┆ Dakota Lawrence ┆ 4976         │
└──────────┴─────────────────┴──────────────┘

Query 2:
 
        WITH most_followed AS (
            SELECT personID, count(*) AS numFollowers
            FROM GRAPH_TABLE (social_network
                MATCH (follower:Person)-[f:Follows]->(person:Person)
                COLUMNS (person.id AS personID)
            )
            GROUP BY personID
            ORDER BY numFollowers DESC LIMIT 1
        )
        SELECT name, numFollowers, city, state, country
        FROM GRAPH_TABLE (social_network
            MATCH (person:Person)-[l:LivesIn]->(city:City)
            COLUMNS (
                person.id AS personID,
                person.name AS name,
                city.city AS city,
                city.state AS state,
                city.country AS country
            )
        )
        JOIN most_followed USING (personID);
    
City in which most-followed person lives:
shape: (1, 5)
┌─────────────────┬──────────────┬────────┬───────┬───────────────┐
│ name            ┆ numFollowers ┆ city   ┆ state ┆ country       │
│ ---             ┆ ---          ┆ ---    ┆ ---   ┆ ---           │
│ str             ┆ i64          ┆ str    ┆ str   ┆ str           │
╞═════════════════╪══════════════╪════════╪═══════╪═══════════════╡
│ Katherine Ewing ┆ 4998         ┆ Austin ┆ Texas ┆ United States │
└─────────────────┴──────────────┴────────┴───────┴───────────────┘

Query 3:
 
        SELECT city, avg(age) AS averageAge
        FROM GRAPH_TABLE (social_network
            MATCH (p:Person)-[l:LivesIn]->(c:City)-[ci:CityIn]->(s:State)-[si:StateIn]->(co:Country)
            WHERE co.country = getvariable('country')
            COLUMNS (c.city AS city, p.age AS age)
        )
        GROUP BY city
        ORDER BY averageAge LIMIT 5;
    
Cities with lowest average age in United States:
shape: (5, 2)
┌─────────────┬────────────┐
│ city        ┆ averageAge │
│ ---         ┆ ---        │
│ str         ┆ f64        │
╞═════════════╪════════════╡
│ Seattle     ┆ 40.386619  │
│ Dallas      ┆ 40.438012  │
│ Kansas City ┆ 40.492504  │
│ Miami       ┆ 40.499395  │
│ Austin      ┆ 40.509249  │
└─────────────┴────────────┘

Query 4:
 
        SELECT countries, count(*) AS personCounts
        FROM GRAPH_TABLE (social_network
            MATCH (p:Person)-[l:LivesIn]->(ci:City)-[cin:CityIn]->(s:State)-[sin:StateIn]->(country:Country)
            WHERE p.age >= getvariable('age_lower') AND p.age <= getvariable('age_upper')
            COLUMNS (country.country AS countries)
        )
        GROUP BY countries
        ORDER BY personCounts DESC LIMIT 3;
    
Persons between ages 30-40 in each country:
shape: (3, 2)
┌────────────────┬──────────────┐
│ countries      ┆ personCounts │
│ ---            ┆ ---          │
│ str            ┆ i64          │
╞════════════════╪══════════════╡
│ United States  ┆ 30741        │
│ Canada         ┆ 2976         │
│ United Kingdom ┆ 1864         │
└────────────────┴──────────────┘

Query 5:
 
        SELECT count(*) AS numPersons
        FROM GRAPH_TABLE (social_network
            MATCH (p:Person)-[h:HasInterest]->(i:Interest), (p:Person)-[l:LivesIn]->(c:City)
            WHERE i.interest = getvariable('interest')
              AND p.gender = getvariable('gender')
              AND c.city = getvariable('city') AND c.country = getvariable('country')
            COLUMNS (p.id AS personID)
        );
    
Number of male users in London, United Kingdom who have an interest in Fine Dining:
shape: (1, 1)
┌────────────┐
│ numPersons │
│ ---        │
│ i64        │
╞════════════╡
│ 48         │
└────────────┘

Query 6:
 
        SELECT count(*) AS numPersons, city, country
        FROM GRAPH_TABLE (social_network
            MATCH (p:Person)-[h:HasInterest]->(i:Interest), (p:Person)-[l:LivesIn]->(c:City)
            WHERE i.interest = getvariable('interest')
              AND p.gender = getvariable('gender')
            COLUMNS (c.city AS city, c.country AS country)
        )
        GROUP BY city, country
        ORDER BY numPersons DESC LIMIT 5;
    
City with the most female users who have an interest in Tennis:
shape: (5, 3)
┌────────────┬─────────────┬────────────────┐
│ numPersons ┆ city        ┆ country        │
│ ---        ┆ ---         ┆ ---            │
│ i64        ┆ str         ┆ str            │
╞════════════╪═════════════╪════════════════╡
│ 77         ┆ Birmingham  ┆ United Kingdom │
│ 67         ┆ Charlotte   ┆ United States  │
│ 67         ┆ Kansas City ┆ United States  │
│ 65         ┆ Montreal    ┆ Canada         │
│ 65         ┆ Portland    ┆ United States  │
└────────────┴─────────────┴────────────────┘

Query 7:
 
        SELECT count(*) AS numPersons, state, country
        FROM GRAPH_TABLE (social_network
            MATCH (p:Person)-[l:LivesIn]->(c:City)-[ci:CityIn]->(s:State), (p:Person)-[h:HasInterest]->(i:Interest)
            WHERE p.age >= getvariable('age_lower') AND p.age <= getvariable('age_upper')
              AND s.country = getvariable('country')
              AND i.interest = getvariable('interest')
            COLUMNS (s.state AS state, s.country AS country)
        )
        GROUP BY state, country
        ORDER BY numPersons DESC LIMIT 1;
    

        State in United States with the most users between ages 23-30 who have an interest in Photography:
shape: (1, 3)
┌────────────┬────────────┬───────────────┐
│ numPersons ┆ state      ┆ country       │
│ ---        ┆ ---        ┆ ---           │
│ i64        ┆ str        ┆ str           │
╞════════════╪════════════╪═══════════════╡
│ 117        ┆ California ┆ United States │
└────────────┴────────────┴───────────────┘
        

Query 8:
 
        SELECT count(*) AS numPaths
        FROM GRAPH_TABLE (social_network
            MATCH (a:Person)-[r1:Follows]->(b:Person)-[r2:Follows]->(c:Person)
            COLUMNS (a.id AS personID)
        );
    

        Number of second-degree paths:
shape: (1, 1)
┌──────────┐
│ numPaths │
│ ---      │
│ i64      │
╞══════════╡
│ 58431994 │
└──────────┘
        

Query 9:
 
        SELECT count(*) AS numPaths
        FROM GRAPH_TABLE (social_network
            MATCH (a:Person)-[r1:Follows]->(b:Person)-[r2:Follows]->(c:Person)
            WHERE b.age < getvariable('age_1') AND c.age > getvariable('age_2')
            COLUMNS (a.id AS personID)
        );
    

        Number of paths through persons below 50 to persons above 25:
shape: (1, 1)
┌──────────┐
│ numPaths │
│ ---      │
│ i64      │
╞══════════╡
│ 45362926 │
└──────────┘
        
Queries completed in 0.1176s
```

## Query performance

```sh
$ uv run pytest benchmark_query.py --benchmark-min-rounds=5 --benchmark-warmup-iterations=5 --benchmark-disable-gc --benchmark-sort=fullname
============================= test session starts ==============================
platform darwin -- Python 3.13.14, pytest-9.0.2, pluggy-1.6.0
benchmark: 5.2.3 (defaults: timer=time.perf_counter disable_gc=True min_rounds=5 min_time=0.000005 max_time=1.0 calibration_precision=10 warmup=False warmup_iterations=5)
rootdir: /Users/prrao/code/graph-benchmark
configfile: pyproject.toml
plugins: anyio-4.12.1, benchmark-5.2.3, asyncio-1.3.0, Faker-40.1.2
asyncio: mode=Mode.STRICT, debug=False, asyncio_default_fixture_loop_scope=None, asyncio_default_test_loop_scope=function
collected 9 items

benchmark_query.py .........                                             [100%]


----------------------------------------------------------------------------------- benchmark: 9 tests -----------------------------------------------------------------------------------
Name (time in ms)             Min                Max               Mean            StdDev             Median               IQR            Outliers       OPS            Rounds  Iterations
------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
test_benchmark_query1      9.2915 (5.37)     10.2068 (4.71)      9.5291 (5.11)     0.1957 (5.38)      9.4847 (5.10)     0.1068 (2.48)          2;1  104.9422 (0.20)         18           1
test_benchmark_query2      3.7324 (2.16)      4.2020 (1.94)      3.8785 (2.08)     0.0725 (1.99)      3.8679 (2.08)     0.0719 (1.67)        51;15  257.8347 (0.48)        220           1
test_benchmark_query3      3.6489 (2.11)      4.2551 (1.96)      3.8377 (2.06)     0.0844 (2.32)      3.8348 (2.06)     0.0992 (2.30)         56;7  260.5711 (0.49)        225           1
test_benchmark_query4      1.9951 (1.15)      2.3814 (1.10)      2.0778 (1.11)     0.0364 (1.0)       2.0739 (1.12)     0.0431 (1.0)         103;6  481.2744 (0.90)        429           1
test_benchmark_query5      1.7317 (1.0)       2.1689 (1.0)       1.8652 (1.0)      0.0469 (1.29)      1.8590 (1.0)      0.0537 (1.25)       105;11  536.1371 (1.0)         475           1
test_benchmark_query6      2.1123 (1.22)      2.6327 (1.21)      2.2512 (1.21)     0.0573 (1.58)      2.2439 (1.21)     0.0564 (1.31)        78;17  444.2071 (0.83)        405           1
test_benchmark_query7      2.2009 (1.27)      2.4935 (1.15)      2.3130 (1.24)     0.0510 (1.40)      2.3133 (1.24)     0.0688 (1.60)        128;2  432.3301 (0.81)        402           1
test_benchmark_query8      1.9717 (1.14)      3.0026 (1.38)      2.1975 (1.18)     0.1442 (3.97)      2.1752 (1.17)     0.1738 (4.03)         98;8  455.0539 (0.85)        349           1
test_benchmark_query9     34.6895 (20.03)    40.4417 (18.65)    35.9002 (19.25)    1.2324 (33.89)    35.4889 (19.09)    0.9190 (21.33)         4;2   27.8550 (0.05)         27           1
------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

Legend:
  Outliers: 1 Standard Deviation from Mean; 1.5 IQR (InterQuartile Range) from 1st Quartile and 3rd Quartile.
  OPS: Operations Per Second, computed as 1 / Mean
============================== 9 passed in 8.57s ===============================
```
