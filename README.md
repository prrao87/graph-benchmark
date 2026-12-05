# Graph benchmarks

This repo was originally a benchmark for Kuzu described in this [blog post](https://thedataquarry.com/posts/embedded-db-2/). Since October 2025, Kuzu has been archived and is no longer maintained. Kuzu is now succeeded by a fork, [Ladybug](https://github.com/LadybugDB/ladybug), maintained by @adsharma.

The benchmarks below are updated to compare multi-hop retrieval performance across newer systems like Ladybug, [lance-graph](https://github.com/lance-format/lance-graph),
an open source graph engine built in Rust on top of the Lance format, [lance-csr](https://github.com/hyperdimensionalcomputingai/lance-csr), a fork of lance-graph, [Relate](https://github.com/relatedb/relate), Neo4j's open source embedded graph database written in Rust, and [DuckPGQ](https://duckpgq.org/), a community extension that adds SQL/PGQ graph pattern matching to [DuckDB](https://duckdb.org/).

It does the following:

* Generate an artificial social network dataset, including persons, interests and locations
  * You can scale up the size of the artificial dataset using the scripts provided and test query performance on larger graphs
* Ingest the dataset into several graph systems: Neo4j (community edition), Kuzu, Ladybug, lance-graph, lance-csr, Relate and DuckDB + DuckPGQ
* Run a set of queries that compare the query performance on a suite of queries that involve multi-hop traversals or top-k results with filters and aggregations

## Setup

We use [uv](https://docs.astral.sh/uv/getting-started/installation/) to manage the dependencies.

```sh
# Sync the dependencies locally
uv sync
```
All the dependencies are listed in `pyproject.toml`.

## Dataset

An artificial social network dataset is generated specifically for this exercise, via the [Faker](https://faker.readthedocs.io/en/master/) Python library.

### Graph schema

We'll create an artificial social network dataset of 100K person profiles, and their associated connections per the following schema.

![](./assets/graph-schema.png)

The schema describes the following nodes and relationships, along with properties on each node:
* `Person` node `FOLLOWS` another `Person` node
* `Person` node `LIVES_IN` a `City` node
* `Person` node `HAS_INTEREST` towards an `Interest` node
* `City` node is `CITY_IN` a `State` node
* `State` node is `STATE_IN` a `Country` node

### Generate dataset

A shell script `generate_data.sh` is provided in the root directory of this repo that sequentially runs the Python scripts, generating the data for the nodes and edges for the social network. This is the recommended way to generate the data. A single positional argument is provided to the shell script: The number of person profiles to generate -- this is specified as an integer, as shown below.

```sh
# Generate data with 100K persons and ~2.4M edges
bash generate_data.sh 100000
```
This outputs:
```
Generating 100000 samples of data
Generate 50000 fake female profiles.
Generate 50000 fake male profiles.
Wrote 100000 person nodes to parquet
Obtained 7125 cities from countries: ['US', 'GB', 'CA']
Wrote 7117 cities to parquet
Wrote 273 states to parquet
Wrote 3 countries to parquet
Wrote 41 interests nodes to parquet
Generated 999987 edges in total without self-connections
Generated 500 super nodes for 100000 persons
Wrote 2417738 edges for 100000 persons
Generated residence cities for persons. Top 5 common cities are: Dallas, Portland, Kansas City, Manhattan, Sacramento
Wrote 250067 edges for 100000 persons
Wrote 7117 edges for 7117 cities
Wrote 273 edges for 273 states
```

We are now ready with the benchmark dataset in Parquet format!

> [!NOTE]
> Due to minor differences in RNG across systems, the exact dataset reproduced on your end may be different than the one used for this benchmark. So exact numbers in the query results may not align across runs when the dataset is regenerated, but the larger trends will remain the same, no matter where this is run.

## Ingest the data as a graph

Navigate to the individual directories to see the instructions on how to ingest the data into each graph system.

The generated dataset produces a rich and well-connected graph, a subgraph of which is visualized below. Certain groups of persons form a clique, and some others are central hubs with many connections, and each person can have many interests, but only one primary residence city.

![](./assets/subgraph.png)

## Run the queries

Some sample queries are run in each DB to verify that the data is ingested correctly, and that the results are consistent with one another. The queries are written in Cypher for Neo4j, Kuzu, Ladybug, lance-graph, lance-csr and Relate, and in SQL/PGQ for DuckPGQ.

The following questions are asked of each system:

* **Query 1**: Who are the top 3 most-followed persons?
* **Query 2**: In which city does the most-followed person live?
* **Query 3**: Which 5 cities in a particular country have the lowest average age in the network?
* **Query 4**: How many persons between ages 30-40 are there in each country?
* **Query 5**: How many men in London, United Kingdom have an interest in fine dining?
* **Query 6**: Which city has the maximum number of women that like Tennis?
* **Query 7**: Which U.S. state has the maximum number of persons between the age 23-30 who enjoy photography?
* **Query 8**: How many second-degree paths exist in the graph?
* **Query 9**: How many paths exist in the graph through persons age 50 to persons above age 25?

## High-level results

All numbers below are the mean latency over multiple `pytest-benchmark` rounds, with the speedup relative to Neo4j shown in parentheses. They were run on the following machine:

| Component | Details |
| --- | --- |
| Machine | MacBook Pro (Mac17,2) |
| Chip | Apple M5, 10-core CPU (4 performance + 6 efficiency cores) |
| Memory | 24 GB |
| OS | macOS 27.2.1 |
| Python | 3.13.14 (via `uv`) |
| Neo4j | 2026.10.2 community edition, in Docker 29.9.3 (2 GB page cache, 2–4 GB heap) |
| Embedded systems | Kuzu 0.11.3, Ladybug 0.22.3, lance-graph 0.5.4, lance-csr 0.15.0, Relate 1.4.0, DuckDB 2.0.1 + DuckPGQ (`7e300af5`) |

| Query | neo4j-2026.10.2 (ms) | kuzu-0.11.3 (ms) | ladybug-0.22.3 (ms) | lance-csr-0.15.0 (ms) | lance-graph-0.5.4 (ms) | relate-1.4.0 (ms) | duckpgq-2.0.1 (ms) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| q1 | 1301.5ms | 126.4ms (10.3x) | 44.6ms (29.2x) | 7.5ms (174.5x) | 22.9ms (56.9x) | 364.8ms (3.6x) | 9.5ms (136.6x) |
| q2 | 408.6ms | 200.3ms (2.0x) | 62.8ms (6.5x) | 12.3ms (33.2x) | 45.6ms (9.0x) | 972.4ms (0.4x) | 3.9ms (105.4x) |
| q3 | 29.7ms | 13.3ms (2.2x) | 4.6ms (6.5x) | 2.7ms (11.0x) | 6.0ms (5.0x) | 66.1ms (0.4x) | 3.8ms (7.7x) |
| q4 | 27.1ms | 21.6ms (1.3x) | 19.2ms (1.4x) | 1.5ms (17.5x) | 4.1ms (6.6x) | 61.9ms (0.4x) | 2.1ms (13.0x) |
| q5 | 6.9ms | 3.9ms (1.8x) | 0.8ms (8.3x) | 1.6ms (4.3x) | 4.0ms (1.7x) | 8.1ms (0.9x) | 1.9ms (3.7x) |
| q6 | 14.2ms | 5.5ms (2.6x) | 6.5ms (2.2x) | 1.8ms (7.7x) | 4.6ms (3.1x) | 7.7ms (1.8x) | 2.3ms (6.3x) |
| q7 | 79.5ms | 3.9ms (20.6x) | 11.2ms (7.1x) | 3.6ms (22.1x) | 5.5ms (14.4x) | 70.4ms (1.1x) | 2.3ms (34.4x) |
| q8 | 2607.3ms | 5.5ms (475.6x) | 9.5ms (273.2x) | 13.1ms (199.2x) | 114.5ms (22.8x) | 257.0ms (10.1x) | 2.2ms (1186.5x) |
| q9 | 2805.4ms | 82.7ms (33.9x) | 41.5ms (67.6x) | 12.3ms (228.3x) | 93.6ms (30.0x) | 236.6ms (11.9x) | 35.9ms (78.1x) |

![](./results/benchmark_plot.png)

> 🔥 The n-hop path-finding queries (8 and 9) in Kuzu/Ladybug benefit from hybrid joins (WCOJ + binary) and factorization, which are query processing innovations described in the [Kùzu research paper](https://www.cidrdb.org/cidr2023/papers/p48-jin.pdf).

> [!NOTE]
> - lance-csr and lance-graph: in-memory Arrow tables, loaded before the timed queries
> - lance-csr runs with its experimental CSR index (`use_csr=True`), also built before the timed queries
> - Kuzu/Ladybug: CSR adjacency lists on disk, as part of the storage format
> - Relate: in-process, store opened read-only and loaded into memory before the timed queries

## Explanation of results

See the [results](./results/) directory for an explanation of query results, and the script used to generate the plot.

### Ideas for future work

#### Scale up the dataset

You can attempt to generate a much larger artificial dataset of ~100M nodes and ~2.5B edges, and see how the performance compares across these different systems, if you're interested.

```sh
# Generate data with 100M persons and ~2.5B edges (WARNING: takes a long time in Python!)
bash generate_data.sh 100000000
```

Python is really slow to generate data of that scale. [Here's an example](https://github.com/thedataquarry/rustinpieces/tree/main/src/mock_data) of using Rust and the `fake-rs` crate to do this much faster.

#### Relationship property aggregation

The queries 1-9 in this benchmark are all on node properties. You can add relationship properties in the dataset
to see how the two DBs compare when aggregating on them. For example, add a `since` date property on the
`Follows` edges to run filter queries on how long a person has been following another person.
