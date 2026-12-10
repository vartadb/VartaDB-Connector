# VartaDB Connector

Official open-source language SDKs, standard database drivers (**JDBC** & **ODBC**), Business Intelligence connectors (**Power BI** & **Tableau**), and Streaming & Orchestration connectors (**Apache Kafka**, **Apache Flink**, **Apache Airflow**) for **[VartaDB](https://github.com/vartadb/VartaDB)**.

All connectors communicate exclusively over the official VartaDB `/v1` HTTP JSON API with **TLS 1.3** enforced by default (`SEC-01`) — plaintext `http://` is rejected for non-loopback hosts.

## Documentation

- **English:** [Connectors Developer Guide & User Manual](docs/CONNECTORS_DEVELOPER_GUIDE.md)
- **Bahasa Indonesia:** [Panduan Developer & User Manual Connector VartaDB](docs/CONNECTORS_DEVELOPER_GUIDE.id.md)

## Included Connectors

### Language SDKs (`sdks/`)
| Language | Location | Highlights |
|---|---|---|
| **Go** | [sdks/go/](sdks/go/README.md) | Zero external dependencies, TLS 1.3 minimum, `X-Varta-Database`, MVCC txns, CDC |
| **Java** | [sdks/java/](sdks/java/README.md) | Java 17+ `HttpClient`, `AutoCloseable` transactions, idempotency lookup, multi-DB |
| **PHP** | [sdks/php/](sdks/php/README.md) | PHP 8.1+ (`ext-curl`, `ext-json`), TLS 1.3, transactions, CDC, multi-DB |
| **C# / .NET 8** | [sdks/dotnet/](sdks/dotnet/README.md) | Native async `VartaClient` + full ADO.NET `VartaDbConnection` provider |
| **Ruby** | [sdks/ruby/](sdks/ruby/README.md) | Stdlib `Net::HTTP` + TLS 1.3, `VartaDB::Transaction`, CDC, multi-DB |
| **C11 & C++17** | [sdks/cpp/](sdks/cpp/README.md) | Portable C11 library + C++17 RAII wrapper (`vartadb::Client` / `Transaction`) |
| **Python** | [sdks/python/](sdks/python/) | Zero external dependencies, TLS 1.3, transactions, idempotency, CDC |
| **TypeScript / JS** | [sdks/typescript/](sdks/typescript/) | Typed `fetch`-based client with `AbortSignal` deadline support |

> Note: The official **Rust** client crate (`varta-client`) lives in the core [VartaDB](https://github.com/vartadb/VartaDB/tree/phase-2.5-validation/crates/varta-client) workspace.

### Standard Database Drivers (`sdks/`)
- **JDBC Type-4 Driver:** [sdks/jdbc/](sdks/jdbc/README.md) (`jdbc:vartadb://host:port/db`, `?` -> `$1` translation, `setAutoCommit(false)`, `setCatalog`)
- **Native ODBC 3.x Driver:** [sdks/odbc/](sdks/odbc/README.md) (C11 shared library + `unixODBC` + `libcurl`)

### Business Intelligence (`connectors/`)
- **Microsoft Power BI:** [connectors/powerbi/](connectors/powerbi/README.md) (Power Query M `.pq` connector + ODBC DSN support)
- **Tableau:** [connectors/tableau/](connectors/tableau/README.md) (Tableau Connector SDK `.taco` manifest + JDBC Type-4 / ODBC)

### Streaming & Orchestration (`connectors/`)
- **Apache Kafka Connect:** [connectors/kafka/](connectors/kafka/README.md) (resumable CDC Source + idempotent transactional Sink)
- **Apache Flink:** [connectors/flink/](connectors/flink/README.md) (checkpoint-capable CDC Source + checkpoint-aligned transactional Sink)
- **Apache Airflow:** [connectors/airflow/](connectors/airflow/README.md) (`VartaDBHook`, `VartaDBQueryOperator`, `VartaDBCdcSensor`)

## License

Apache-2.0 — see [LICENSE](LICENSE).
