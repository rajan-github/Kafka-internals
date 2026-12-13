### Package: org.apache.kafka.common.record.internal
### Source: Record.java

## 1. Role
`Record` defines a common abstraction of Kafka log record. 
It exposes the record metadata and payload access without requiring consumers to understand the underlying record serialization format. 

It doesn't define how records are serialized, stored, compressed, or replicated. 

## 2. Architectural position

`Record` sits at the record abstraction layer of Kafka's storage algorithm. 

Its purpose is to provide a consistent API to components that need to inspect records, regardless of the underlying record format. 

Conceptually:

![alt text](images/record.png)

The key architectural idea is that consumers can work against the `Record` contract rather than coupling themselves to a particular binary representation. 

## 3. Key collaborators

| Collaborator | Relationship |
|---|---|
| DefaultRecord | Implements the record contract for magic 2+ |
| Header | Represents record metadata headers |
| ByteBuffer | Provides access to key/value payloads |
| TimestampType | Supports timestamp semantics for legacy formats |   

## 4. Important API methods

| Method | Responsibility |
|---|---|
| `offset()` | Returns the record's absolute log offset |
| `sequence()` | Returns producer sequence number |
| `timestamp()` | Returns record timestamp |
| `sizeInBytes()` | Returns serialized record size |
| `key()` / `value()` | Exposes record payloads |
| `keySize()` / `valueSize()` | Returns payload sizes |
| `headers()` | Returns record headers |
| `ensureValid()` | Validates record integrity |
| `hasMagic()` | Checks record-format compatibility |
| `isCompressed()` | Exposes legacy record compression semantics |
| `hasTimestampType()` | Exposes legacy timestamp-type semantics |

## 5. Important Invariants and Gochas
* A key can be null independently of the value. 
* A value can be null independently of the key.
* `keySize()` and `valueSize()` return -1 for null payloads.
* An empty payload and null payload are different: 
  * Null: No payload(`null`).
  * Empty: payload exists but has zero bytes.
* Headers are part of record abstraction.
* Compression is not necessarily a record level property. In magic 2+, compression is handled at the record-batch level. 
* Checksum validation is format-dependent. Don't assume every implementation performs validation inside `ensureValid()`.

## 6. Threading/Lifecycle
* Interface defines no synchornization or thread safety guarantees.
* It identifies no resource lifecycle. 
* Implementations determine how payload memory is managed and exposed. 

## 7. Contribution guidance
When modifying this interface:
* Consider all implementations, not just `DefaultRecord`
* Check whether the change affects both legacy and modern record formats.
* Check consumers of the interface, especially serialization, storage, and fetch paths. 
* Add tests for null versus empty payloads where relevant. 


## 8. Related Notes
* [DefaultRecord]()
* [DefaultRecordBatch]()
* [RecordBinaryFormat]()
* [Produce-flow]()
* [Fetch-flow]()



