### Package: org.apache.kafka.common.record.internal
### Source: RecordBatch.java

## 1. Role
`RecordBatch` defines the common abstraction for a batch of Kafka records. 
A record of the batch is the fundamental unit used by Kafka's log storage and record processing architecture. it groups one or more records together with shared metadata such as: 
* Base and last offsets
* Timestamp information
* Producer identity and sequence numbers 
* Compression configuration
* Transactional and control-batch attributes
* Checksum and record format version

The interface provides a common contract for inspecting, validating, iterating over and writing record batches without requiring callers to understand their underlying binary representation. 

An important distinction is that Kafka does not always store records as independent serialized messages. Modern Kafka record formats organize into batches, allowing metadata and processing overhead to be shared across multiple records.

`RecordBatch` interface doesn't define layout for actual serialization and deompression algorithms. That solely depends on its implementations.

## 2. Architectural position

`RecordBatch` sits between the serialized record representation and the higher-level Kafka log processing components. 

It provides an abstraction over the physical representation of records in Kafka's log. 
```
                 Producer
                    |
                    v
             RecordAccumulator
                    |
                    v
             ProducerBatch
                    |
                    v
             RecordBatch
                    |
          +---------+---------+
          |                   |
          v                   v
     Record Metadata     Record Payloads
          |                   |
          +---------+---------+
                    |
                    v
             Kafka Log Layer
                    |
          +---------+---------+
          |                   |
          v                   v
       LogSegment          Fetch Path
          |                   |
          v                   v
      Disk Storage        Consumer
```
`Record` Represents an individual Kafka record and its metadata/payload.

`RecordBatch` Represents a collection of records together with shared batch-level metadata.

Kafka has evolved its record representation through different magic versions. 

| Magic Version | Format Characteristics |
|---|---|
| V0 | Legacy message format. A batch without compression contains one record. No timestamp support. |
| V1 | Legacy message format with timestamp support. A batch without compression contains one record. |
| V2 | Modern record-batch format. Multiple records are supported regardless of compression. Includes producer, transaction, and batch-level metadata. |

The interface exposes these versions through:
```
byte MAGIC_VALUE_V0 = 0;
byte MAGIC_VALUE_V1 = 1;
byte MAGIC_VALUE_V2 = 2;

byte CURRENT_MAGIC_VALUE = MAGIC_VALUE_V2;
```
The magic value determines how the underlying record batch must be interpreted.

### Implementations and concrete representations
The interface hides the differences between legacy and modern record formats. 

Important related implementations and representations include:

| Class / Component | Responsibility |
|---|---|
| AbstractLegacyRecordBatch | Provides common behavior for legacy record batches |
| LegacyRecord | Represents an individual legacy-format record |
| DefaultRecordBatch | Implements the modern V2 record-batch format |
| DefaultRecord | Represents an individual modern-format record |
| MemoryRecords | Represents a collection of record batches in memory |
| FileRecords | Provides access to records stored in log files |

The key architectural idea is that log-processing components can operate on the RecordBatch contract instead of directly depending on the underlying binary format. 

## 3. Key Collaborators
| Collaborator | Relationship |
|---|---|
| Record | Represents individual records contained in a batch |
| TimestampType | Defines whether timestamps represent create time or log append time |
| CompressionType | Identifies the compression algorithm used for the batch |
| BufferSupplier | Supplies reusable buffers for record decompression |
| CloseableIterator\<Record\> | Provides resource-aware iteration over records |
| ByteBuffer | Provides the memory representation used when writing batches |
| Records | Provides shared record-related constants and abstractions |
| ProducerStateManager | Maintains producer sequence and batch metadata for idempotence and duplicate detection |
| LogValidator | Validates and potentially converts incoming record batches |
| LogSegment | Stores and retrieves batches as part of Kafka's log |
| UnifiedLog | Coordinates log-level operations involving record batches |
| RecordAccumulator | Groups producer records into batches before transmission |

### 3.1 Producer related metadata
Modern record batches contain producer related information
* producerId
* producerEpoch
* baseSequence
* lastSequence

These fields support Kafka's idempotent production mechanism. 

The producer Id identifies the producer, epoch identifies its current producer session, and sequence numbers identify the ordering of records produced within a partition. 

The batch level metadata allows the broker to detect duplicate produce requests and reject out of order sequence. 

## 4. Important API methods
The interface exposes several groups of methods each responsible for a different aspect of a record-batching processing. 

### 4.1 Format and offsets
| Method | Responsibility |
|---|---|
| `magic()` | Returns the record format version |
| `baseOffset()` | Returns the original batch's base offset |
| `lastOffset()` | Returns the original batch's last offset |
| `nextOffset()` | Returns the offset immediately after the batch |

**Note:** Kafka log compaction can remove individual records without changing the original batch offset range. 
```
Original:
100 -> A
101 -> B
102 -> C
103 -> D

After compaction:
100 -> A
103 -> D

Batch metadata:
baseOffset = 100
lastOffset = 103
nextOffset = 104
```
The batch offset describe the original batch, not necessarily the first and last records currently present. 
Also, `baseOffset()` can require deep iteration for V0 and V1. `lastOffset()` is generally more efficient across formats.

### 4.2 Timestamps
| Method | Responsibility |
|---|---|
| `maxTimestamp()` | Returns the maximum timestamp or batch log append time |
| `timestampType()` | Returns the timestamp type |
| `offsetOfMaxTimestamp(int)` | Finds the offset of the first record with the maximum timestamp |
| `NO_TIMESTAMP` | Represents an absent timestamp |

Kafka supports two timestamps types:
* CREATE_TIME: Timestamp assigned by the producer.
* LOG_APPEND_TIME: Timestamp assigned when the broker appends the batch. 

`offsetOfMaxTimestamp()` iterates through records to find the first record matching the batch's maximum timestamp. 

Important behaviour:
* Returns the earliest offset if multiple records share the same timestamp. 
* Returns `Optional.empty()` for V0.
* Uses streaming iteration
* Enforces the supplied maximum record body size.

### 4.3 Producer metadata and idempotence
| Method | Responsibility |
|---|---|
| `producerId()` | Returns the producer ID |
| `producerEpoch()` | Returns the producer epoch |
| `hasProducerId()` | Checks whether producer identity exists |
| `baseSequence()` | Returns the first sequence number |
| `lastSequence()` | Returns the last sequence number |

These fields supports Kafka's idempotent producer mechanism. 
Example:
```
Producer ID: 42
Producer Epoch: 3

Record A -> Sequence 10
Record B -> Sequence 11
Record C -> Sequence 12

baseSequence = 10
lastSequence = 12
```
The broker uses producer identity and sequence number to detect duplicate batches and reject out-of-order requests. 

**Important constant:** 
```
NUM_BATCHES_RETAINED_PER_PRODUCER = 5;
```
The broker retains metadata for the latest five batches per producer ID and partition for duplicate detection.
If a retry falls outside this window, it may no longer be recognized as a duplicate and can fail with `OUT_OF_ORDER_SEQUENCE_NUMBER`.

This also influences the producer's `max.in.flight.requests.per.connection` behaviour.

### 4.4 Compression and size
| Method | Responsibility |
|---|---|
| `compressionType()` | Returns the compression algorithm |
| `isCompressed()` | Checks whether the batch is compressed |
| `countOrNull()` | Returns record count when efficiently available |
| `sizeInBytes()` | Returns serialized batch size, including overhead |

In V2, compression is applied at the batch level rather than independently to each record.

`countOrNull()` has format-dependent behaviour:
* V0 and V1: Returns null
* V2 and later: Returns the record count.
Callers must handle the possibility of null. 

### 4.5 Transactions and control batches
| Method | Responsibility |
|---|---|
| `isTransactional()` | Checks whether the batch belongs to a transaction |
| `isControlBatch()` | Checks whether the batch contains control records |
| `deleteHorizonMs()` | Returns optional delete-horizon timestamp metadata |

Important Distinction: 
* A transactional batch contains records associated with a transaction. 
* A control batch special records used to manage trasaction state, such as commmit and abort markers. 
Control batches are supported only by V2 and later. 

### 4.6 Leader epoch
| Method / Constant | Responsibility |
|---|---|
| `partitionLeaderEpoch()` | Returns the partition leader epoch |
| `NO_PARTITION_LEADER_EPOCH` | Represents an unknown leader epoch |

Leader epochs help Kafka maintain consistency during partition leadership changes and log truncation.
The epoch may initially be unknown when a producer creates a batch. 

### 4.7 Validation and serialization
| Method | Responsibility |
|---|---|
| `isValid()` | Checks batch checksum validity |
| `ensureValid()` | Throws an exception if the checksum is invalid |
| `checksum()` | Returns the batch checksum |
| `writeTo(ByteBuffer)` | Writes the serialized batch into a buffer |

The checksum protects the integrity of the serialized batch. 
Each implementation handles its own binary serialization and checksum-related behaviour.

## 5. Important Invariants and Gotchas
* **Format compatibility:** Do not assume every batch uses V2. Legacy V0 and V1 have different capabilities.
* **Offset preservation:** Compaction doesn't change the original batch's base and last offsets. 
* **Performance:** `baseOffset()` can be expensive for legacy formats; prefer `lastOffset` when possible. 
* **Record count:** `countOrNull()` returns null for V0 and V1. 
* **Compression:** Modern record compression is a batch-level operation.
* **Producer metadata:** Producer ID, epoch, and sequence numbers may be absent. Their sentinel value is -1. 
* **Transactions:** Transactional batches and control batches are different concepts.
* **Timestamp semantics:** `CREATE_TIME` and `LOG_APPEND_TIME` have different timestamp ownership. Do not assume the producer always determines the final batch timestamp. 
* **Leader epoch:** An unknown leader epoch is valid in certain stages of batch creation and processing.
* **Checksum validation:** A valid checksum does not necessarily mean that the batch is semantically valid. Structural and semantic validation are seperate concerns.
* **Batch versus record offsets:** Batch-level offsets should not be confused with offsets of records currently remaining after compaction.


## 6. Threading/Lifecycle
* The interface itself defines no synchronization or thread-safety guarantees.
* It does not establish ownership of the underlying memory.
* Implementations determine how serialized data and decompression buffers are managed.
* Iteration may involve temporary resources, especially when decompression is required.
* CloseableIterator<Record> should be closed when iteration is complete.
* A ByteBuffer passed to writeTo() is managed by the caller.
* Callers should not assume that record payload buffers remain valid beyond the lifetime guaranteed by their implementation.
* The interface does not define whether multiple threads can safely access the same batch instance concurrently.

The important architectural distinction is that RecordBatch defines behavior, not memory ownership or concurrency policy.

## 7. Contribution Guidance
When modifying this interface:
* Consider all implementations, not just DefaultRecordBatch.
* Check whether the change affects both legacy and modern record formats.
* Preserve compatibility with V0, V1, and V2 wherever applicable.
* Check consumers of the interface, especially serialization, storage, validation, replication, and fetch paths.
* Consider the performance implications of methods that require record iteration.
* Preserve offset semantics, particularly when compaction is involved.
* Check producer metadata handling and idempotence behavior.
* Consider transactional and control-batch behavior.
* Verify checksum and serialization behavior.
* Consider buffer allocation and resource lifecycle when changing iteration behavior.
* Add tests for format-specific behavior.
* Add tests for compressed and uncompressed batches.
* Test edge cases involving missing producer metadata, timestamps, and empty batches.
* Ensure resource-aware iterators are properly closed.

## 8. Related Notes
| Related Component                | Why It Matters                                         |
| -------------------------------- | ------------------------------------------------------ |
| [Record.java](Record.md)                    | Individual record abstraction contained within a batch |
| [DefaultRecord.java](DefaultRecord.md)             | Modern record representation                           |
| [DefaultRecordBatch.java](DefaultRecordBatch.md)        | Concrete implementation of the V2 batch format         |
| [AbstractLegacyRecordBatch.java]() | Common implementation for legacy record batches        |
| [LegacyRecord.java]()              | Legacy record representation                           |
| [MemoryRecords.java]()             | In-memory collection of record batches                 |
| [FileRecords.java]()               | File-backed record storage                             |
| [RecordBinaryFormat.java]()        | Binary representation of Kafka records                 |
| [ProducerStateManager.java]()      | Producer sequence tracking and duplicate detection     |
| [LogValidator.java]()              | Incoming batch validation and conversion               |
| [LogSegment.java]()                | Batch storage and retrieval                            |
| [UnifiedLog.java]()                | Log-level coordination                                 |
| [RecordAccumulator.java]()         | Producer-side record accumulation and batching         |
| [Produce-flow]()                   | Producer record accumulation and broker append         |
| [Fetch-flow]()                     | Batch reading and delivery to consumers                |
| [Transaction-flow]()               | Transactional batches and control records              |






