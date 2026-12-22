### Package: org.apache.kafka.common.record.internal
### Source: DefaultRecordBatch.java

## 1. Role
`DefaultRecordBatch` represents a Kafka record batch using the modern magic v2+ record batch format.  

It owns the in-memory representation, serialization-related header construction, deserialization coordination, metadata management, and integrity validation for a collection of Kafka records. 

A record batch is the primary unit for several Kafka operations, including:
* Compression and decompression
* CRC validation
* Offset and timestamp management
* Producer sequence tracking
* Transactional and control-record identification
* Reading records from the log
* Preserving producer state during log compaction

Unlike `DefaultRecord`, which represents an individual record, `DefaultRecordBatch` manages the metadata and lifecycle of a collection of records.

It doesn't implement the actual serialization and deserialization of individual record bodies. That responsibility belongs to `DefaultRecord`.

## 2. Architectural Position
`DefaultRecordBatch` is the concrete implementation behind the `RecordBatch` abstraction for Kafka's modern record format (magic v2 and above).

An important distinction:
* `DefaultRecord` represents an individual record.
* `DefaultRecordBatch` represents a collection of records and owns batch-level metadata.
* `RecordBatch` defines the common abstraction for record batches.
* `AbstractRecordBatch` provides shared batch functionality.
```
RecordBatch
    |
    v
AbstractRecordBatch
    |
    v
DefaultRecordBatch
    |
    +-----------------------------+
    |                             |
    v                             v
Batch Header                  Record Data
    |                             |
    |                             v
    |                        DefaultRecord
    |                             |
    +-----------------------------+
                  |
                  v
          Compression / CRC
          / Offset / Sequence
          / Timestamp Metadata
```
`DefaultRecordBatch` also acts as a bridge between the serialized batch stored in Kafka's log and the individual Record objects exposed to callers.

## 3. Key Collaborators
| Collaborator | Responsibility |
|---|---|
| AbstractRecordBatch | Provides common record batch functionality |
| MutableRecordBatch | Defines mutable batch operations |
| RecordBatch | Common abstraction and batch-level constants |
| DefaultRecord | Encodes and decodes individual records |
| Compression | Creates compression/decompression streams |
| CompressionType | Identifies the compression algorithm |
| BufferSupplier | Supplies reusable buffers during decompression |
| ByteBufferOutputStream | Supports writing batch data to an output stream |
| ByteUtils | Reads and writes unsigned integers in the batch header |
| Crc32C | Computes the batch checksum using CRC-32C |
| CloseableIterator | Provides resource-aware record iteration |
| TimestampType | Distinguishes CREATE_TIME and LOG_APPEND_TIME |
| Header | Represents individual record headers |
| Records | Provides record-related constants |
| FileLogInputStream | Provides file-backed record batch access |
| FileRecords | Represents Kafka log data backed by a file |

`DefaultRecordBatch` does not directly implement compression algorithms.

Instead it delegates compression-related work:
```
Compression.of(compressionType())
        .build()
        .wrapForInput(buffer, magic(), bufferSupplier);
```

Similarly, it delegates individual record decoding: `DefaultRecord.readFrom(...)`

This seperation keeps batch level concerns independent of individual record encoding.

## 4. Important fields and constants

### A. Instance fields

`buffer`: `ByteBuffer` containing the complete serialized record batch.

The entire batch, including its header and record data, is represented by a single `ByteBuffer`.

Most metadata is accessed directly using absolute buffer offsets rather than maintaining seperate Java fields. For example:
```
public long baseOffset() {
    return buffer.getLong(BASE_OFFSET_OFFSET);
}
```
This design avoids maintaining seperate copies of batch metadata. 

### B. Batch header offsets
The class defines constants describing the position and size of every field in the serialized batch header.
| Field | Offset | Length | Purpose |
|---|---|---|---|
| BASE_OFFSET | 0 | 8 | First offset of the batch |
| LENGTH | 8 | 4 | Batch size excluding log overhead |
| PARTITION_LEADER_EPOCH | 12 | 4 | Leader epoch associated with the batch |
| MAGIC | 16 | 1 | Record format version |
| CRC | 17 | 4 | Batch checksum |
| ATTRIBUTES | 21 | 2 | Compression and other batch flags |
| LAST_OFFSET_DELTA | 23 | 4 | Offset difference between first and last records |
| BASE_TIMESTAMP | 27 | 8 | Base timestamp |
| MAX_TIMESTAMP | 35 | 8 | Maximum batch timestamp |
| PRODUCER_ID | 43 | 8 | Producer identifier |
| PRODUCER_EPOCH | 51 | 2 | Producer epoch |
| BASE_SEQUENCE | 53 | 4 | First producer sequence number |
| RECORDS_COUNT | 57 | 4 | Number of records in the batch |
| RECORDS | 61 | Variable | Serialized record data |

Note: Batch header size is fixed 61 bytes and thus each batch would have 61+ bytes atleast.

### C. Attribute masks
The attribute field contains multiple flags packed into a 16 bit value (2 `Bytes`).
| Mask | Bit(s) | Purpose |
|---|---|---|
| COMPRESSION_CODEC_MASK | 0–2 | Compression algorithm |
| TIMESTAMP_TYPE_MASK | 3 | CREATE_TIME or LOG_APPEND_TIME |
| TRANSACTIONAL_FLAG_MASK | 4 | Indicates transactional batch |
| CONTROL_FLAG_MASK | 5 | Indicates control batch |
| DELETE_HORIZON_FLAG_MASK | 6 | Indicates delete horizon is present |
| Unused | 7–15 | Reserved |

The implementatin extracts these flags using bitwise operations.
```
@Override
public boolean isTransactional() {
    return (attributes() & TRANSACTIONAL_FLAG_MASK) > 0;
}
```
Note: The attributes field is stored as a short, but implementation reads its lower byte because all currently defined flags occupy the first seven bits (last 9 bits are reserved).

## 5. Execution/Anchor methods

The important methods are grouped according to their responsibilities.
| Method | Responsibility |
|---|---|
| magic() | Returns the record format version |
| baseOffset() | Returns the first offset of the batch |
| lastOffset() | Calculates the last offset |
| baseTimestamp() | Returns the base timestamp |
| maxTimestamp() | Returns the maximum timestamp |
| timestampType() | Returns CREATE_TIME or LOG_APPEND_TIME |
| producerId() | Returns producer ID |
| producerEpoch() | Returns producer epoch |
| baseSequence() | Returns first producer sequence |
| lastSequence() | Calculates last producer sequence |
| compressionType() | Returns compression algorithm |
| partitionLeaderEpoch() | Returns partition leader epoch |
| countOrNull() | Returns declared record count |
| sizeInBytes() | Returns total batch size |
| isTransactional() | Checks transactional flag |
| isControlBatch() | Checks control batch flag |
| deleteHorizonMs() | Returns optional delete horizon timestamp |

### B. CRC Validation and Integrity
| Method | Responsibility |
|---|---|
| ensureValid() | Validates minimum batch size and checksum |
| isValid() | Checks batch size and CRC |
| checksum() | Reads stored CRC from the header |
| computeChecksum() | Computes CRC-32C over batch contents |

CRC is calculated using: 
```
private long computeChecksum() {
    return Crc32C.compute(
        buffer,
        ATTRIBUTES_OFFSET,
        buffer.limit() - ATTRIBUTES_OFFSET
    );
}
```
The checksum covers from attributes till end of batch (including all records): `Attributes → End of Batch`. It doesn't cover:
* BaseOffset
* Length
* PartitionLeaderEpoch
* Magic
* CRC itself

Note: Since `PartitionLeaderEpoch` is excluded from CRC computation, the broker can update the leader epoch without recalculating the checksum.

### C. Record iteration and Deserialization
The class exposes three important iteration methods.
| Method | Responsibility |
|---|---|
| streamingIterator() | Returns an iterator over fully decoded records |
| skipKeyValueIterator() | Reads record metadata while skipping key/value/header materialization |
| recordInputStream() | Creates an input stream over the record data, applying decompression when necessary |

There are two internal iteration implementations:
| Iterator | Responsibility |
|---|---|
| RecordIterator | Base iterator that tracks record count and batch metadata |
| StreamRecordIterator | Extends RecordIterator for compressed record streams |

The iteration process is conceptually:
```
DefaultRecordBatch
       |
       v
streamingIterator()
       |
       v
Is batch compressed?
       |
       +-------------------+
       |                   |
      Yes                  No
       |                   |
       v                   v
StreamRecordIterator   RecordIterator
       |                   |
       v                   v
Decompression          Read ByteBuffer
       |                   |
       +---------+---------+
                 |
                 v
       DefaultRecord.readFrom()
                 |
                 v
          Record objects
```
**Uncompressed path**

`private CloseableIterator<Record> uncompressedIterator()`

* Duplicates the underlying ByteBuffer
* Positions it at `RECORDS_OFFSET` (The beginning of the record data.)
* Reads records directly from the buffer
* Delegates individual record decoding to `DefaultRecord.readFrom()`
* Does not require decompression

**Compressed path**
```
private CloseableIterator<Record> compressedIterator(
    BufferSupplier bufferSupplier,
    boolean skipKeyValue,
    int maxRecordBodySize
)
```
* Creates decompressed stream
* Uses `StreamRecordIterator`
* Reads records incrementally
* Delegates individual record decoding to `DefaultRecord`
* Supports full or partial record deserialization

Note: Compressed records are not decompressed into a complete collection before iteration. They are consumed through a stream.

 `compressedIterator()` is responsible for selecting how records will be read, not for directly decompressing them. Decompression is initialized by `recordInputStream()` through `wrapForInput()`, and it happens as `DefaultRecord.readFrom()` consumes bytes from that stream.

 ### D. Partial Deserialization
 | Method | Responsibility |
|---|---|
| skipKeyValueIterator() | Returns an iterator that avoids materializing record payloads |
| compressedIterator() | Selects full or partial record decoding |
| DefaultRecord.readPartiallyFrom() | Reads metadata while skipping key/value/header contents |

This is useful for operations such as log validation, where Kafka may need to inspect records without allocating memory for their complete payloads.
For uncompressed batches, the implementation delibrately uses the normal iterator.
```
if (!isCompressed())
    return uncompressedIterator();
```
The reason is that skipping bytes through the underlying stream can be less efficient than simply reading them from the ByteBuffer.

### E. Header Writing and Batch Construction
| Method | Responsibility |
|---|---|
| writeHeader() | Writes the complete batch header and calculates CRC |
| writeEmptyHeader() | Writes a header for an empty batch |
| computeAttributes() | Builds the attributes bit field |
| sizeInBytes() | Calculates the serialized size of a batch |
| estimateBatchSizeUpperBound() | Estimates an upper bound for a single-record batch |

`writeHeader()` is particularly important because it initializes all batch metadata.

Its responsibilities include:

1. Validating magic version.
2. Validating base timestamp.
3. Computing attributes.
4. Writing offset and length.
5. Writing leader epoch and magic.
6. Writing timestamp metadata.
7. Writing producer metadata.
8. Writing record count.
9. Computing and writing CRC.
10. Updating the buffer position.

The method writes the CRC after writing the other header fields because the checksum depends on the attributes and everything following them.

### F. Mutable Batch Operations
| Method | Responsibility |
|---|---|
| setLastOffset() | Changes the batch base offset while preserving last offset |
| setMaxTimestamp() | Updates timestamp type and maximum timestamp |
| setPartitionLeaderEpoch() | Updates partition leader epoch |
| writeTo(ByteBuffer) | Copies the batch into another ByteBuffer |
| writeTo(ByteBufferOutputStream) | Writes the batch to an output stream |

Note: `setPartitionLeaderEpoch()` does not recompute CRC because the leader epoch is outside the checksum region.

However, `setMaxTimestamp()` recomputes CRC because the timestamp and potentially the attributes are covered by the checksum.

### G. Sequence Number Management
| Method | Responsibility |
|---|---|
| incrementSequence() | Increments a producer sequence number with wraparound |
| decrementSequence() | Decrements a producer sequence number with wraparound |
| lastSequence() | Calculates the final sequence number in the batch |

Kafka producer sequence numbers wrap around when they exceed Integer.MAX_VALUE.

The sequence calculation is:
```
lastSequence = incrementSequence(
    baseSequence,
    lastOffsetDelta
);
```
This works because LastOffsetDelta also serves as `LastSequenceDelta`.

## 6. Record Batch Binary Format
The modern Kafka record batch format is:
```
RecordBatch
│
├── BaseOffset              Int64
├── Length                  Int32
├── PartitionLeaderEpoch    Int32
├── Magic                   Int8
├── CRC                     Uint32
├── Attributes              Int16
├── LastOffsetDelta         Int32
├── BaseTimestamp           Int64
├── MaxTimestamp            Int64
├── ProducerId              Int64
├── ProducerEpoch           Int16
├── BaseSequence            Int32
├── RecordsCount            Int32
│
└── Records
    │
    ├── Record 1
    ├── Record 2
    ├── Record 3
    └── ...
```
When compression is enabled, the serialized record data following `RecordsCount` is compressed as a batch. The batch header itself is not compressed.

**Understanding the Length field**
```
public int sizeInBytes() {
    return LOG_OVERHEAD + buffer.getInt(LENGTH_OFFSET);
}
```
The `Length` field excludes the first 12 bytes:
```
BaseOffset             8 bytes
Length                 4 bytes
------------------------------
LOG_OVERHEAD          12 bytes
```
Therefore: `Total Batch Size = LOG_OVERHEAD + Length`

The complete batch header is 61 bytes, but the length field is 49 bytes for a batch containing no record data. 

There are two levels of binary encoding: 

**1. Record encoding:** `DefaultRecord` encodes an individual record, including its key, value, timestamp delta, offset delta, and headers.
**2. Batch encoding:** `DefaultRecordBatch` groups serialized records and adds batch level metadata, compression, producer information, timestamps and CRC.

This seperation allows multiple records to share common batch metadata and compression.

## 7. Important Invariants and Gotchas
### 1. Batch offsets are represented using a base offset and delta
The batch stores:
```
baseOffset()
lastOffsetDelta()
``` 
The last offset is reconstructed as: `lastOffset = baseOffset + lastOffsetDelta;`

Individual records also store relative offsets. 
For example:`
```
Batch:
    BaseOffset = 100
    LastOffsetDelta = 2

Records:
    Record 1: OffsetDelta = 0 → Offset 100
    Record 2: OffsetDelta = 1 → Offset 101
    Record 3: OffsetDelta = 2 → Offset 102
```
This avoids storing full absolute offsets repeatedly. 
**Note:** There are two concepts here: sequence number and offset. 

**1. BaseOffset:** Producer doesn't normally set the final `baseOffset`. The broker assigns offsets when appending the batch to the partititon log. The offset identifies the records position within a partition.

**2. Sequence Number:** Producer assigns sequence numbers when creating record batches. Kafka uses sequence numbers for idempotent production, which prevents duplicate records caused by retries. 

### 2. LastOffsetDelta also serves as LastSequenceDelta
This is an important Kafka producer invariant. 
```
@Override
public int lastSequence() {
    int baseSequence = baseSequence();

    if (baseSequence == RecordBatch.NO_SEQUENCE)
        return RecordBatch.NO_SEQUENCE;

    return incrementSequence(baseSequence, lastOffsetDelta());
}
```
Kafka uses the offset delta to calculate the last producer sequence number.

This works because producer sequence numbers advance alongside record offsets within a batch.

### 3. CRC-32C covers only part of the batch
The CRC starts at: `ATTRIBUTES_OFFSET` and continues until the end of the buffer. 

It excludes the fields preceding the attributes field. This is intentional because the broker may update the partition leader epoch without needing to re-compute the checksum. 

Also, CRC-32C uses the Castagnoli polynomial, not the older CRC-32 polynomial.

### 4. Compression is a batch level concern
The compression algorithm is identified by the lower three bits of the attribute field. 
```
@Override
public CompressionType compressionType() {
    return CompressionType.forId(
        attributes() & COMPRESSION_CODEC_MASK
    );
}
```
The actual record data is decompressed through: `recordInputStream(bufferSupplier)`

Individual records indipendently don't manage compression. 
### 5. CREATE_TIME and LOG_APPEND_TIME have different semantics
The timestamp type is extracted from the attributes field. 
```
@Override
public TimestampType timestampType() {
    return (attributes() & TIMESTAMP_TYPE_MASK) == 0
        ? TimestampType.CREATE_TIME
        : TimestampType.LOG_APPEND_TIME;
}
```
* **CREATE_TIME:** The timestamp originates from the producer.
* **LOG_APPEND_TIME:** The timestamp is assigned by the broker.

For LOG_APPEND_TIME, the batch's `MAX_TIMESTAMP` is used as the effective timestamp for its records. The iterator captures this value:
```
this.logAppendTime =
    timestampType() == TimestampType.LOG_APPEND_TIME
        ? maxTimestamp()
        : null;
```
This value is subsequently passed to `DefaultRecord` during deserialization.

### 6. Compaction must preserve producer sequence information
During log compaction, some or all of the records in a batch may be removed. However, Kafka must preserve:
* Base sequence
* Last sequence information
* Relevant batch metadata

After a partition leader failure, a new leader reconstructs producer state from the log. 

If compaction removed the sequence information, the producers next sequence number could become inconsistent with the reconstructed broker state. This could cause `OutOfOrderSequenceException`.

Therefore, Kafka may retain an empty batch header even when all records have been removed. Such empty batches are retained until the producer writes a new sequence number or its producer ID expires.

### 7. Empty batches are not necessarily invalid
The class explicitly handles batches with zero records. 
```
if (count() == 0) {
    return CloseableIterator.wrap(
        Collections.emptyIterator()
    );
}
```
An empty batch can be legitimate, particularly after compaction. 
It may still contain important producer sequence information. 

### 8. Delete horizon reuses the BaseTimestamp field
The delete horizon flag changes the interpretation of the `BaseTimestamp` field. 
```
@Override
public OptionalLong deleteHorizonMs() {
    if (hasDeleteHorizonMs())
        return OptionalLong.of(
            buffer.getLong(BASE_TIMESTAMP_OFFSET)
        );

    return OptionalLong.empty();
}
```
When the delete horizon flag is enabled, the base timestamp field stores the time at which tombstone records and aborted transaction markers in the batch should be removed. 

**Delete horizon** represents the time threshold after which Kafka can remove eligible tombstones and aborted transaction markers.

### 9. Buffer duplication avoids changing the original buffer position
The implementation frequently uses: `ByteBuffer buffer = this.buffer.duplicate();`.

A duplicate has independent position, limit and mark state but shares the underlying data. It doesn't create a deep copy of the batch.

### 10. Record count is validated during iteration
`RecordIterator` captures the declared record count:
```
int numRecords = count();

if (numRecords < 0)
    throw new InvalidRecordException(...);
```
It then ensures that exactly the declared number of records are read. After the final record:
```
if (!ensureNoneRemaining())
    throw new InvalidRecordException(
        "Incorrect declared batch size, records still remaining in file"
    );
```
This prevents a malformed batch from declaring a record count that does not match the actual serialized contents. 

### 11. Compressed iterators must be closed
`StreamRecordIterator` implements `CloseableIterator`. Its `close()` method closes the underlying decompression stream.
```
@Override
public void close() {
    try {
        inputStream.close();
    } catch (IOException e) {
        throw new KafkaException(
            "Failed to close record stream", e
        );
    }
}
```
This is important because the stream may hold decompression resources and buffers obtained through `BufferSupplier`.

### 12. BufferSupplier helps reduce decompression allocations
Compressed record iteration accepts `BufferSupplier`.

`recordInputStream(BufferSupplier bufferSupplier)`
The supplier allows reusable buffers to be provided to the decompression implementation.

### 13. Size validation and decompression limits
Both streaming iterator paths accept:
`int maxRecordBodySize`

The value is passed to `DefaultRecord.readFrom(...)` or `DefaultRecord.readPartiallyFrom(...)`

This matters because compressed batches can expand significantly during decompression.

Limiting individual record body sizes helps protect against excessive allocation when processing malformed or unexpectedly large records.

### 14. setMaxTimestamp() must maintain CRC consistency
The method first checks whether anything actually changed:
```
if (timestampType() == timestampType &&
    currentMaxTimestamp == maxTimestamp)
    return;
```
If neither value changed, CRC recomputation is unnecessary.

### 15. setLastOffset() does not change LastOffsetDelta
```
@Override
public void setLastOffset(long offset) {
    buffer.putLong(
        BASE_OFFSET_OFFSET,
        offset - lastOffsetDelta()
    );
}
```
The method changes the base offset while preserving the existing last offset delta. The broker calls this during offset assignment in `LogValidator.validateMessagesAndAssignOffsetsCompressed()`.

## 8. Threading / Lifecycle
* No internal synchronization.
* No thread ownership or event-loop management.
* Holds a reference to the underlying ByteBuffer.
* Uses absolute ByteBuffer reads and writes for metadata access.
* Uses duplicate buffers for iteration and writing.
* Compressed iteration creates a resource-owning input stream.
* StreamRecordIterator must be closed to release its stream resources.
* BufferSupplier can help reuse decompression buffers.
* The class does not own the lifecycle of the original ByteBuffer.

`DefaultRecordBatch` is mutable through methods such as `setLastOffset()`, `setMaxTimestamp()`, and `setPartitionLeaderEpoch()`.

## 9. Contribution Guidance
When modifying this class, pay particular attention to the following areas:

**Binary format compatibility**
* Preserve field ordering and field sizes.
* Maintain correct offsets and lengths.
* Be careful when introducing new batch attributes.
* Respect the magic version compatibility rules.

**CRC correctness**
* Ensure every modification to CRC-covered fields triggers CRC recomputation.
* Do not unnecessarily recompute CRC when modifying excluded fields.

**Preserve CRC-32C semantics**
* Producer sequence correctness
* Preserve base and last sequence information.

**Handle integer sequence wraparound correctly**
* Be careful when changing lastOffsetDelta semantics.
* Consider log compaction and producer state reconstruction.

**Compression and decompression**
* Keep compressed and uncompressed iteration behavior consistent.
* Properly close decompression streams.
* Preserve BufferSupplier behavior.
* Respect maximum record body size limits.

**Record iteration**
* Ensure declared record count matches actual records.
* Handle premature EOF.
* Detect additional bytes after the declared records.
* Preserve partial deserialization behavior.

**Timestamp semantics**
* Preserve CREATE_TIME and LOG_APPEND_TIME behavior.
* Handle empty batch timestamps correctly.
* Consider delete horizon semantics.
* Ensure timestamp updates maintain CRC consistency.

**Empty batch handling**
* Do not assume an empty batch is corrupt.
* Preserve producer sequence metadata when required.
* Consider compaction and producer expiration behavior.

## 10. Related Notes
[DefaultRecord]()

[RecordBatch]()

[AbstractRecordBatch]()

[MutableRecordBatch]()

[Record-binary-format]()

[RecordBatch-binary-format]()

[Compression]()

[CRC32C]()

[Producer-sequence-management]()

[Kafka-log-compaction]()

[Kafka-transactions]()

[Produce-flow]()

[Fetch-flow]()   