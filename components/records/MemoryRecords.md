### Package: org.apache.kafka.common.record.internal
### Source: MemoryRecords.java

## 1. Role
`MemoryRecords` represents a collection of Kafka record batches backed by Java `ByteBuffer`.

It is a concrete implementation of the `Records` abstraction and provides an in-memory representation of serialized Kafka record batches. 

Its primary responsibilies include:
* Holding serialized record batches in memory
* Providing access to individual batches
* Iterating over batches and their records
* Writing record data to network channels
* Creating slices of existing record data without copying the underlying bytes
* Filtering records and batches
* Rebuilding batches when records need to be removed or modified
* Providing factory methods for creating record collections

An important distinction:
* `Record` represents and individual logical record
* `RecordBatch` represents a collection of records with shared batch metadata
* `Records` define the abstraction for accessing a collection or record batches
* `MemoryRecords` implements that abstraction using a `ByteBuffer`
* `MemoryRecordsBuilder` constructs serialized record batches inside a buffer. 

Note: `MemoryRecords` does not represent a Kafka memtable or an on-disk log segment.

It is an in-memory container for serialized record batches. It can be used on both producer and broker paths. 
It also doesn't necessarily create new batches itself. Its primary role is to hold, access, modify, and transfer existing batch data. 

## 2. Architectural Position
`MemoryRecords` sits between record-batch representation and the components that need to manipulate or transfer a collection of batches. 
```
TransferableRecords
        |
        v
     Records
        |
        v
  AbstractRecords
        |
        v
   MemoryRecords
```
Its relationship with the batch-building and batch-reading components is:
```
                 MemoryRecordsBuilder
                         |
                         | Builds serialized batches
                         v
                   MemoryRecords
                         |
              +----------+----------+
              |                     |
              v                     v
          ByteBuffer            Records API
              |                     |
              |                     +-------------------+
              |                     |                   |
              v                     v                   v
       Serialized bytes         batches()           records()
              |                     |                   |
              |                     v                   v
              |                RecordBatch            Record
              |                     |
              |                     v
              |               DefaultRecordBatch
              |
              v
       Network / File I/O
``` 
| Component | Responsibility |
|---|---|
| MemoryRecordsBuilder | Constructs and serializes record batches |
| MemoryRecords | Holds and provides access to serialized record batches |
| DefaultRecordBatch | Interprets and manages an individual serialized batch |
| DefaultRecord | Interprets an individual serialized record |   

Conceptually:
```
Application Records
        |
        v
MemoryRecordsBuilder
        |
        | Serialize records
        | Construct batch headers
        | Apply compression
        | Calculate CRC
        v
Serialized Record Batches
        |
        v
MemoryRecords
        |
        +--------------------+
        |                    |
        v                    v
   Batch iteration       Network transfer
        |
        v
   RecordBatch
```
`MemoryRecordsBuilder` is responsible for constructing new record batches. `MemoryRecords` is primarily responsible for respresenting and accessing the resulting serialized data. 

## 3. Key Collaborators
| Collaborator | Responsibility |
|---|---|
| Records | Defines the abstraction for accessing record batches |
| AbstractRecords | Provides common functionality for record collections |
| TransferableRecords | Defines transferable record-data behavior |
| MemoryRecordsBuilder | Constructs serialized record batches |
| RecordBatch | Defines the common batch abstraction |
| MutableRecordBatch | Provides mutable batch operations |
| DefaultRecordBatch | Implements the modern record batch format |
| Record | Represents an individual record |
| Compression | Provides compression and decompression functionality |
| CompressionType | Identifies the compression algorithm |
| ByteBuffer | Holds the serialized record data |
| ByteBufferOutputStream | Supports writing record data into buffers |
| SingleByteBufferOutputStream | Writes into a single ByteBuffer |
| TransferableChannel | Supports transferring records to network channels |
| GatheringByteChannel | Supports writing buffers to channels |
| ByteBufferLogInputStream | Reads serialized batches from a ByteBuffer |
| RecordBatchIterator | Iterates over serialized record batches |
| BufferSupplier | Supplies reusable decompression buffers |
| CloseableIterator | Provides resource-aware record iteration |
| Utils | Provides low-level buffer transfer utilities |
| RecordFilter | Defines batch and individual-record retention rules |   

## 4. Important Fields and Constants
### A. Instance Fields
| Field | Type | Responsibility |
|---|---|---|
| EMPTY | MemoryRecords | Shared empty record collection |
| buffer | ByteBuffer | Holds the serialized record batches |
| batches | Iterable | Provides an iterable view over mutable record batches |
| validBytes | int | Caches the total size of complete, valid batches |   

### B. Understanding the buffer
`private final ByteBuffer buffer;`

The is the most important field in the class, buffer contains actual serialized bytes of the record batches. 
```
MemoryRecords
     |
     v
 ByteBuffer
     |
     +--------------------------------+
     |                                |
     v                                v
  Batch 1                           Batch 2
     |                                |
     v                                v
+------------+                  +------------+
| Batch      |                  | Batch      |
| Header     |                  | Header     |
+------------+                  +------------+
| Record 1   |                  | Record 3   |
| Record 2   |                  | Record 4   |
+------------+                  +------------+
```
Individual batches are interpreted when needed through the batch iterator. 
### C. Understanding the batches field
`private final Iterable<MutableRecordBatch> batches =
    this::batchIterator;`

This is a lazy iterable. It doesn't eagerly deserialize every batch when `MemoryRecords` is constructed. Instead, whenever callers iterate over batches, it obtains a new batch iterator. 

### D. Understanding validBytes
`private int validBytes = -1;`

This field caches the number of bytes occupied by complete record batches. Initially its -1, that means value has not been calculated yet. Once calculated, the result is cached.
| Method | Meaning |
|---|---|
| sizeInBytes() | Total bytes represented by the buffer limit |
| validBytes() | Total bytes belonging to complete, successfully iterated batches |   

A buffer can contain trailing bytes that don't form a complete batch.
```
ByteBuffer
+--------------------------------------+
| Complete Batch 1                     |
+--------------------------------------+
| Complete Batch 2                     |
+--------------------------------------+
| Partial / Trailing Data              |
+--------------------------------------+

sizeInBytes() = All bytes
validBytes()  = Batch 1 + Batch 2
```

## 5. Execution / Achor Methods
The important methods can be grouped according to their responsibilities.
### A. Buffer size and Network Transfer
| Method | Responsibility |
|---|---|
| sizeInBytes() | Returns the buffer's total size |
| writeTo() | Transfers a specified portion of the buffer to a channel |
| writeFullyTo() | Writes the complete buffer to a GatheringByteChannel |
| buffer() | Returns a duplicate view of the underlying buffer |
| validBytes() | Calculates the size of complete record batches |   

#### 1. sizeInBytes()
```
@Override
public int sizeInBytes() {
    return buffer.limit();
}
```
Retuns the buffer limit. The complete serialized record data is already contained in the buffer. 

#### 2. writeTo()
```
@Override
public int writeTo(
    TransferableChannel channel,
    int position,
    int length
) throws IOException {
    if (((long) position) + length > buffer.limit())
        throw new IllegalArgumentException(...);

    return Utils.tryWriteTo(
        channel,
        position,
        length,
        buffer
    );
}
```
This method transfers a specified region of the buffer to a channel.
* It supports partial transfers
* Does not need to deserialize individual records
* Uses the existing serialized bytes
* Delegates the actual transfer to `Utils.tryWriteTo` which futher deletegates to `channel.write(buffer)`

#### 3. writeFullyTo()
`public int writeFullyTo(GatheringByteChannel channel)`

Writes the complete buffer to a channel. Unlike `writeTo()`, which accepts a position and length, this method attempts to write the entire buffer. It also preserves the original buffer position. 
```
buffer.mark();

while (written < sizeInBytes())
    written += channel.write(buffer);

buffer.reset();
``` 
The buffer is marked before writing and reset afterward. This prevents the operation from leaving the original buffer position at the end of the data. 

### B. Batch Iteration
| Method | Responsibility |
|---|---|
| batches() | Returns an iterable over batches |
| batchIterator() | Creates an iterator over serialized batches |
| firstBatchSize() | Validates and determines the first batch size |
| lastBatch() | Inherited functionality for accessing the last batch |   

#### 1. batchIterator()
```
@Override
public AbstractIterator<MutableRecordBatch> batchIterator() {
    return new RecordBatchIterator<>(
        new ByteBufferLogInputStream(
            buffer.duplicate(),
            Integer.MAX_VALUE
        )
    );
}
```
1. Creates a duplicate of the underlying buffer. 
2. Creates a stream that understands Kafka's serialized batch representation
3. Wraps that stream with `RecordBatchIterator`
4. Returns an iterator over individual batches

Note: It creates batch representations that allow callers to inspect batch level metadata. 

#### 2. firstBatchSize()
`public Integer firstBatchSize()`

Validates the header of the first batch and returns its size. It first checks whether enough bytes exist to read the header up to the magic byte. 
```
if (buffer.remaining() < HEADER_SIZE_UP_TO_MAGIC)
    return null;
```
Then it delegates the actual header interpretation to:
```
new ByteBufferLogInputStream(
    buffer,
    Integer.MAX_VALUE
).nextBatchSize();
```
This is useful when Kafka needs to determine whether the first batch is complete before processing it. 

### C. Record Filtering
This is one of the more involved responsibilities of `MemoryRecords`.
| Method | Responsibility |
|---|---|
| filterTo() | Filters record batches into a destination buffer |
| filterBatch() | Iterates over records and determines which should be retained |
| buildRetainedRecordsInto() | Rebuilds a batch containing retained records |   

Filtering is especially revelant to Kafka's log compaction and record retention operations. 

#### 1. filterTo()
```
public FilterResult filterTo(
    RecordFilter filter,
    ByteBuffer destinationBuffer,
    BufferSupplier decompressionBufferSupplier,
    int maxRecordBodySize
)
```
This method filters the records contained in the current MemoryRecords and writes the retained data into the destination buffer.

Its responsibilities include:

1. Checking whether an entire batch can be discarded.
2. Inspecting individual records when necessary.
3. Retaining or discarding records.
4. Preserving batch metadata.
5. Rebuilding batches when required.
6. Maintaining tombstone delete-horizon information.
7. Collecting filtering metrics.
7. Handling output buffer growth when filtered data exceeds the original buffer capacity ([KAFKA-5316](https://issues.apache.org/jira/browse/KAFKA-5316)).
```
                 MemoryRecords
                       |
                       v
                  filterTo()
                       |
                       v
                Iterate Batches
                       |
                       v
              checkBatchRetention()
                       |
          +------------+-------------+
          |            |             |
          v            v             v
        DELETE     RETAIN_EMPTY    RETAIN
          |            |             |
          v            v             v
      Skip Batch   Keep Empty    Inspect Records
                   Batch Header       |
                                      v
                                 filterBatch()
                                      |
                                      v
                               Iterate Records
                                      |
                                      v
                            shouldRetainRecord()
                                      |
                            +---------+---------+
                            |                   |
                            v                   v
                         Retain              Discard
                            |                   |
                            v                   v
                      Retained List         Ignore Record
                            |
                            v
                   Rebuild or Copy Batch
                            |
                            v
                  Destination ByteBuffer
                            |
                            v
                   Check Buffer Growth
                            |
                   +--------+--------+
                   |                 |
                   v                 v
                No Growth         Buffer Grown
                   |                 |
                   v                 v
              Continue Next      Return FilterResult
                  Batch          With New Buffer

```
**Note:**

Filtering operates at two levels:

1. **Batch Level:** Discard an entire batch without inspecting individual records when possible.
2. **Record Level:** Inspect individual records and retain only those required.

This avoids unnecessary decompression and record iteration when an entire batch can already be discarded.

**Buffer growth (KAFKA-5316):** Recompressing filtered records can sometimes produce a larger batch than the original. If the destination buffer is insufficient, Kafka allocates a larger buffer, returns it through FilterResult, and stops processing further batches. The caller uses bytesRead to continue from the remaining input without processing the same batches again.

#### 2. filterBatch()
`private static BatchFilterResult filterBatch(...)`

This method iterates over the records of an individual batch. It uses:
```
batch.streamingIterator(
    decompressionBufferSupplier,
    maxRecordBodySize
)
```
For each record:
```
if (filter.shouldRetainRecord(batch, record)) {
    retainedRecords.add(record);
} else {
    writeOriginalBatch = false;
}
```
It also tracks:
* Maximum retained offset
* Whether the batch contains tombstones
* Whether the original batch can be reused
* Which records should be retained

Notice the following optimization:

`boolean writeOriginalBatch = batch.magic() >= RecordBatch.CURRENT_MAGIC_VALUE;`

If an old format batch is encountered, Kafka may need to rebuild it using the current record format. Likewise, if individual records are removed, the original serialized batch cannot simply be reused unchanged.

#### 3. buildRetainedRecordsInto()
`private static MemoryRecordsBuilder buildRetainedRecordsInto(...)`

This method creates a new batch using the retained records. It preserves important metadata from the original batch:

* CompressionType
* TimestampType
* ProducerId
* Producer epoch
* Base Sequence
* Transactional Status
* Control batch status
* Partition leader epoch

Then:
```
for (Record record : retainedRecords)
    builder.append(record);
```
For modern batches, it also preserves the original last offset:
`builder.overrideLastOffset(originalBatch.lastOffset());`

This is important because log compaction must not accidentlly destroy producer sequence information. 

### D. Buffer Slicing
| Method | Responsibility |
|---|---|
| slice() | Returns a view of a specified region of the existing buffer |
| buffer() | Returns a duplicate buffer |   

**slice()**
```
@Override
public MemoryRecords slice(int position, int size)
```
Creates a new `MemoryRecords` instance backed by a slice of the original buffer. 
The implementation uses:
```
int availableBytes = Math.min(size, buffer.limit() - position);
ByteBuffer slicedBuffer = buffer.duplicate();

slicedBuffer.position(position);
slicedBuffer.limit(position + availableBytes);

slicedBuffer = slicedBuffer.slice();

return readableRecords(slicedBuffer);
```
Note: We are not creating a deep copy of the buffer here, instead it creates a view backed by the same underlying memory. 

```
Original MemoryRecords
+--------------------------------------+
| Batch 1 | Batch 2 | Batch 3 | Batch 4 |
+--------------------------------------+
            |
            | slice(position, size)
            v
       New MemoryRecords
       +------------------+
       | Batch 2 | Batch 3 |
       +------------------+

       Same underlying bytes
       Different buffer view
```
**Important invariant:** The requested position must be aligned to a batch boundary if the resulting Records object is expected to be iterated successfully.

### E Factory methods and construction
`MemoryRecords` contains several factory methods.

These methods are important because they show how Kafka creates different kinds of record collections.

| Method | Responsibility |
|---|---|
| readableRecords() | Wraps an existing ByteBuffer |
| builder() | Creates a MemoryRecordsBuilder |
| withRecords() | Creates MemoryRecords from SimpleRecord instances |
| withIdempotentRecords() | Creates records with producer sequence metadata |
| withTransactionalRecords() | Creates transactional records |
| withEndTransactionMarker() | Creates a transaction completion marker |
| writeEndTransactionalMarker() | Writes an end-transaction marker into a buffer |
| withLeaderChangeMessage() | Creates a KRaft leader-change control record |
| withSnapshotHeaderRecord() | Creates a snapshot header record |
| withSnapshotFooterRecord() | Creates a snapshot footer record |
| withKRaftVersionRecord() | Creates a KRaft version record |
| withVotersRecord() | Creates a voter metadata record |   

#### 1. readableRecords()
```
public static MemoryRecords readableRecords(ByteBuffer buffer) {
    return new MemoryRecords(buffer);
}
```
This is the simplest construction method. 

It wraps an existing buffer without constructing new record batches. The supplied buffer becomes the backing storage.

#### 2. builder()
`public static MemoryRecordsBuilder builder(...)`

Provides factory methods for creating `MemoryRecordBuilder`.

Different overloads support different batch configurations. For example:

* Compression
* Magic version
* Timestamp Type
* Base Offset
* Producer Id
* Producer epoch
* Base sequence
* Transactional status
* Control batch status
* Partition leader epoch

These methods primarily configure the builder. 

#### 3. withRecords()
```
public static MemoryRecords withRecords(
    Compression compression,
    SimpleRecord... records
)
```
This is a convenience method for constructing `MemoryRecords` directly from `SimpleRecord` instances.

Notice that `MemoryRecordsBuilder` does the actual serialization work.

`MemoryRecords` is the resulting representation.

#### 4. withIdempotentRecords()
Creates record batches containing idempotent producer metadata.
It accepts:

* Producer ID.
* Producer epoch.
* Base sequence.

These values allow the broker to identify producer batches and enforce sequence ordering.

#### 5. withTransactionalRecords()
Creates transactional record batches.
It configures the builder with:


`isTransactional = true`

This is how transactional status becomes part of the batch metadata.

#### 6. withEndTransactionMarker()
Creates a control batch containing an end-transaction marker.

These markers are used to represent transaction completion information in Kafka's log.

The implementation constructs a `MemoryRecordsBuilder` and appends the marker.

#### 7. KRaft-related factory methods
The following methods create metadata/control records used by Kafka's KRaft architecture:

* `withLeaderChangeMessage()`
* `withSnapshotHeaderRecord()`
* `withSnapshotFooterRecord()`
* `withKRaftVersionRecord()`
* `withVotersRecord()`

These methods demonstrate that `MemoryRecords` isn't exclusively used for application-produced messages.

Kafka also uses its record infrastructure to represent internal metadata and control information.

## 6. Record Data Flow

### A. Producer-side flow
When an application sends records:
```
ProducerRecord
      |
      v
KafkaProducer.send()
      |
      v
RecordAccumulator
      |
      v
MemoryRecordsBuilder
      |
      v
Serialize Individual Records
      |
      v
Construct Record Batches
      |
      v
MemoryRecords
      |
      v
ProducerBatch
      |
      v
    Sender
      |
      v
 NetworkClient
      |
      v
Broker
```
A few clarifications:

* `RecordAccumulator` manages accumulated producer batches.
* `MemoryRecordsBuilder` constructs the serialized batches.
* `MemoryRecords` represents the serialized batch data.
* `ProducerBatch` associates the records with producer-side batch state.
* `Sender` handles sending produce requests.
* `MemoryRecords` itself is not the producer's accumulation structure.

### B. Broker-side flow
The broker receives serialized record batches through a produce request. 
```
Producer
   |
   v
Network
   |
   v
Broker Request Handler
   |
   v
Produce Request
   |
   v
MemoryRecords
   |
   v
Log Validation
   |
   v
Offset Assignment
   |
   v
Log Append
   |
   v
FileRecords / LogSegment
   |
   v
  Disk
```
Here, `MemoryRecords` provides an in-memory representation of the received record data.

The broker may validate, convert, filter, or otherwise modify batches before appending them.

The eventual persistent representation is associated with `FileRecords` and the broker's log segments.

### C. Relationship with FileRecords
| | MemoryRecords | FileRecords |
|---|---|---|
| Backed by | ByteBuffer | File storage |
| Representation | In-memory | File-backed |
| Operations | Supports buffer slicing | Supports file-region operations |
| Used in | Producer and broker paths | Broker log storage and reading |
| Transfer | Can be transferred through channels | Can transfer data from files |   

```
                 Records
                    |
                    v
              AbstractRecords
                    |
             +------+------+
             |             |
             v             v
        MemoryRecords   FileRecords
             |             |
             v             v
         ByteBuffer    FileChannel
             |             |
             v             v
          Memory        Disk File
```
This is why callers can work with record collections without necessarily knowing whether the underlying data is in memory or backed by a file.

## 7. Important Invariants and Gotchas

### 1. MemoryRecords is not a collection of Java Record objects
This is probably the most important thing to remember.

It does not internally maintain something like: `List<Record> records;`
instead it maintains: 

`private final ByteBuffer buffer;`

Individual batch and record objects are obtained through iteration.

### 2. MemoryRecords is not responsible for constructing individual records
`MemoryRecordsBuilder` handles record serialization and batch construction.

`MemoryRecords` primarily provides access, filter to the resulting serialized data.

Do not confuse these responsibilities when reading the producer implementation.

### 3. MemoryRecords can contain multiple batches
A single MemoryRecords instance does not necessarily represent one batch.

It can contain multiple serialized batches:
```
MemoryRecords
     |
     +-- RecordBatch 1
     |
     +-- RecordBatch 2
     |
     +-- RecordBatch 3
     |
     +-- RecordBatch 4
```
This is why Records exposes batches() instead of representing itself as a single RecordBatch.

### 4. Batch iteration does not mean record deserialization
Calling:

`records.batches()`

provides access to individual batches.

Calling:

`records.records()`

iterates over individual records. These are different abstraction levels.
```
MemoryRecords
      |
      +---------------------+
      |                     |
      v                     v
   batches()             records()
      |                     |
      v                     v
 RecordBatch              Record
```
The record-level iterator may require decompression.

### 5. Compression is handled at the batch level
`MemoryRecords` doesn't independently compress every record.

Compression is configured through `MemoryRecordsBuilder` and applied to the serialized batch record data.

During filtering, it may also need to decompress records to inspect them.

### 6. Filtering can preserve or rebuild batches
`filterTo()` doesn't always reconstruct every batch.

It can:

* Discard an entire batch.
* Copy an existing batch unchanged.
* Rebuild a batch with retained records.
* Preserve an empty batch header when required.

This optimization avoids unnecessary serialization.

### 7. Empty MemoryRecords is different from an empty batch

`public static final MemoryRecords EMPTY = MemoryRecords.readableRecords(ByteBuffer.allocate(0));`

`MemoryRecords.EMPTY` contains zero bytes.

An empty record batch, however, can contain a valid batch header with zero records.

These are two different concepts.

### 8. validBytes() is cached
The initial value is -1.

Once calculated, the value is stored and returned on subsequent calls.

It is not automatically recalculated if someone modifies the underlying buffer afterward.

Therefore, the class assumes appropriate buffer lifecycle and mutation behavior.

### 9. MemoryRecords can contain internal control records
It isn't limited to application key/value records.

Kafka also represents transactional markers and KRaft metadata/control records through the same record infrastructure.

### 10. Filtering must preserve transactional and producer metadata
When rebuilding batches, Kafka must preserve relevant producer and transaction information.

Otherwise, compaction could interfere with producer sequence reconstruction or transactional correctness.

### 11. Record filtering is not the same as batch filtering
`checkBatchRetention()` decides whether an entire batch should be processed.

`shouldRetainRecord()` decides whether an individual record should survive.

This two-level filtering mechanism is an important optimization.

### 12. Decompression resources must be released
Filtering uses:

`batch.streamingIterator(...)`
The iterator is used inside a try-with-resources block.

This ensures that decompression resources are released after processing.

### 13. Buffer ownership is not transferred automatically
The constructor retains the supplied `ByteBuffer` reference.

`MemoryRecords` doesn't create a defensive copy of the underlying contents.

Callers must therefore be careful when modifying or reusing the backing buffer.

## 8. Threading/Lifecycle
* `MemoryRecords` does not provide general thread-safety guarantees.
* The underlying `ByteBuffer` is mutable.
* `buffer()` returns a duplicate, not an independent copy.
* `slice()` returns a view sharing the original underlying storage.
* `Iterators` should be consumed according to their lifecycle requirements.
* `Record` iterators that perform decompression must be closed.
* `MemoryRecords` itself does not implement AutoCloseable.
* `MemoryRecordsBuilder` is AutoCloseable and should be closed after building records.

**Important:** Multiple components modifying the same underlying buffer concurrently can cause unexpected behavior.

## 9. Contribution guidance
When modifying this class:

* Consider all Records implementations and their common contract.
* Preserve compatibility with legacy and modern record batch formats.
* Be careful when changing buffer positions and limits.
* Consider whether an operation copies data or creates a view.
* Preserve batch boundaries when slicing.
* Consider compressed and uncompressed batches.
* Consider the cost of decompression and record iteration.
* Ensure filtering preserves transactional and producer metadata.
* Preserve offsets and sequence numbers when rebuilding batches.
* Consider incomplete trailing batches when working with validBytes().
* Add tests for empty buffers, partial buffers, compressed batches and filtering.

## 10. Related Notes

| Class | Why read it |
|-------|-------------|
| [Records.java](Records.md) | Understand the abstraction implemented by MemoryRecords |
| [AbstractRecords.java](AbstractRecords.md) | Understand shared collection-level functionality |
| [MemoryRecordsBuilder.java](MemoryRecordsBuilder.md) | Understand how serialized batches are constructed |
| [RecordBatch.java](RecordBatch.md) | Understand the batch abstraction |
| [DefaultRecordBatch.java](DefaultRecordBatch.md) | Understand the actual modern batch structure |
| [ByteBufferLogInputStream.java](ByteBufferLogInputStream.md) | Understand how batches are read from memory |
| [RecordBatchIterator.java](RecordBatchIterator.md) | Understand batch iteration |
| [FileRecords.java](FileRecords.md) | Understand the file-backed implementation |
| [RecordAccumulator.java](RecordAccumulator.md) | Understand how the producer accumulates records |
| [Sender.java](Sender.md) | Understand how accumulated records are sent to brokers |   