**Package:** `org.apache.kafka.common.record.internal` 

**Source:** `MemoryRecordsBuilder.java`

 ---

## 1. Role

`MemoryRecordsBuilder` is responsible for constructing and serializing a **single** Kafka record batch into a `ByteBuffer`.

It accepts individual records, serializes them, optionally compresses them, and writes the required batch metadata.

Its primary responsibilities include:

- Serializing individual records.
- Constructing record batch headers.
- Applying compression when configured.
- Maintaining producer and transaction metadata.
- Tracking record offsets and timestamps.
- Calculating record batch size.
- Enforcing the configured write limit.
- Calculating compression statistics.
- Finalizing the batch and returning it as `MemoryRecords`.

**Important Distinction**

| Component | Responsibility |
|---|---|
| Record | Represents an individual logical record. |
| RecordBatch | Represents a group of records with shared metadata. |
| MemoryRecordsBuilder | Constructs one record batch. |
| MemoryRecords | Represents a collection of serialized record batches. |   

**Note:** `MemoryRecordsBuilder` does not represent the final record collection. It maintains the state required to construct and finalize a record batch.

## 2. Architectural Position

`MemoryRecordsBuilder` sits between individual records and their serialized batch representation.
```

             Individual Records
                     |
                     v
             MemoryRecordsBuilder
                     |
          +----------+----------+
          |          |          |
          v          v          v
       Serialize  Compress   Metadata
          |          |          |
          +----------+----------+
                     |
                     v
             Serialized Batch
                     |
                     v
               MemoryRecords
```

Relationship With Other Components

| Component | Responsibility |
|---|---|
| MemoryRecordsBuilder | Constructs and serializes a record batch. |
| MemoryRecords | Holds serialized record batches. |
| DefaultRecord | Handles individual record serialization. |
| DefaultRecordBatch | Defines the modern record batch structure. |
| Compression | Compresses record data. |
| ByteBufferOutputStream | Writes serialized data into and grows the underlying buffer. |   

**Conceptual Architecture**

```
Application Records
        |
        v
MemoryRecordsBuilder
        |
        +-----------------------+
        |                       |
        v                       v
  Serialize Records       Maintain Metadata
        |                       |
        v                       v
  Compress Records        Batch Information
        |                       |
        +-----------+-----------+
                    |
                    v
             Finalize Batch
                    |
                    v
               MemoryRecords
```

`MemoryRecordsBuilder` constructs the batch, whereas `MemoryRecords` provides access to the resulting serialized data.

## 3. Key Collaborators

| Collaborator | Responsibility |
|---|---|
| MemoryRecords | Represents the resulting serialized records. |
| Record | Represents an individual record. |
| DefaultRecord | Serializes modern individual records. |
| LegacyRecord | Handles older record formats. |
| RecordBatch | Defines common batch metadata. |
| DefaultRecordBatch | Handles modern batch headers. |
| AbstractRecords | Provides common record collection functionality. |
| ByteBuffer | Holds serialized batch data. |
| ByteBufferOutputStream | Writes data into and grows the underlying buffer. |
| DataOutputStream | Provides convenient writing of serialized data. |
| Compression | Configures compression and output streams. |
| CompressionType | Identifies the compression algorithm. |
| TimestampType | Defines timestamp handling. |
| Timestamp | Provides record timestamp information. |   

## 4. Important Fields and Constants

### A. Configuration and Batch Metadata

| Field | Type | Responsibility |
|---|---|---|
| magic | byte | Identifies the record format version. |
| compressionType | CompressionType | Defines the compression algorithm. |
| timestampType | TimestampType | Defines how timestamps are interpreted. |
| baseOffset | long | Starting offset of the batch. |
| logAppendTime | long | Broker-assigned timestamp when using LogAppendTime. |
| producerId | long | Identifies the producer. |
| producerEpoch | short | Identifies the producer's current epoch. |
| baseSequence | int | Sequence number of the first record. |
| isTransactional | boolean | Indicates whether the batch belongs to a transaction. |
| isControlBatch | boolean | Indicates whether the batch contains control records. |
| partitionLeaderEpoch | int | Leader epoch associated with the batch. |
| deleteHorizonMs | long | Tombstone deletion horizon when applicable. |   

### B. Buffer Management Fields

| Field | Type | Responsibility |
|---|---|---|
| bufferStream | ByteBufferOutputStream | Manages the underlying output buffer. |
| initialPosition | int | Remembers where the batch starts in the buffer. |
| batchHeaderSizeInBytes | int | Stores the size of the batch header. |
| writeLimit | int | Defines the desired maximum batch size. |   

#### Understanding `bufferStream` vs `appendStream`

`MemoryRecordsBuilder` maintains two streams because buffer management and record serialization/compression are separate responsibilities.

#### 1. `bufferStream`

```
private final ByteBufferOutputStream bufferStream;
```
* Manages the underlying ByteBuffer.
* Maintains the current buffer position and capacity.
* Handles buffer growth when additional space is required.
* Provides direct access to the underlying ByteBuffer.
* Allows the builder to reposition the buffer when writing the final batch header.

#### 2. `appendStream`
```
private final DataOutputStream appendStream;
```
* Provides convenient methods for writing serialized record data.
* Passes record data through the configured compression layer.
* Ultimately writes the resulting bytes into bufferStream.
* Is used while appending records to the batch.

#### 3. How are they connected?
```
this.appendStream = new DataOutputStream(
    compressionType.wrapForOutput(bufferStream, magic)
);
```

Both streams ultimately work with the same underlying `ByteBuffer`, but they serve different purposes.

* `appendStream` handles writing serialized and optionally compressed record data.
* `bufferStream` manages the underlying buffer, including its position, capacity, and growth.

During finalization, Kafka closes `appendStream` to complete compression and flush any remaining compressed data into the underlying buffer.

Afterward, it uses `bufferStream` to write the final batch header into the previously reserved header space.



### C. Record Tracking Fields

| Field | Type | Responsibility |
|---|---|---|
| appendStream | DataOutputStream | Writes record data, optionally through compression. |
| numRecords | int | Tracks the number of appended records. |
| lastOffset | Long | Tracks the offset of the last appended record. |
| maxTimestamp | long | Tracks the maximum record timestamp. |
| offsetOfMaxTimestamp | long | Tracks the offset associated with the maximum timestamp. |
| baseTimestamp | Long | Timestamp used as the base for timestamp deltas. |
| uncompressedRecordsSizeInBytes | int | Tracks uncompressed record data size. |
| estimatedCompressionRatio | float | Estimates compression effectiveness. |
| actualCompressionRatio | float | Tracks the actual compression ratio. |
| builtRecords | MemoryRecords | Stores the finalized result. |
| aborted | boolean | Indicates whether building was aborted. |   

**Note:** Some fields are nullable because their values are not known until records are appended.

### D. Understanding initialPosition


`private final int initialPosition;`


This field remembers the position in the underlying buffer where the current batch begins.
Example

```
Underlying ByteBuffer

+---------------------------------------+
| Existing Data | Current Batch         |
+---------------------------------------+
                ^
                |
          initialPosition

```

When the builder is constructed, it reserves space for the batch header.

Later, when the batch is finalized, it returns to initialPosition and writes the header.

This allows Kafka to write record data first and fill in the final batch metadata afterward.

### E. Understanding writeLimit

`private final int writeLimit;`

Defines the desired maximum size of the batch.

The builder uses this value when checking whether another record can be appended.

**Important:** This is not an absolute memory limit.

Compression makes the final size difficult to predict. The actual batch size can exceed the write limit, particularly when adding the first record.

### F. Understanding batchHeaderSizeInBytes

`private final int batchHeaderSizeInBytes;`

Stores the number of bytes required for the batch header. The builder reserves this space before writing record data.
```
ByteBuffer

+-------------------+----------------------+
| Reserved Header   | Record Data          |
+-------------------+----------------------+
                    ^
                    |
              Append Records

```
When the builder is finalized, it writes the actual header into the reserved space.

## 5. Execution / Anchor Methods

The important methods can be grouped according to their responsibilities.

### A. Construction and Initialization

| Method | Responsibility |
|---|---|
| MemoryRecordsBuilder() | Initializes a builder with batch configuration. |
| buffer() | Returns the current underlying ByteBuffer. |
| initialCapacity() | Returns the initial buffer capacity. |   

#### 1. MemoryRecordsBuilder()

The constructor initializes the builder with:

- Record format version.
- Compression configuration.
- Timestamp configuration.
- Base offset.
- Producer metadata.
- Transaction metadata.
- Partition leader epoch.
- Write limit.
- Delete horizon.

An important part of initialization:

```
this.initialPosition = bufferStream.position();

this.batchHeaderSizeInBytes =
    AbstractRecords.recordBatchHeaderSizeInBytes(magic, compressionType);

bufferStream.position(
    initialPosition + batchHeaderSizeInBytes
);
```

This reserves space for the batch header.

The builder then initializes the compression output stream:

```
this.appendStream = new DataOutputStream(
    compressionType.wrapForOutput(bufferStream, magic)
);
```

This means appended record data can be compressed as it is written.

### B. Appending Records

| Method | Responsibility |
|---|---|
| append() | Appends a record using the next sequential offset. |
| appendWithOffset() | Appends a record using an explicitly supplied offset. |
| appendControlRecord() | Appends a control record. |
| hasRoomFor() | Checks whether another record can fit. |
| isFull() | Checks whether the batch has reached its write limit. |   

#### 1. append()

Adds an individual record to the current batch.
```
Record 1
   |
   v
append()
   |
   v
Serialize Record
   |
   v
Write to Output Stream
   |
   v
Update Batch Metadata
```

The builder updates information such as:

- Number of records.
- Last offset.
- Maximum timestamp.
- Uncompressed size.
- Compression statistics.

#### 2. appendWithOffset()

Appends a record using an explicitly provided offset.

This method is useful when Kafka needs to preserve or assign specific offsets.

It also checks that offsets increase monotonically within the batch.

#### 3. appendControlRecord()

Appends a control record to a control batch.

Control records are used for internal transaction information, such as transaction commit and abort markers.

#### 4. hasRoomFor()

Checks whether another record can fit within the configured write limit.

The builder estimates the size of the next record and compares it with the estimated current batch size.

Compression is not always predictable, so this check uses conservative estimates.

#### 5. isFull()

Checks whether the builder has reached its write limit or has been closed for further appends.

The builder allows at least one record to be appended, even if that record exceeds the configured limit.

This is important when batching is disabled or the first record is larger than the configured batch size.

### C. Batch Size and Compression

| Method | Responsibility |
|---|---|
| estimatedSizeInBytes() | Returns the estimated or actual batch size. |
| estimatedBytesWritten() | Estimates the current serialized batch size. |
| compressionRatio() | Returns the actual compression ratio. |
| setEstimatedCompressionRatio() | Updates the estimated compression ratio. |   

#### 1. estimatedSizeInBytes()

Returns the estimated size while the builder is still open.

After finalization, it returns the actual serialized size.

#### 2. Compression Ratio

The builder tracks compression effectiveness.

```
Uncompressed Record Data
          |
          v
       Compress
          |
          v
  Compressed Record Data
          |
          v
  Calculate Compression Ratio
```

The estimated compression ratio helps Kafka decide when to stop adding records to a batch.

### D. Finalizing the Batch

| Method | Responsibility |
|---|---|
| close() | Finalizes the batch and releases compression resources. |
| build() | Finalizes the batch and returns MemoryRecords. |
| abort() | Aborts the building operation. |
| isClosed() | Checks whether the builder is closed. |
| info() | Returns information about the completed batch. |   

#### 1. close()

This is one of the most important methods.

It performs the finalization work:

1. Closes the compression output stream.
2. Completes the compressed record data.
3. Calculates the final batch size.
4. Writes the batch header into the reserved space.
5. Creates the resulting MemoryRecords representation.
6. Releases resources associated with compression.

Finalization Flow

```
Records Appended
       |
       v
   close()
       |
       v
Complete Compression
       |
       v
Calculate Final Size
       |
       v
Write Batch Header
       |
       v
Create MemoryRecords
```

#### 2. build()

Returns the finalized MemoryRecords.

```
public MemoryRecords build() {
    close();
    return builtRecords;
}
```
The actual implementation also checks whether the builder was aborted.

#### 3. abort()
Aborts the current building operation.

It prevents an incomplete batch from being treated as a successfully constructed result.

#### 4. info()
Returns information about the completed batch, including:

- Maximum timestamp.
- Offset associated with the maximum timestamp.

This information is useful to components that need batch-level metadata.

### E. Header Construction

| Method | Responsibility |
|---|---|
| writeDefaultBatchHeader() | Writes the modern record batch header. |
| writeLegacyCompressedWrapperHeader() | Writes the header for older compressed record formats. |   

#### 1. writeDefaultBatchHeader()

This method writes the modern record batch header.

It moves the buffer position back to initialPosition, calculates the final batch size, and writes the header.

The header includes information such as:

- Base offset.
- Last offset delta.
- Batch size.
- Record format version.
- Compression type.
- Timestamp type.
- Producer ID.
- Producer epoch.
- Base sequence.
- Transactional status.
- Control batch status.
- Partition leader epoch.
- Number of records.

After writing the header, it restores the buffer position.

#### 2. writeLegacyCompressedWrapperHeader()

Handles the header construction for older compressed record formats.

Kafka maintains this functionality to support legacy record formats.

## 6. Record Building Data Flow

### A. Basic Record Building

```
Individual Records
        |
        v
MemoryRecordsBuilder
        |
        v
append()
        |
        v
Serialize Records
        |
        v
Compression Output Stream
        |
        v
Write Into ByteBuffer
        |
        v
close()
        |
        v
Write Batch Header
        |
        v
MemoryRecords
```

### B. Producer-Side Flow

```
ProducerRecord
      |
      v
RecordAccumulator
      |
      v
MemoryRecordsBuilder
      |
      v
Append Records
      |
      v
Compress and Serialize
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
  Broker
```

`MemoryRecordsBuilder` is responsible for constructing the serialized record batch.

`ProducerBatch` manages the producer-side state associated with that batch.

### C. Relationship With MemoryRecords

| Aspect | MemoryRecordsBuilder | MemoryRecords |
|---|---|---|
| Purpose | Constructs record batches. | Represents serialized record batches. |
| State | Maintains building state. | Holds serialized data. |
| Records | Accepts individual records. | Provides access to batches and records. |
| Compression | Performs compression while building. | Provides access to compressed data. |
| Metadata | Maintains metadata during construction. | Exposes metadata through batch representations. |
| Output | Produces MemoryRecords. | Represents the final result. |   

Lifecycle Relationship

```
MemoryRecordsBuilder
        |
        | append records
        v
   Building State
        |
        | close() / build()
        v
    MemoryRecords
        |
        | batches()
        v
    RecordBatch
```

## 7. Important Invariants and Gotchas

### 1. One Builder Constructs One Batch

A `MemoryRecordsBuilder` is associated with one record batch.

It does not independently construct multiple batches.

A `MemoryRecords` instance, however, can contain multiple batches.

### 2. Producer Metadata Belongs to the Batch

Producer ID, producer epoch, and base sequence are maintained by the builder because they become part of the batch metadata.

Different batches inside one `MemoryRecords` collection can have different producer IDs.

### 3. Batch Headers Are Written During Finalization

The builder reserves header space during initialization.

It writes the final header after the records have been appended and the compressed data is complete.

This is necessary because the final batch size and some metadata are not known initially.

### 4. Compression Happens at the Batch Level

Records are serialized and written through the configured compression stream.

Kafka compresses the batch's record data rather than independently treating each record as a separate compressed batch.

### 5. The Write Limit Is an Estimate

The configured write limit helps control batching.

It does not guarantee that the final serialized batch will never exceed that size.

### 6. The Underlying Buffer Can Grow

`ByteBufferOutputStream` can allocate a larger buffer when the existing buffer does not have enough capacity.

Therefore, the builder accesses the current buffer through bufferStream instead of keeping a separate reference to the original `ByteBuffer`.

### 7. Builder Lifecycle Matters

Once the builder is closed, it cannot accept additional records.

- Use `build()` to obtain the completed MemoryRecords.
- Use `abort()` when the building operation must be discarded.

### 8. Modern and Legacy Formats Have Different Headers

Kafka supports different record format versions.

The builder uses different header-writing logic depending on the format version.

### 9. Transactional and Control Batches Are Different

A transactional batch indicates that records belong to a transaction.

A control batch contains transaction-related control records, such as commit and abort markers.

These are related concepts but are not interchangeable.

### 10. Empty Batches Are Not the Same as Empty MemoryRecords

A builder can construct a batch containing no application records in certain supported scenarios, whereas `MemoryRecords.EMPTY` represents a buffer containing zero bytes.

## 8. Threading / Lifecycle

Important lifecycle and threading considerations:

- `MemoryRecordsBuilder` maintains mutable state while building.
- It should not be shared between threads for concurrent appends.
- The underlying `ByteBuffer` can grow during construction.
- Compression resources should be released by closing the builder.
- Once closed, the builder cannot accept further records.
- `build()` returns the completed MemoryRecords.
- `abort()` prevents the incomplete result from being used as a successfully built batch.

Lifecycle Overview

```
      Create Builder
            |
            v
    Initialize Metadata
            |
            v
      Reserve Header
            |
            v
      Append Records
            |
            v
   Serialize and Compress
            |
       +----+----+
       |         |
       v         v
     build()   abort()
       |         |
       v         v
   Finalize    Discard
       |
       v
  MemoryRecords
```

## 9. Contribution Guidance

When modifying this class, consider the following:

- Preserve compatibility with legacy and modern record formats.
- Consider compressed and uncompressed batches.
- Preserve producer IDs, epochs, and sequence numbers.
- Maintain correct offset ordering.
- Preserve timestamp semantics.
- Consider transactional and control batches.
- Be careful when changing buffer positions and limits.
- Consider buffer growth during serialization.
- Ensure batch headers contain the correct final metadata.
- Consider write-limit behavior for the first record.
- Release compression resources correctly.
- Add tests for empty batches, large records, compression, and different record format versions.


## 10. Related Notes

The following classes are useful when understanding MemoryRecordsBuilder and its role in Kafka's record serialization architecture.

| Class | Why Read It |
|-------|-------------|
| [MemoryRecords.java](MemoryRecords.md) | Understand the resulting serialized record collection. |
| [Records.java](Records.md) | Understand the record collection abstraction. |
| [AbstractRecords.java](AbstractRecords.md) | Understand common record collection functionality. |
| [RecordBatch.java](RecordBatch.md) | Understand the batch abstraction. |
| [DefaultRecordBatch.java](DefaultRecordBatch.md) | Understand the modern batch header. |
| [DefaultRecord.java](DefaultRecord.md) | Understand individual record serialization. |
| [Compression.java](Compression.md) | Understand compression configuration. |
| [CompressionType.java](CompressionType.md) | Understand supported compression algorithms. |
| [ByteBufferOutputStream.java](ByteBufferOutputStream.md) | Understand buffer writing and growth. |
| [RecordAccumulator.java](RecordAccumulator.md) | Understand producer-side record accumulation. |
| [ProducerBatch.java](ProducerBatch.md) | Understand producer-side batch management. |
| [Sender.java](Sender.md) | Understand how producer batches are sent to brokers. |   

## 11. Overall Summary

`MemoryRecordsBuilder` is a core component of Kafka's record serialization architecture.

Its primary responsibility is to transform individual logical records into a serialized Kafka record batch.

It coordinates:

1. Record serialization — Converts individual records into their serialized representation.
2. Compression — Compresses record data according to the configured compression type.
3. Metadata management — Maintains offsets, timestamps, producer information, and transaction metadata.
4. Buffer management — Writes serialized data into a dynamically managed ByteBuffer.
5. Batch sizing — Estimates batch size and enforces the configured write limit.
6. Header construction — Writes the final batch metadata after record serialization and compression are complete.
7. Finalization — Produces the resulting MemoryRecords instance.

```
        INITIALIZATION
              |
              v
       Reserve Header Space
              |
              v
         APPENDING
              |
              v
     Serialize Individual Records
              |
              v
       Compress Record Data
              |
              v
       Write Into ByteBuffer
              |
              v
         FINALIZATION
              |
              v
       Complete Compression
              |
              v
       Calculate Final Size
              |
              v
        Write Batch Header
              |
              v
          MemoryRecords
```