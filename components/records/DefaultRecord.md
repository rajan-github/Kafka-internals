### Package: org.apache.kafka.common.record.internal
### Source: DefaultRecord.java

## 1. Role 
`DefaultRecord` represents an individual Kafka record using the modern magic 2+ inner-record format. 

It owns the in-memory representation and the serialization and deserialization logic for an individual record, including its offset delta, key, value, and headers. 

It doesn't own batch-level compression, CRC validation, or batch-level metadata.

## 2. Architectural Position
`DefaultRecord` is the concrete implementation behind the `Record` abstraction for modern Kafka record formats. 

An important distinction:
 * `DefaultRecord` represents one record.
 * `DefaultRecordBatch` represents a collection of records and owns batch-level concerns.

 Conceptually:
 ![alt text](images/defaultRecord.png)
The distinction is important when tracing Kafka's write and read paths. A record can be compressed as part of a compressed batch without the individual `DefaultRecord` being responsible for compression.

## 3. Key collaborators
| Collaborator | Responsibility |
|---|---|
| `Record` | Common abstraction implemented by this class |
| `RecordBatch` | Defines batch-level concepts and constants |
| `DefaultRecordBatch` | Provides batch context, including base offset and sequence calculations |
| `ByteUtils` | Encodes and decodes variable-length integers |
| `Utils` | Handles byte-buffer and stream operations |
| `RecordHeader` | Concrete representation of a record header |
| `Header` | Header abstraction |   

## 4. Important fields
| Field | Purpose |
|---|---|
| `sizeInBytes` | Total serialized record size, including the length prefix |
| `attributes` | Record-level attributes; currently zero in the writer |
| `offset` | Absolute record offset, reconstructed from base offset + offset delta |
| `timestamp` | Effective record timestamp |
| `sequence` | Producer sequence number |
| `key` | Record key as a ByteBuffer |
| `value` | Record value as a ByteBuffer |
| `headers` | Array of record headers |   

An important observation: the serialized record stores relative offset and timestamp values, but the in-memory object exposes the reconstructed absolute values. 

## 5. Execution / Anchor methods
The most important methods are grouped by their purpose. 

### A. Serialization
| Method | Responsibility |
|---|---|
| `writeTo()` | Serializes a record to DataOutputStream |
| `sizeInBytes()` | Calculates the complete serialized record size |
| `sizeOfBodyInBytes()` | Calculates the body size excluding the length prefix |
| `recordSizeUpperBound()` | Calculates a conservative upper bound for record size |   

### B. Deserialization

| Method | Responsibility |
|---|---|
| `readFrom(InputStream, ...)` | Reads and validates the declared body size before allocating |
| `readFrom(ByteBuffer, ...)` | Reads a record from an existing buffer |
| `readHeaders()` | Decodes record headers |   


### C. Partial Deserialization
| Method | Responsibility |
|---|---|
| `readPartiallyFrom()` | Reads record metadata while skipping key/value/header contents |
| `skipBytes()` | Skips a specified number of bytes, handling short skips and EOF |   

### D. Accessors
* offset()
* timestamp()
* sequence()
* key()
* value()
* headers

## 6. Record binary format
The modern record format is
```
Record
│
├── Length              Varint
├── Attributes          Int8
├── TimestampDelta      Varlong
├── OffsetDelta         Varint
│
├── KeyLength           Varint
├── Key                 Bytes
│
├── ValueLength         Varint
├── Value               Bytes
│
├── HeadersCount        Varint
│
└── Headers
    ├── HeaderKeyLength   Varint
    ├── HeaderKey        UTF-8 bytes
    ├── HeaderValueLength Varint
    └── HeaderValue      Bytes
```

Important: The length prefix describes the record body, not the complete serialized record. 
The body begins with `Attributes` and ends with the last header value.

`Length` itself is excluded from the body size.

Kafka Record Format is Kafka's internal binary representation of records. It defines how serialized keys, values, timestamps, offsets, headers, and other metadata are encoded into bytes for network transmission and log storage. 
There are two seperate conversions:

1. **Application Serialization:** Converts application objects into bytes using serializers such as `StringSerializer`, `ByteArraySerializer`, or Avro serializers.
2. **Kafka record encoding:** Takes those serialized key/value bytes and encodes them into Kafka's interal record format (Length, Attributes, TimestampDelta, OffsetDelta, Key, Value, Headers, etc.).

## Important invariants & gotchas

### 1. Relative offsets and timestamps

Records don't independently store absolute offsets and timestamps in this format. 
```
long offset = baseOffset + offsetDelta;
long timestamp = baseTimestamp + timestampDelta;
```
This allows batch-level base values to be shared across multiple records.

### 2. Log append time can override the record timestamp
```
if (logAppendTime != null) {
    timestamp = logAppendTime;
}
```
The stored timestamp delta is decoded, but the effective in-memory timestamp becomes the supplied append time. 

### 3. Null and empty payloads are different
```
key = null
```
means a null key. 
An empty `ByteBuffer` means a present key with zero bytes. 
The serialized length distinguishes these cases:
* -1: null
* 0: empty
* Positive number: payload length

### 4. Variable-length integers reduce storage overhead
Kafka uses Varint and Varlong encoding rather than fixed-width integers for several fields. 
Smaller values generally consume smaller bytes. 

### 5. Record-level attributes are currently unused
`writeTo` writes zero for the attributes bytes. 
Don't confuse this with batch attributes, which include concerns such as compression.

### 6. Buffer access uses duplicates
```
@Override
public ByteBuffer key() {
    return key == null ? null : key.duplicate();
}
```
The caller receives an independent buffer position/limit state, but the underlying data is shared. 
This avoids unnecessary copying, but doesn't provide immutable payload storage. 

### 7. Record checksum validation is not performed here
```
@Override
public void ensureValid() {}
```
For modern records, integrity validation is associated with the containing record batch rather than an individual `DefaultRecord`.

### 8. Size validation happens before allocation
The InputStream deserialization path checks:
```
if (sizeOfBodyInBytes > maxRecordBodySize)
    throw new InvalidRecordException(...);
```
This is particularly important because the input is decompressed. 

A small compressed batch can expand into a much larger payload. Limiting the decompressed record body before allocation helps prevent excessive memory allocation.

### 9. Partial deserialization avoids unnecessary payload materialization
`readPartiallyFrom()` reads the record metadata but skips the key, value, and header contents.
This is useful when caller needs record metadata without fully materializing payloads.

## 8. Threading/Lifecycle
* No internal synchronization.
* No thread ownership or event-loop management.
* Uses ByteBuffer references for payloads instead of copying them on every access.
* key() and value() return duplicate buffer views.
* The class does not manage external buffer lifecycle.

## 9. Contribution Guidance
When changing this class, pay particular attention to:
* Binary compatibility and serialized record format.
* Correct Varint/Varlong size calculations.
* Null versus empty payload handling.
* Record length validation.
* Truncated input and malformed records.
* Header encoding and decoding.
* Memory allocation limits.
* Consistency between writeTo(), readFrom(), and size calculations.

## 10. Related notes
[Record](Record.md)

[DefaultRecordBatch]()

[RecordBatch]()

[Record-binary-format]()

[Variable-length-integers]()

[Produce-flow]()

[Fetch-flow]()

