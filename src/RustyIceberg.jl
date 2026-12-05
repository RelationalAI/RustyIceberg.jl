module RustyIceberg

using Base: @kwdef, @lock
using Base.Threads: Atomic
using Arrow
using Dates
using FunctionWrappers: FunctionWrapper
using JSON
using iceberg_rust_ffi_jll

export Table, Scan, IncrementalScan, ArrowBatch, StaticConfig, ArrowStream
export init_runtime
export IcebergException, IcebergError, iceberg_error_name
export NOT_FOUND_METADATA, NOT_FOUND_DATA_FILE, NOT_FOUND_TABLE
export NOT_FOUND_NAMESPACE, NOT_FOUND_SNAPSHOT
export AUTH_FAILED, AUTH_TOKEN_EXPIRED, AUTH_INSUFFICIENT
export DATA_METADATA_INVALID, DATA_FILE_CORRUPT, DATA_SCHEMA_MISMATCH, DATA_TYPE_MISMATCH
export CATALOG_TABLE_EXISTS, CATALOG_NAMESPACE_EXISTS, CATALOG_NAMESPACE_NOT_EMPTY
export CATALOG_REST_ONLY, CATALOG_COMMIT_CONFLICT, CATALOG_COMMIT_STATE_UNKNOWN, CATALOG_UNAVAILABLE
export STATE_RESOURCE_FREED, STATE_TRANSACTION_CONSUMED, STATE_WRITER_CLOSED
export IO_NETWORK, IO_S3, IO_LOCAL
export INTERNAL
export new_incremental_scan, free_incremental_scan!
export scan_incremental_nested!, nested_incremental_arrow_stream
export table_open, free_table, new_scan, free_scan!
export table_location, table_uuid, table_format_version, table_last_sequence_number, table_last_updated_ms, table_current_snapshot_id, table_schema, table_current_snapshot_summary
export IcebergPerfConfig
export select_columns!, with_snapshot_id!
export with_file_column!, with_pos_column!
export scan!, next_batch, next_arrow_batch, foreach_arrow_batch, free_batch, free_stream
export scan_nested!, nested_arrow_stream, next_file_scan
export FileScanStream, file_scan_record_count, file_scan_filename, file_scan_arrow_stream
export free_file_scan!, free_file_scan_stream!
export print_pipeline_stats, reset_pipeline_stats
export FILE_COLUMN, POS_COLUMN
export Catalog, catalog_create_rest, catalog_create_memory, free_catalog!
export load_table, list_tables, list_namespaces, table_exists, create_table, drop_table, drop_namespace, create_namespace
export Field, Schema, PartitionField, PartitionSpec, SortField, SortOrder
export SchemaBuilder, add_field, with_identifier, build
export schema_from_table
export schema_to_json, partition_spec_to_json, sort_order_to_json
export iceberg_type_to_arrow_type, arrow_type, arrow_types, iceberg_column_type
# Iceberg type system
export AbstractIcebergType
export IcebergBoolean, IcebergInt, IcebergLong, IcebergFloat, IcebergDouble
export IcebergDate, IcebergTime, IcebergTimestamp, IcebergTimestamptz
export IcebergTimestampNs, IcebergTimestamptzNs
export IcebergString, IcebergUuid, IcebergBinary, IcebergDecimal
export Transaction, DataFiles, free_transaction!, free_data_files!, commit, transaction, data_file_info
export FastAppendAction, free_fast_append_action!, add_data_files, apply, with_fast_append
export OverwriteAction, free_overwrite_action!, delete_data_files, with_overwrite, list_data_files
export set_snapshot_properties
export TableRequirement, AssertTableDoesNotExist, AssertTableUuid, AssertRefSnapshotId
export AssertCurrentSchemaId, AssertLastAssignedFieldId, AssertLastAssignedPartitionId
export AssertDefaultSpecId, AssertDefaultSortOrderId
export assert_requirements
export DataFileWriter, free_writer!, close_writer, set_encode_workers!
export WriterConfig, CompressionCodec, UNCOMPRESSED, SNAPPY, GZIP, LZ4, ZSTD, LZ4_RAW
export RowChunk, flush!
export ColumnType
export COLUMN_TYPE_INT32, COLUMN_TYPE_INT64, COLUMN_TYPE_FLOAT32, COLUMN_TYPE_FLOAT64
export COLUMN_TYPE_STRING, COLUMN_TYPE_DATE, COLUMN_TYPE_TIMESTAMP, COLUMN_TYPE_TIMESTAMPTZ, COLUMN_TYPE_BOOLEAN, COLUMN_TYPE_UUID
export COLUMN_TYPE_DECIMAL_INT32, COLUMN_TYPE_DECIMAL_INT64, COLUMN_TYPE_DECIMAL_INT128
export julia_type_to_column_type

# Resolve the FFI library, in priority order:
#   1. ENV["ICEBERG_RUST_FFI_LIB"] — local-dev override that propagates to subprocesses
#      (e.g. ReTestItems workers, which run in a temp test env that does NOT inherit a
#      `LocalPreferences.toml` override). Set it to either the full path of the dylib or
#      the directory containing it (e.g. `iceberg_rust_ffi/target/release`). Read at
#      precompile time (`ccall` needs a `const`), so restart Julia / recompile after changing.
#   2. The `iceberg_rust_ffi_jll` artifact, optionally redirected via Preferences:
#      using Preferences; set_preferences!("iceberg_rust_ffi_jll", "libiceberg_rust_ffi_path" => "/path/to/libiceberg_rust_ffi.dylib"; force=true)
const rust_lib = if haskey(ENV, "ICEBERG_RUST_FFI_LIB")
    p = ENV["ICEBERG_RUST_FFI_LIB"]
    lib_path = isfile(p) ? p : joinpath(p, "libiceberg_rust_ffi.$(Base.Libc.Libdl.dlext)")
    lib_path = realpath(lib_path)
    @warn """
        Using unreleased iceberg_rust_ffi library (via ENV["ICEBERG_RUST_FFI_LIB"]):
            $(repr(lib_path))
        This is only intended for local development and should not be used in production.
        """
    lib_path
else
    iceberg_rust_ffi_jll.libiceberg_rust_ffi
end

"""
    struct StaticConfig

Runtime configuration for the Iceberg library.
Value of 0 means use all CPU cores, regardless of the number of threads in the Julia runtime.
"""
struct StaticConfig
    n_threads::Culonglong
end

function default_panic_hook()
    println("Rust thread panicked, exiting the process")
    exit(1)
end

const _ICEBERG_STARTED = Atomic{Bool}(false)

function iceberg_started()
    return _ICEBERG_STARTED[]
end

const _INIT_LOCK::ReentrantLock = ReentrantLock()
_PANIC_HOOK::Function = default_panic_hook

# ---------------------------------------------------------------------------
# Profiler signal masking
# ---------------------------------------------------------------------------
# Julia's CPU profiler delivers SIGUSR2 to every adopted Julia thread to
# collect backtraces. Tokio worker threads become adopted Julia threads via
# the @ccallable preamble in notify_result_iceberg, but while they execute
# Rust code between Julia callbacks their Julia task context is incomplete.
# Receiving SIGUSR2 in that state causes UB in Julia's signal handler,
# manifesting as a hang when Profile.@profile is active.
#
# Fix: block SIGUSR2 (and SIGPROF, used by older Julia / macOS profilers)
# on the calling thread before starting the Tokio runtime. Tokio worker
# threads inherit the mask and are never targeted by the profiler.
# The mask is restored on the calling thread after init_runtime returns.

@static if Sys.islinux()
    const _SIGSET_T_BYTES = 128   # sizeof(sigset_t) on Linux
    const _SIG_BLOCK      = Cint(0)
    const _SIG_SETMASK    = Cint(2)
    const _SIGUSR2_NUM    = 12
    const _SIGPROF_NUM    = 27

    function _profiler_sigset()
        buf = zeros(UInt8, _SIGSET_T_BYTES)
        for sig in (_SIGUSR2_NUM, _SIGPROF_NUM)
            buf[div(sig - 1, 8) + 1] |= UInt8(1 << ((sig - 1) % 8))
        end
        buf
    end
    const _PROFILER_SIGSET = _profiler_sigset()

    function _block_profiler_signals()
        old = zeros(UInt8, _SIGSET_T_BYTES)
        GC.@preserve old _PROFILER_SIGSET begin
            @ccall pthread_sigmask(
                _SIG_BLOCK::Cint,
                pointer(_PROFILER_SIGSET)::Ptr{Cvoid},
                pointer(old)::Ptr{Cvoid},
            )::Cint
        end
        return old
    end

    function _restore_signal_mask(old::Vector{UInt8})
        GC.@preserve old begin
            @ccall pthread_sigmask(
                _SIG_SETMASK::Cint,
                pointer(old)::Ptr{Cvoid},
                C_NULL::Ptr{Cvoid},
            )::Cint
        end
    end
else
    _block_profiler_signals() = nothing
    _restore_signal_mask(::Nothing) = nothing
end

Base.@ccallable function iceberg_panic_hook_wrapper()::Cint
    global _PANIC_HOOK
    _PANIC_HOOK()
    return 0
end

# This is the callback that Rust calls to notify a Julia task of a completed operation.
Base.@ccallable function notify_result_iceberg(event_ptr::Ptr{Nothing})::Cint
    event = unsafe_pointer_to_objref(event_ptr)::Base.Event
    notify(event)
    return 0
end

# A dict of all tasks that are waiting some result from Rust
const tasks_in_flight = IdDict{Task, Int64}()
const preserve_task_lock = Threads.SpinLock()
function preserve_task(x::Task)
    @lock preserve_task_lock begin
        v = get(tasks_in_flight, x, 0)::Int
        tasks_in_flight[x] = v + 1
    end
    nothing
end
function unpreserve_task(x::Task)
    @lock preserve_task_lock begin
        v = get(tasks_in_flight, x, 0)::Int
        if v == 0
            error("unbalanced call to unpreserve_task for $(typeof(x))")
        elseif v == 1
            pop!(tasks_in_flight, x)
        else
            tasks_in_flight[x] = v - 1
        end
    end
    nothing
end

"""
    init_runtime()
    init_runtime(config::IcebergConfig)
    init_runtime(config::IcebergConfig; on_rust_panic::Function)

Initialize the Iceberg runtime.

This starts a `tokio` runtime for handling Iceberg requests.
It must be called before sending a request.
"""
function init_runtime(
    config::StaticConfig=StaticConfig(Threads.nthreads());
    on_rust_panic::Function=default_panic_hook
)
    global _PANIC_HOOK
    @lock _INIT_LOCK begin
        if _ICEBERG_STARTED[]
            return nothing
        end
        _PANIC_HOOK = on_rust_panic
        panic_fn_ptr = @cfunction(iceberg_panic_hook_wrapper, Cint, ())
        fn_ptr = @cfunction(notify_result_iceberg, Cint, (Ptr{Nothing},))
        # Block profiler signals before starting Tokio so its worker threads
        # inherit a mask that excludes SIGUSR2/SIGPROF (see _block_profiler_signals).
        old_mask = _block_profiler_signals()
        try
            res = @ccall rust_lib.iceberg_init_runtime(config::StaticConfig, panic_fn_ptr::Ptr{Nothing}, fn_ptr::Ptr{Nothing})::Cint
            if res != 0
                throw(IcebergException(
                    INTERNAL,
                    "Failed to initialize Iceberg runtime",
                    "iceberg_init_runtime returned $res",
                ))
            end
            _ICEBERG_STARTED[] = true
        finally
            _restore_signal_mask(old_mask)
        end
    end
    return nothing
end

# Parse a Rust error_message (may be in "CODE\tUSER_MSG\tDETAIL" format) and throw.
# Falls back to INTERNAL if the message is not in classified format.
function parse_and_throw(raw_ptr::Ptr{Cchar}, operation::String)
    raw = unsafe_string(raw_ptr)
    @ccall rust_lib.iceberg_destroy_cstring(raw_ptr::Ptr{Cchar})::Cint
    parts = split(raw, '\t'; limit=3)
    if length(parts) == 3
        code_int = tryparse(UInt32, parts[1])
        if !isnothing(code_int)
            try
                throw(IcebergException(IcebergError(code_int), String(parts[2]), String(parts[3])))
            catch e
                e isa IcebergException && rethrow()
                # code_int not a valid IcebergError variant — fall through
            end
        end
    end
    detail = string("failed to process ", operation, " with error: ", raw)
    throw(IcebergException(INTERNAL, "Internal error (please report this as a bug)", detail))
end

macro throw_on_error(response, operation, _exception)
    quote
        if $(esc(response)).result != 0
            parse_and_throw($(esc(response)).error_message, $operation)
        end
    end
end

function ensure_wait(event::Base.Event)
    for _ in 1:20
        try
            return wait(event)
        catch e
            @error "cannot skip this wait point to prevent UB, ignoring exception: $(e)"
        end
    end

    @error "ignored too many wait exceptions, giving up"
    exit(1)
end

function wait_or_cancel(event::Base.Event, response)
    try
        return wait(event)
    catch e
        # Cancel the operation on the Rust side
        if response.context != C_NULL
            @ccall rust_lib.iceberg_cancel_context(response.context::Ptr{Cvoid})::Cint
        end
        ensure_wait(event)
        if response.error_message != C_NULL
            @ccall rust_lib.iceberg_destroy_cstring(response.error_message::Ptr{Cchar})::Cint
        end
        rethrow(e)
    finally
        # Always cleanup the context
        if response.context != C_NULL
            @ccall rust_lib.iceberg_destroy_context(response.context::Ptr{Cvoid})::Cint
        end
    end
end

"""
    async_ccall(f::F, response, preserve_objs...) -> result where F<:Function

Helper function to execute an async FFI call with proper task preservation and error handling.

This function handles the common pattern of:
1. Preserving the current task
2. Creating an event for synchronization
3. Calling an FFI function with GC protection
4. Waiting for the result or canceling on error
5. Unpreserving the task
6. Checking for errors

# Arguments
- `f::F`: A callable that takes (handle) and performs the FFI call
- `response`: Response object to pass to the FFI call
- `preserve_objs...`: Additional objects to preserve with GC.@preserve (e.g., arrays, strings)

# Returns
The result code from the FFI call (0 for success)

# Example
```julia
response = MyResponse()
async_ccall(response, obj1, obj2) do handle
    @ccall rust_lib.my_ffi_function(
        arg1::Type1,
        arg2::Type2,
        response::Ref{MyResponse},
        handle::Ptr{Cvoid}
    )::Cint
end
```
"""
function async_ccall(f::F, response, preserve_objs...) where F<:Function
    ct = current_task()
    event = Base.Event()
    handle = pointer_from_objref(event)

    preserve_task(ct)
    # Collect all objects to preserve in a tuple and unpack them
    objs_tuple = (response, event, preserve_objs...)
    try
        result = GC.@preserve objs_tuple begin
            result = f(handle)
            wait_or_cancel(event, response)
            result
        end
        return result
    finally
        unpreserve_task(ct)
    end
end

"""
    Table

Opaque pointer type representing an Iceberg table handle from the Rust FFI layer.

Create a table using `table_open` and free it with `free_table` when done.
"""
const Table = Ptr{Cvoid}

"""
    ArrowBatch

Structure representing a batch of Arrow data from the Rust FFI layer (Arrow C Data Interface).

# Fields
- `schema::Ptr{Arrow.ArrowSchema}`: Pointer to the struct-typed ArrowSchema; children are the columns.
- `array::Ptr{Arrow.ArrowArray}`: Pointer to the corresponding ArrowArray.
- `rust_ptr::Ptr{Cvoid}`: Rust-side pointer for memory management.

Use `Arrow.from_c_data(batch.schema, batch.array)` to obtain a zero-copy `CImportedArray`.
Materialise or copy any data you need before calling `free_batch`, which releases the Rust memory.
"""
struct ArrowBatch
    schema::Ptr{Arrow.ArrowSchema}
    array::Ptr{Arrow.ArrowArray}
    rust_ptr::Ptr{Cvoid}
end

# Define PropertyEntry before including modules that use it
"""
    PropertyEntry

FFI structure for passing key-value properties to Rust.

# Fields
- `key::Ptr{Cchar}`: Pointer to the key string
- `value::Ptr{Cchar}`: Pointer to the value string
"""
struct PropertyEntry
    key::Ptr{Cchar}
    value::Ptr{Cchar}
end

"""
    Response{T}

Generic response structure for asynchronous operations returning a value of type T.

# Fields
- `result::Cint`: Result code from the operation (0 for success)
- `value::T`: The response value
- `error_message::Ptr{Cchar}`: Error message string if operation failed
- `context::Ptr{Cvoid}`: Context pointer for operation cancellation
"""
mutable struct Response{T}
    result::Cint
    value::T
    error_message::Ptr{Cchar}
    context::Ptr{Cvoid}
end

# Default constructors for common response types
# Note: Table = Ptr{Cvoid}, so Response{Table} and Response{Ptr{Cvoid}} are the same type
Response{Ptr{Cvoid}}() = Response{Ptr{Cvoid}}(-1, C_NULL, C_NULL, C_NULL)
Response{Bool}() = Response{Bool}(-1, false, C_NULL, C_NULL)

# Type aliases for common response types
const TableResponse = Response{Table}

# Include scan modules
include("scan_common.jl")
include("full.jl")
include("incremental.jl")

# Include schema and write support
include("schema.jl")

# Include catalog module
include("catalog.jl")

# Include data file module
include("data_file.jl")

# Include transaction module
include("transaction.jl")

# Include writer module
include("writer.jl")

"""
    IcebergError

Stable semantic error codes returned in `IcebergException`.

These mirror the `IcebergErrorCode` enum in `iceberg_rust_ffi/src/error_codes.rs`
and **must be kept in sync** with that file — numeric values are encoded on the
wire.  The "IcebergError enum sync" testset in `test/error_tests.jl` calls the
Rust FFI function `iceberg_all_error_codes()` to verify both directions of the
mapping at test time.
"""
@enum IcebergError::UInt32 begin
    NOT_FOUND_METADATA       = 101
    NOT_FOUND_DATA_FILE      = 102
    NOT_FOUND_TABLE          = 103
    NOT_FOUND_NAMESPACE      = 104
    NOT_FOUND_SNAPSHOT       = 105
    AUTH_FAILED              = 201
    AUTH_TOKEN_EXPIRED       = 202
    AUTH_INSUFFICIENT        = 203
    DATA_METADATA_INVALID    = 301
    DATA_FILE_CORRUPT        = 302
    DATA_SCHEMA_MISMATCH     = 303
    DATA_TYPE_MISMATCH       = 304
    CATALOG_TABLE_EXISTS     = 401
    CATALOG_NAMESPACE_EXISTS = 402
    CATALOG_NAMESPACE_NOT_EMPTY = 403
    CATALOG_REST_ONLY        = 404
    CATALOG_COMMIT_CONFLICT  = 405
    CATALOG_COMMIT_STATE_UNKNOWN = 406
    CATALOG_UNAVAILABLE      = 407
    STATE_RESOURCE_FREED     = 501
    STATE_TRANSACTION_CONSUMED = 502
    STATE_WRITER_CLOSED      = 503
    IO_NETWORK               = 601
    IO_S3                    = 602
    IO_LOCAL                 = 603
    INTERNAL                 = 900
end

"""
    iceberg_error_name(code::Integer) -> String

Return the name of the [`IcebergError`](@ref) variant for `code`,
or `"UNKNOWN(\$code)"` if the code is not recognised.

Julia's `@enum` already provides `string(::IcebergError)` for known
variants; this helper adds the safe fallback path for raw integer codes
received from the wire or from logs.

# Example
```julia-repl
julia> iceberg_error_name(101)
"NOT_FOUND_METADATA"
julia> iceberg_error_name(999)
"UNKNOWN(999)"
```
"""
function iceberg_error_name(code::Integer)
    try
        string(IcebergError(UInt32(code)))
    catch _
        "UNKNOWN($code)"
    end
end

"""
    IcebergException <: Exception

Exception thrown by all Iceberg operations.

# Fields
- `code::IcebergError`: Stable semantic error code for programmatic branching.
- `msg::String`: Short, user-displayable message.
- `detail::String`: Full technical detail from the Rust layer (suitable for logs).
"""
struct IcebergException <: Exception
    code::IcebergError
    msg::String
    detail::String
end

function Base.showerror(io::IO, e::IcebergException)
    print(io, "IcebergException(", e.code, "): ", e.msg)
    if !isempty(e.detail) && e.detail != e.msg
        print(io, "\n  Detail: ", e.detail)
    end
end

# High-level functions using the async API pattern from RustyObjectStore.jl

"""
    table_open(snapshot_path::String; properties::Dict{String,String}=Dict{String,String}())::Table

Open an Iceberg table from the given snapshot path.

# Arguments
- `snapshot_path::String`: Path to the metadata.json file for the table snapshot
- `properties::Dict{String,String}`: Optional key-value properties for the FileIO configuration.
  By default (empty dict), credentials are read from environment variables (AWS_ACCESS_KEY_ID,
  AWS_SECRET_ACCESS_KEY, AWS_REGION, AWS_ENDPOINT_URL, etc.).

  Common S3 properties include:
  - "s3.endpoint": Custom S3 endpoint URL
  - "s3.access-key-id": AWS access key ID
  - "s3.secret-access-key": AWS secret access key
  - "s3.session-token": AWS session token
  - "s3.region": AWS region
  - "s3.allow-anonymous": Set to "true" for anonymous access (no credentials)

# Example
```julia
# Open with credentials from environment variables (default)
table = table_open("s3://bucket/path/metadata/metadata.json")

# Open with anonymous S3 access
table = table_open(
    "s3://bucket/path/metadata/metadata.json",
    properties=Dict("s3.allow-anonymous" => "true")
)

# Open with custom S3 credentials
table = table_open(
    "s3://bucket/path/metadata/metadata.json",
    properties=Dict(
        "s3.endpoint" => "http://localhost:9000",
        "s3.access-key-id" => "minioadmin",
        "s3.secret-access-key" => "minioadmin",
        "s3.region" => "us-east-1"
    )
)
```
"""
function table_open(snapshot_path::String; properties::Dict{String,String}=Dict{String,String}())
    response = TableResponse()

    # Convert properties dict to array of PropertyEntry structs
    property_entries = [PropertyEntry(pointer(k), pointer(v)) for (k, v) in properties]
    properties_len = length(property_entries)

    async_ccall(response, property_entries, properties) do handle
        @ccall rust_lib.iceberg_table_open(
            snapshot_path::Cstring,
            (properties_len > 0 ? pointer(property_entries) : C_NULL)::Ptr{PropertyEntry},
            properties_len::Csize_t,
            response::Ref{TableResponse},
            handle::Ptr{Cvoid}
        )::Cint
    end

    @throw_on_error(response, "table_open", IcebergException)

    return response.value
end

"""
    free_table(table::Table)

Free the memory associated with an Iceberg table.
"""
function free_table(table::Table)
    @ccall rust_lib.iceberg_table_free(table::Table)::Cvoid
end

"""
    table_location(table::Table)::String

Get the storage location of an Iceberg table.
"""
function table_location(table::Table)
    ptr = @ccall rust_lib.iceberg_table_location(table::Table)::Ptr{Cchar}
    if ptr == C_NULL
        throw(IcebergException(
            STATE_RESOURCE_FREED,
            "Resource has been freed",
            "iceberg_table_location returned null",
        ))
    end
    result = unsafe_string(ptr)
    @ccall rust_lib.iceberg_destroy_cstring(ptr::Ptr{Cchar})::Cint
    return result
end

"""
    table_uuid(table::Table)::String

Get the UUID of an Iceberg table.
"""
function table_uuid(table::Table)
    ptr = @ccall rust_lib.iceberg_table_uuid(table::Table)::Ptr{Cchar}
    if ptr == C_NULL
        throw(IcebergException(
            STATE_RESOURCE_FREED,
            "Resource has been freed",
            "iceberg_table_uuid returned null",
        ))
    end
    result = unsafe_string(ptr)
    @ccall rust_lib.iceberg_destroy_cstring(ptr::Ptr{Cchar})::Cint
    return result
end

"""
    table_format_version(table::Table)::Int64

Get the format version of an Iceberg table (1, 2, or 3).
"""
function table_format_version(table::Table)
    version = @ccall rust_lib.iceberg_table_format_version(table::Table)::Int64
    if version == 0
        throw(IcebergException(
            STATE_RESOURCE_FREED,
            "Resource has been freed",
            "iceberg_table_format_version returned 0",
        ))
    end
    return version
end

"""
    table_last_sequence_number(table::Table)::Int64

Get the last sequence number of an Iceberg table.
"""
function table_last_sequence_number(table::Table)
    seq_num = @ccall rust_lib.iceberg_table_last_sequence_number(table::Table)::Int64
    if seq_num == -1
        throw(IcebergException(
            STATE_RESOURCE_FREED,
            "Resource has been freed",
            "iceberg_table_last_sequence_number returned -1",
        ))
    end
    return seq_num
end

"""
    table_last_updated_ms(table::Table)::Int64

Get the last updated timestamp of an Iceberg table in milliseconds since epoch.
"""
function table_last_updated_ms(table::Table)
    timestamp = @ccall rust_lib.iceberg_table_last_updated_ms(table::Table)::Int64
    if timestamp == -1
        throw(IcebergException(
            STATE_RESOURCE_FREED,
            "Resource has been freed",
            "iceberg_table_last_updated_ms returned -1",
        ))
    end
    return timestamp
end

"""
    table_current_snapshot_id(table::Table)::Union{Int64,Nothing}

Get the current snapshot ID of an Iceberg table.
Returns the snapshot ID if the table has at least one committed snapshot, or `nothing`
if the table has no snapshots yet (e.g. immediately after creation, before any commit).
"""
function table_current_snapshot_id(table::Table)
    id = @ccall rust_lib.iceberg_table_current_snapshot_id(table::Table)::Int64
    return id == -1 ? nothing : id
end

"""
    table_schema(table::Table)::String

Get the current schema of an Iceberg table as a JSON string.

The returned JSON contains the schema definition including field names, types,
and other metadata in the Iceberg schema format.
"""
function table_schema(table::Table)
    ptr = @ccall rust_lib.iceberg_table_schema(table::Table)::Ptr{Cchar}
    if ptr == C_NULL
        throw(IcebergException(
            STATE_RESOURCE_FREED,
            "Resource has been freed",
            "iceberg_table_schema returned null",
        ))
    end
    result = unsafe_string(ptr)
    @ccall rust_lib.iceberg_destroy_cstring(ptr::Ptr{Cchar})::Cint
    return result
end

"""
    table_current_snapshot_summary(table::Table)::Union{Dict{String,String},Nothing}

Current snapshot's summary (`operation` + caller-supplied and computed properties).
`nothing` if the table has no current snapshot; throws if `table` has been freed.
"""
function table_current_snapshot_summary(table::Table)
    if table == C_NULL
        throw(IcebergException(
            STATE_RESOURCE_FREED,
            "Resource has been freed",
            "Table has been freed",
        ))
    end
    ptr = @ccall rust_lib.iceberg_table_current_snapshot_summary(table::Table)::Ptr{Cchar}
    if ptr == C_NULL
        return nothing
    end
    json = unsafe_string(ptr)
    @ccall rust_lib.iceberg_destroy_cstring(ptr::Ptr{Cchar})::Cint
    return Dict{String,String}(JSON.parse(json))
end

end # module RustyIceberg
