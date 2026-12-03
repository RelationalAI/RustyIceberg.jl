/// Transaction support for iceberg_rust_ffi
///
/// This module provides FFI bindings for the iceberg-rust Transaction API,
/// enabling Julia to create transactions, add data files via FastAppendAction,
/// and commit changes to Iceberg tables.
use crate::catalog::IcebergCatalog;
use crate::error_codes::{classified_error, classify_commit, IcebergErrorCode};
use crate::response::IcebergBoxedResponse;
use crate::table::IcebergTable;
use crate::util::parse_properties;
use crate::{IcebergDataFiles, PropertyEntry};
use iceberg::spec::DataFile;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::TableRequirement;
use std::collections::HashMap;

// FFI exports
use object_store_ffi::{
    export_runtime_op, with_cancellation, CResult, NotifyGuard, ResponseGuard, RT,
};
use std::ffi::c_void;

/// Opaque transaction handle for FFI
/// Stores the Transaction struct which holds table reference and pending actions
pub struct IcebergTransaction {
    transaction: Option<Transaction>,
}

unsafe impl Send for IcebergTransaction {}
unsafe impl Sync for IcebergTransaction {}

impl IcebergTransaction {
    /// Create a new transaction from a table
    pub fn new(table: &iceberg::table::Table) -> Self {
        IcebergTransaction {
            transaction: Some(Transaction::new(table)),
        }
    }

    /// Take ownership of the inner transaction (for operations that consume it)
    pub fn take(&mut self) -> Option<Transaction> {
        self.transaction.take()
    }

    /// Replace the inner transaction
    pub fn replace(&mut self, tx: Transaction) {
        self.transaction = Some(tx);
    }
}

/// Opaque handle for accumulating data files for a FastAppendAction
///
/// Since iceberg-rust's FastAppendAction is not publicly exported, we store
/// the accumulated data files here and create the actual action at apply time.
pub struct IcebergFastAppendAction {
    data_files: Vec<DataFile>,
}

unsafe impl Send for IcebergFastAppendAction {}
unsafe impl Sync for IcebergFastAppendAction {}

impl IcebergFastAppendAction {
    /// Create a new empty fast append action
    pub fn new() -> Self {
        IcebergFastAppendAction {
            data_files: Vec::new(),
        }
    }

    /// Add data files to the accumulated list
    pub fn add_data_files(&mut self, files: Vec<DataFile>) {
        self.data_files.extend(files);
    }

    /// Take all accumulated data files
    pub fn take_data_files(&mut self) -> Vec<DataFile> {
        std::mem::take(&mut self.data_files)
    }
}

/// Opaque handle accumulating data files for an OverwriteAction.
#[derive(Default)]
pub struct IcebergOverwriteAction {
    added_files: Vec<DataFile>,
    deleted_files: Vec<DataFile>,
    /// Custom snapshot summary properties, merged with iceberg-rust's computed ones
    /// (which win on key collision).
    snapshot_properties: HashMap<String, String>,
    /// Extra requirements to assert on commit, on top of (or in place of) the ones this
    /// action derives automatically. See `OverwriteAction::assert_requirements`.
    extra_requirements: Vec<TableRequirement>,
}

unsafe impl Send for IcebergOverwriteAction {}
unsafe impl Sync for IcebergOverwriteAction {}

impl IcebergOverwriteAction {
    pub fn new() -> Self {
        Self::default()
    }
}

/// Type alias for transaction response
pub type IcebergTransactionResponse = IcebergBoxedResponse<IcebergTransaction>;

/// Free a transaction
#[no_mangle]
pub extern "C" fn iceberg_transaction_free(transaction: *mut IcebergTransaction) {
    if !transaction.is_null() {
        unsafe {
            let _ = Box::from_raw(transaction);
        }
    }
}

/// Free a fast append action
#[no_mangle]
pub extern "C" fn iceberg_fast_append_action_free(action: *mut IcebergFastAppendAction) {
    if !action.is_null() {
        unsafe {
            let _ = Box::from_raw(action);
        }
    }
}

/// Create a new FastAppendAction
///
/// This is a synchronous operation. The action can accumulate data files
/// via `iceberg_fast_append_action_add_data_files` before being applied
/// to the transaction with `iceberg_fast_append_action_apply`.
///
/// # Safety
/// The returned action must be freed with `iceberg_fast_append_action_free` when no longer needed.
#[no_mangle]
pub extern "C" fn iceberg_fast_append_action_new() -> *mut IcebergFastAppendAction {
    let action = IcebergFastAppendAction::new();
    Box::into_raw(Box::new(action))
}

/// Add data files to a FastAppendAction
///
/// This can be called multiple times to accumulate data files from multiple
/// writers before applying the action.
///
/// The data_files handle is consumed by this operation - the data files are
/// moved into the action and the handle becomes empty.
///
/// Returns 0 on success, non-zero on error.
#[no_mangle]
pub extern "C" fn iceberg_fast_append_action_add_data_files(
    action: *mut IcebergFastAppendAction,
    data_files: *mut IcebergDataFiles,
    error_message_out: *mut *mut std::ffi::c_char,
) -> i32 {
    let set_error = |msg: &str, out: *mut *mut std::ffi::c_char| {
        if !out.is_null() {
            if let Ok(c_str) = std::ffi::CString::new(msg) {
                unsafe {
                    *out = c_str.into_raw();
                }
            }
        }
    };

    if action.is_null() {
        set_error("Null action pointer provided", error_message_out);
        return 1;
    }
    if data_files.is_null() {
        set_error("Null data_files pointer provided", error_message_out);
        return 1;
    }

    let action_ref = unsafe { &mut *action };
    let df_ref = unsafe { &mut *data_files };

    // Take the data files
    let files = std::mem::take(&mut df_ref.data_files);

    // Add data files to the action
    action_ref.add_data_files(files);

    0
}

/// Apply a FastAppendAction to a transaction
///
/// This consumes the action's data files and applies them to the transaction.
/// The action handle should be freed after calling this.
///
/// Returns 0 on success, non-zero on error.
#[no_mangle]
pub extern "C" fn iceberg_fast_append_action_apply(
    action: *mut IcebergFastAppendAction,
    transaction: *mut IcebergTransaction,
    error_message_out: *mut *mut std::ffi::c_char,
) -> i32 {
    let set_error = |msg: &str, out: *mut *mut std::ffi::c_char| {
        if !out.is_null() {
            if let Ok(c_str) = std::ffi::CString::new(msg) {
                unsafe {
                    *out = c_str.into_raw();
                }
            }
        }
    };

    if action.is_null() {
        set_error("Null action pointer provided", error_message_out);
        return 1;
    }
    if transaction.is_null() {
        set_error("Null transaction pointer provided", error_message_out);
        return 1;
    }

    let action_ref = unsafe { &mut *action };
    let tx_ref = unsafe { &mut *transaction };

    // Take the accumulated data files
    let files = action_ref.take_data_files();

    // Take the transaction
    let tx = match tx_ref.take() {
        Some(t) => t,
        None => {
            set_error(
                &format!(
                    "{}\t{}\tTransaction already consumed",
                    IcebergErrorCode::STATE_TRANSACTION_CONSUMED as u32,
                    "Transaction has already been committed or rolled back"
                ),
                error_message_out,
            );
            return 1;
        }
    };

    // Create the actual FastAppendAction from the transaction and add all files
    let fast_append_action = tx.fast_append().add_data_files(files);

    // Apply the action to the transaction
    match fast_append_action.apply(tx) {
        Ok(new_tx) => {
            tx_ref.replace(new_tx);
            0
        }
        Err(e) => {
            set_error(
                &format!("Failed to apply fast append: {}", e),
                error_message_out,
            );
            1
        }
    }
}

/// Create a new transaction from a table
///
/// This is a synchronous operation since creating a transaction doesn't involve I/O.
/// Returns a pointer to the new transaction, or null if the table pointer is null.
///
/// # Safety
/// The table pointer must be valid and the returned transaction must be freed
/// with `iceberg_transaction_free` when no longer needed.
#[no_mangle]
pub extern "C" fn iceberg_transaction_new(table: *mut IcebergTable) -> *mut IcebergTransaction {
    if table.is_null() {
        return std::ptr::null_mut();
    }

    // Get reference to table
    let table_ref = unsafe { &*table };

    // Create transaction
    let tx = IcebergTransaction::new(&table_ref.table);

    Box::into_raw(Box::new(tx))
}

// Commit a transaction to the catalog
//
// This consumes the transaction and returns the updated table.
// After calling this, the transaction handle should be freed but the
// transaction itself has been consumed and cannot be used again.
export_runtime_op!(
    iceberg_transaction_commit,
    crate::IcebergTableResponse,
    || {
        if transaction.is_null() {
            return Err(classified_error(IcebergErrorCode::STATE_RESOURCE_FREED, "Resource has been freed", "Null transaction pointer provided"));
        }
        if catalog.is_null() {
            return Err(classified_error(IcebergErrorCode::STATE_RESOURCE_FREED, "Resource has been freed", "Null catalog pointer provided"));
        }

        // Get references
        let tx_ref = unsafe { &mut *transaction };
        let catalog_ref = unsafe { &*catalog };

        Ok((tx_ref, catalog_ref))
    },
    result_tuple,
    async {
        let (tx_ref, catalog_ref) = result_tuple;

        let tx = tx_ref.take()
            .ok_or_else(|| classified_error(IcebergErrorCode::STATE_TRANSACTION_CONSUMED, "Transaction has already been committed or rolled back", "Transaction already consumed"))?;

        let catalog = catalog_ref.get_catalog()
            .ok_or_else(|| classified_error(IcebergErrorCode::STATE_RESOURCE_FREED, "Resource has been freed", "Catalog not initialized"))?;

        let updated_table = tx.commit(catalog).await.map_err(|e| classify_commit(e))?;

        Ok::<IcebergTable, anyhow::Error>(IcebergTable { table: updated_table })
    },
    transaction: *mut IcebergTransaction,
    catalog: *mut IcebergCatalog
);

/// Free an overwrite action.
#[no_mangle]
pub extern "C" fn iceberg_overwrite_action_free(action: *mut IcebergOverwriteAction) {
    if !action.is_null() {
        unsafe {
            let _ = Box::from_raw(action);
        }
    }
}

/// Create a new OverwriteAction.
///
/// # Safety
/// The returned action must be freed with `iceberg_overwrite_action_free` when no longer needed.
#[no_mangle]
pub extern "C" fn iceberg_overwrite_action_new() -> *mut IcebergOverwriteAction {
    Box::into_raw(Box::new(IcebergOverwriteAction::new()))
}

/// Add data files to write in the overwrite snapshot.
///
/// The data_files handle is consumed — its files are moved into the action.
/// Returns 0 on success, non-zero on error.
#[no_mangle]
pub extern "C" fn iceberg_overwrite_action_add_data_files(
    action: *mut IcebergOverwriteAction,
    data_files: *mut IcebergDataFiles,
    error_message_out: *mut *mut std::ffi::c_char,
) -> i32 {
    let set_error = |msg: &str, out: *mut *mut std::ffi::c_char| {
        if !out.is_null() {
            if let Ok(c_str) = std::ffi::CString::new(msg) {
                unsafe {
                    *out = c_str.into_raw();
                }
            }
        }
    };
    if action.is_null() {
        set_error("Null action pointer provided", error_message_out);
        return 1;
    }
    if data_files.is_null() {
        set_error("Null data_files pointer provided", error_message_out);
        return 1;
    }
    let action_ref = unsafe { &mut *action };
    let df_ref = unsafe { &mut *data_files };
    action_ref
        .added_files
        .extend(std::mem::take(&mut df_ref.data_files));
    0
}

/// Set custom snapshot summary properties for the commit this action produces. Merged
/// with iceberg-rust's computed properties, which win on key collision.
///
/// Copies `properties`. Returns 0 on success, non-zero on error.
#[no_mangle]
pub extern "C" fn iceberg_overwrite_action_set_snapshot_properties(
    action: *mut IcebergOverwriteAction,
    properties: *const PropertyEntry,
    properties_len: usize,
    error_message_out: *mut *mut std::ffi::c_char,
) -> i32 {
    let set_error = |msg: &str, out: *mut *mut std::ffi::c_char| {
        if !out.is_null() {
            if let Ok(c_str) = std::ffi::CString::new(msg) {
                unsafe {
                    *out = c_str.into_raw();
                }
            }
        }
    };
    if action.is_null() {
        set_error("Null action pointer provided", error_message_out);
        return 1;
    }
    let props: HashMap<String, String> = match parse_properties(properties, properties_len) {
        Ok(props) => props,
        Err(e) => {
            set_error(
                &format!("Failed to parse snapshot properties: {}", e),
                error_message_out,
            );
            return 1;
        }
    };
    let action_ref = unsafe { &mut *action };
    action_ref.snapshot_properties.extend(props);
    0
}

/// Assert additional table requirements before this commit is attempted, alongside the ones
/// this action derives automatically from the table it's applied to (currently: a UUID match,
/// and a ref-snapshot-id match for the branch this commit targets).
///
/// `requirements_json` must be a JSON array of Iceberg REST catalog `TableRequirement` objects,
/// e.g. `[{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 100}]` -- the exact
/// shape the REST catalog protocol itself uses. A supplied requirement of the same kind as one
/// this action would otherwise derive automatically (a UUID match, or a ref-snapshot-id match
/// for the same ref) replaces the derived one, rather than producing a duplicate -- e.g. to
/// assert a pinned base snapshot id that differs from whatever the table this transaction was
/// created from currently reports, supply your own `assert-ref-snapshot-id` requirement here.
/// Any other requirement kind is added alongside the derived ones. Calling this more than once
/// accumulates requirements rather than replacing the whole set. Supplied requirements are
/// checked only by the catalog, and every one is sent, so contradictory ones fail the commit.
///
/// Copies `requirements_json`. Returns 0 on success, non-zero on error (including malformed JSON).
#[no_mangle]
pub extern "C" fn iceberg_overwrite_action_assert_requirements(
    action: *mut IcebergOverwriteAction,
    requirements_json: *const std::ffi::c_char,
    error_message_out: *mut *mut std::ffi::c_char,
) -> i32 {
    let set_error = |msg: &str, out: *mut *mut std::ffi::c_char| {
        if !out.is_null() {
            if let Ok(c_str) = std::ffi::CString::new(msg) {
                unsafe {
                    *out = c_str.into_raw();
                }
            }
        }
    };
    if action.is_null() {
        set_error("Null action pointer provided", error_message_out);
        return 1;
    }
    if requirements_json.is_null() {
        set_error("Null requirements_json pointer provided", error_message_out);
        return 1;
    }
    let json_str = match unsafe { std::ffi::CStr::from_ptr(requirements_json) }.to_str() {
        Ok(s) => s,
        Err(e) => {
            set_error(
                &format!("requirements_json is not valid UTF-8: {}", e),
                error_message_out,
            );
            return 1;
        }
    };
    let requirements: Vec<TableRequirement> = match serde_json::from_str(json_str) {
        Ok(r) => r,
        Err(e) => {
            set_error(
                &format!("Failed to parse requirements_json: {}", e),
                error_message_out,
            );
            return 1;
        }
    };
    let action_ref = unsafe { &mut *action };
    action_ref.extra_requirements.extend(requirements);
    0
}

/// Mark data files for deletion in the overwrite snapshot.
///
/// The data_files handle is consumed — its files are moved into the action.
/// Returns 0 on success, non-zero on error.
#[no_mangle]
pub extern "C" fn iceberg_overwrite_action_delete_data_files(
    action: *mut IcebergOverwriteAction,
    data_files: *mut IcebergDataFiles,
    error_message_out: *mut *mut std::ffi::c_char,
) -> i32 {
    let set_error = |msg: &str, out: *mut *mut std::ffi::c_char| {
        if !out.is_null() {
            if let Ok(c_str) = std::ffi::CString::new(msg) {
                unsafe {
                    *out = c_str.into_raw();
                }
            }
        }
    };
    if action.is_null() {
        set_error("Null action pointer provided", error_message_out);
        return 1;
    }
    if data_files.is_null() {
        set_error("Null data_files pointer provided", error_message_out);
        return 1;
    }
    let action_ref = unsafe { &mut *action };
    let df_ref = unsafe { &mut *data_files };
    action_ref
        .deleted_files
        .extend(std::mem::take(&mut df_ref.data_files));
    0
}

/// Apply an OverwriteAction to a transaction.
///
/// Consumes the action's file lists and applies them to the transaction via
/// `Transaction::overwrite()`. The action handle should be freed after this call.
/// Returns 0 on success, non-zero on error.
#[no_mangle]
pub extern "C" fn iceberg_overwrite_action_apply(
    action: *mut IcebergOverwriteAction,
    transaction: *mut IcebergTransaction,
    error_message_out: *mut *mut std::ffi::c_char,
) -> i32 {
    let set_error = |msg: &str, out: *mut *mut std::ffi::c_char| {
        if !out.is_null() {
            if let Ok(c_str) = std::ffi::CString::new(msg) {
                unsafe {
                    *out = c_str.into_raw();
                }
            }
        }
    };
    if action.is_null() {
        set_error("Null action pointer provided", error_message_out);
        return 1;
    }
    if transaction.is_null() {
        set_error("Null transaction pointer provided", error_message_out);
        return 1;
    }
    let action_ref = unsafe { &mut *action };
    let tx_ref = unsafe { &mut *transaction };

    let added = std::mem::take(&mut action_ref.added_files);
    let deleted = std::mem::take(&mut action_ref.deleted_files);
    let snapshot_properties = std::mem::take(&mut action_ref.snapshot_properties);
    let extra_requirements = std::mem::take(&mut action_ref.extra_requirements);

    let tx = match tx_ref.take() {
        Some(t) => t,
        None => {
            set_error(
                &format!(
                    "{}\t{}\tTransaction already consumed",
                    IcebergErrorCode::STATE_TRANSACTION_CONSUMED as u32,
                    "Transaction has already been committed or rolled back"
                ),
                error_message_out,
            );
            return 1;
        }
    };

    let overwrite_action = tx
        .overwrite()
        .add_data_files(added)
        .delete_data_files(deleted)
        .set_snapshot_properties(snapshot_properties)
        .assert_requirements(extra_requirements);

    match overwrite_action.apply(tx) {
        Ok(new_tx) => {
            tx_ref.replace(new_tx);
            0
        }
        Err(e) => {
            set_error(
                &format!("Failed to apply overwrite: {}", e),
                error_message_out,
            );
            1
        }
    }
}
