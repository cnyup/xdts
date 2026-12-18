package v1alpha1

// CapabilityAtomicLoadReceipt indicates support for InnoDB receipts and their
// transaction provenance in the source binlog.
const CapabilityAtomicLoadReceipt = "atomic-load-receipt"

// CapabilityAtomicReceiptGC indicates support for checkpoint-based receipt collection.
const CapabilityAtomicReceiptGC = "atomic-receipt-gc"

// CapabilityAtomicCommandReceiptGC covers command completion and receipt collection.
const CapabilityAtomicCommandReceiptGC = "atomic-command-receipt-gc"
