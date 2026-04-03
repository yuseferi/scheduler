// Package scheduler provides delayed job scheduling with distributed workers,
// retries, lease-based processing, and a pluggable storage abstraction.
//
// Delivery semantics are at-least-once. Handlers should be idempotent.
package scheduler
