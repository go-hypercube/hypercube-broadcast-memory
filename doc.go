// Package memory provides exact-channel ephemeral fanout inside one process.
// Each instance is isolated, even with matching namespaces. It is never an
// automatic fallback for shared backends. Submission does not imply delivery.
package memory
