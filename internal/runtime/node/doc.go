// Package node implements the Node.js runtime engine.
//
// Invocation result capture is opt-in. Captured values must be JSON-compatible
// plain objects, arrays, or primitives and fit within the 1 MiB response frame.
// JavaScript numbers use IEEE-754 precision, so integers above 2^53 may not be
// represented exactly; result behavior can therefore differ from Python.
package node
