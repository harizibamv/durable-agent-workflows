// Package durable is a library for writing workflows as ordinary Go functions that survive crashes, deployments and
// long waits.
//
// A workflow function runs from the top each time a worker picks it up. Every durable call (Step, SideEffect,
// WaitSignal, Sleep, Now, NewID, Version) is numbered. If the journal already holds its result, the result is
// returned without doing the work again. Otherwise the work is done and recorded.
//
// Rules for workflow code:
//   - Branch only on inputs and on values returned by durable calls.
//   - Do not use time.Now, random numbers, goroutines, channels, network or disk directly.
//   - Deferred functions run whenever a workflow suspends, so they must not have side effects.
//   - Work that must not happen twice belongs in SideEffect. A Step can run again if a worker crashes after doing the
//     work and before recording it.
package durable
