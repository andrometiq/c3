// Package adaptercore holds what every C3 adapter (cmd/c3-*-adapter) does the same way: the routes a session holds,
// the tool calls that wait for the broker, and the texts an agent reads.
//
// One process may hold many sessions, so nothing here is kept in a package variable, and nothing here reads stdin or
// writes stdout.
package adaptercore
