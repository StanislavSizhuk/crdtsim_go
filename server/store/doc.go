// Package store keeps the data of the shared lists server in PostgreSQL
// (tech.md §22.6): the schema, its embedded migrations and the queries of the
// server. With its test helper storetest it is the only package that imports
// pgx (§2), so no pgx type appears in its API.
package store
