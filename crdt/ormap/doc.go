// Package ormap implements the observed-remove map with add-wins keys and one
// entry per dot; among live entries of a key the largest Lamport timestamp
// gives the value (tech.md §5.4, D5).
package ormap
