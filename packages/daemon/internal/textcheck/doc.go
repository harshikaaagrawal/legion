// Package textcheck holds the tests whose subject is text rather than behaviour: Go source
// parsed for a lint rule, a README, a guide, a prompt, a pinned constant. None of them needs a
// database or a container, so they are kept apart from the product packages whose suites do.
// Each reaches its subject by a relative path from this directory, but the checks that hold the
// guide's phase entry and migration pages to the daemon's migrations import
// internal/store/migrations. Its closure is those migrations and the rule of their names, so each
// migration entry and each way back held to a migration's header reads the set the daemon embeds,
// and no other daemon file joins this job's filter.
package textcheck
