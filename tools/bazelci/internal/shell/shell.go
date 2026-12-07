// Package shell writes the command lines tools/bazelci's programs print, so a reader can run them
// again in a POSIX shell.
package shell

import "strings"

// Quote is s as one word of a POSIX shell: as it is where it holds only characters no shell reads
// apart, else in single quotes.
func Quote(s string) string {
	if s != "" && strings.IndexFunc(s, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("-_./=:,@+%", r))
	}) < 0 {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}
