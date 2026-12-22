// Package cmdline parses the command lines passed to `rabbit run`.
package cmdline

import (
	"errors"
	"strings"
)

// Split a command line into arguments honouring single quotes, double quotes
// and backslash escapes. Like a minimal POSIX shell, but without any expansion.
func Split(s string) ([]string, error) {
	var args []string
	var cur strings.Builder
	inArg := false
	var quote rune
	escaped := false

	for _, r := range s {
		switch {
		case escaped:
			cur.WriteRune(r)
			escaped = false
		case quote == '\'':
			if r == '\'' {
				quote = 0
			} else {
				cur.WriteRune(r)
			}
		case quote == '"':
			switch r {
			case '"':
				quote = 0
			case '\\':
				escaped = true
			default:
				cur.WriteRune(r)
			}
		case r == '\\':
			escaped, inArg = true, true
		case r == '\'' || r == '"':
			quote, inArg = r, true
		case r == ' ' || r == '\t' || r == '\n' || r == '\r':
			if inArg {
				args = append(args, cur.String())
				cur.Reset()
				inArg = false
			}
		default:
			cur.WriteRune(r)
			inArg = true
		}
	}
	if escaped {
		return nil, errors.New("trailing backslash in command")
	}
	if quote != 0 {
		return nil, errors.New("unterminated quote in command")
	}
	if inArg {
		args = append(args, cur.String())
	}
	return args, nil
}
