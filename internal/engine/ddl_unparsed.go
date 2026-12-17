package engine

import (
	"strings"
)

// The parser reads most of the DDL MySQL accepts, but not all of it, and a statement it
// cannot read may still change a table that is replicated. The leading words of such a
// statement say that it is DDL for a table and which tables it names, which is enough
// to decide whether it can be left out. This reads those words and nothing more: it is
// not a parser, and a statement it cannot place is not taken to be table DDL.

// ddlWords reads the tokens at the start of a statement: words, quoted names, and single
// punctuation bytes. Whitespace and comments between them are skipped.
type ddlWords struct {
	text string
	pos  int
}

func (w *ddlWords) skipSpaceAndComments() {
	for w.pos < len(w.text) {
		rest := w.text[w.pos:]
		switch {
		case rest[0] == ' ' || rest[0] == '\t' || rest[0] == '\r' || rest[0] == '\n':
			w.pos++
		case strings.HasPrefix(rest, "/*"):
			end := strings.Index(rest[2:], "*/")
			if end < 0 {
				w.pos = len(w.text)
				return
			}
			w.pos += end + 4
		case rest[0] == '#' || strings.HasPrefix(rest, "-- ") || strings.HasPrefix(rest, "--\t") || rest == "--":
			end := strings.IndexByte(rest, '\n')
			if end < 0 {
				w.pos = len(w.text)
				return
			}
			w.pos += end + 1
		default:
			return
		}
	}
}

// next returns the next token. A quoted name comes back without its quotes and with
// quoted set. ok is false at the end of the text.
func (w *ddlWords) next() (token string, quoted, ok bool) {
	w.skipSpaceAndComments()
	if w.pos >= len(w.text) {
		return "", false, false
	}
	switch c := w.text[w.pos]; {
	case c == '`':
		var name strings.Builder
		for i := w.pos + 1; i < len(w.text); i++ {
			if w.text[i] != '`' {
				name.WriteByte(w.text[i])
				continue
			}
			if i+1 < len(w.text) && w.text[i+1] == '`' {
				name.WriteByte('`')
				i++
				continue
			}
			w.pos = i + 1
			return name.String(), true, true
		}
		// An unterminated name is not a name at all.
		w.pos = len(w.text)
		return "", false, false
	case wordByte(c):
		start := w.pos
		for w.pos < len(w.text) && wordByte(w.text[w.pos]) {
			w.pos++
		}
		return w.text[start:w.pos], false, true
	default:
		w.pos++
		return string(c), false, true
	}
}

// accept consumes the next token if it is one of the keywords, in any case.
func (w *ddlWords) accept(keywords ...string) (string, bool) {
	saved := w.pos
	token, quoted, ok := w.next()
	if ok && !quoted {
		for _, keyword := range keywords {
			if strings.EqualFold(token, keyword) {
				return keyword, true
			}
		}
	}
	w.pos = saved
	return "", false
}

// acceptAll consumes keywords of the set for as long as they come.
func (w *ddlWords) acceptAll(keywords ...string) {
	for {
		if _, ok := w.accept(keywords...); !ok {
			return
		}
	}
}

// skipTo consumes tokens up to and including the keyword, and stops without finding it at
// the first parenthesis or the end of the text.
func (w *ddlWords) skipTo(keyword string) bool {
	for {
		token, quoted, ok := w.next()
		if !ok || !quoted && token == "(" {
			return false
		}
		if !quoted && strings.EqualFold(token, keyword) {
			return true
		}
	}
}

// name reads a table name, `table` or `schema`.`table`, filling in the schema the
// statement ran in when it does not name one.
func (w *ddlWords) name(defaultSchema string) (ddlTable, bool) {
	first, quoted, ok := w.next()
	if !ok || !quoted && !wordByte(first[0]) {
		return ddlTable{}, false
	}
	saved := w.pos
	if dot, _, ok := w.next(); ok && dot == "." {
		second, quotedSecond, ok := w.next()
		if !ok || !quotedSecond && !wordByte(second[0]) {
			return ddlTable{}, false
		}
		return ddlTable{schema: first, name: second}, true
	}
	w.pos = saved
	return ddlTable{schema: defaultSchema, name: first}, true
}

// names reads one table name, or with several set a comma separated list of them. In a
// rename the new name follows its old one after TO.
func (w *ddlWords) names(defaultSchema string, several, rename bool) []ddlTable {
	var tables []ddlTable
	for {
		table, ok := w.name(defaultSchema)
		if !ok {
			return tables
		}
		tables = append(tables, table)
		if rename {
			if _, ok := w.accept("TO"); !ok {
				return tables
			}
			if table, ok = w.name(defaultSchema); !ok {
				return tables
			}
			tables = append(tables, table)
		}
		if _, ok := w.accept(","); !ok || !several && !rename {
			return tables
		}
	}
}

// unparsedTableDDL reads the head of a statement that the parser could not read. It
// reports whether the statement is DDL for a table, and which tables it names, qualified
// with the schema it ran in where it names none. A statement that is table DDL but whose
// names could not be read has none.
func unparsedTableDDL(query, schema string) (tables []ddlTable, tableDDL bool) {
	words := &ddlWords{text: query}
	head, ok := words.accept("ALTER", "CREATE", "DROP", "RENAME", "TRUNCATE")
	if !ok {
		return nil, false
	}
	switch head {
	case "ALTER":
		words.acceptAll("ONLINE", "OFFLINE", "IGNORE")
		if _, ok = words.accept("TABLE"); ok {
			return words.names(schema, false, false), true
		}
	case "CREATE":
		words.acceptAll("TEMPORARY")
		if _, ok = words.accept("TABLE"); ok {
			if _, ok = words.accept("IF"); ok {
				words.acceptAll("NOT", "EXISTS")
			}
			return words.names(schema, false, false), true
		}
		words.acceptAll("UNIQUE", "FULLTEXT", "SPATIAL")
		if _, ok = words.accept("INDEX"); ok {
			if !words.skipTo("ON") {
				return nil, true
			}
			return words.names(schema, false, false), true
		}
	case "DROP":
		words.acceptAll("TEMPORARY")
		if _, ok = words.accept("TABLE"); ok {
			if _, ok = words.accept("IF"); ok {
				words.acceptAll("EXISTS")
			}
			return words.names(schema, true, false), true
		}
		if _, ok = words.accept("INDEX"); ok {
			if !words.skipTo("ON") {
				return nil, true
			}
			return words.names(schema, false, false), true
		}
	case "RENAME":
		if _, ok = words.accept("TABLE"); ok {
			return words.names(schema, true, true), true
		}
	case "TRUNCATE":
		words.acceptAll("TABLE")
		return words.names(schema, false, false), true
	}
	return nil, false
}

func wordByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '$' || c >= 0x80
}
