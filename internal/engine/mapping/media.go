package mapping

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"unicode"

	metav1 "xdts.io/mysql/proto/meta/v1"
)

type mediaPattern struct {
	kind       string
	values     []string
	expression *regexp.Regexp
	// userSchemas is set on the source pattern of a schema: a wildcard or an expression in it
	// does not take in the schemas that MySQL keeps for itself. A name or a range still does.
	userSchemas bool
}

func (p mediaPattern) matches(value string) bool {
	if p.kind == "wildcard" {
		if p.userSchemas && isSystemSchema(value) {
			return false
		}
		return p.expression == nil || p.expression.MatchString(value)
	}
	for _, name := range p.values {
		if strings.EqualFold(name, value) {
			return true
		}
	}
	return false
}

type mediaMapping struct {
	source, target mediaPattern
}

func (m mediaMapping) mapName(value string) (string, error) {
	if !m.source.matches(value) || (value != "" && !metav1.ValidIdentifier(value)) {
		return "", errors.New("event media is outside source pattern or has invalid identifier")
	}
	switch m.target.kind {
	case "wildcard":
		return value, nil
	case "single":
		return m.target.values[0], nil
	case "range":
		for index, name := range m.source.values {
			if strings.EqualFold(name, value) {
				return m.target.values[index], nil
			}
		}
		return "", errors.New("event media is outside source range")
	}
	return "", errors.New("unsupported media pattern")
}

// isSystemSchema reports whether name is one of the schemas that MySQL keeps for itself. Their
// tables are not the user's: the grant tables of the source would be written over the ones of the
// target, and performance_schema cannot be loaded at all.
func isSystemSchema(name string) bool {
	switch strings.ToLower(name) {
	case "mysql", "sys", "information_schema", "performance_schema":
		return true
	}
	return false
}

func parseMediaPattern(pattern string) (mediaPattern, error) {
	if err := validatePatternText(pattern); err != nil {
		return mediaPattern{}, err
	}
	if pattern == "" || pattern == "*" {
		return mediaPattern{kind: "wildcard"}, nil
	}
	// Bracket ranges expand to inclusive numeric shards while preserving zero
	// padding for names such as offer[0001-0128].
	expression := regexp.MustCompile(`^([A-Za-z_][A-Za-z0-9_$]*)\[([0-9]+)-([0-9]+)\]([A-Za-z0-9_$]*)$`)
	if groups := expression.FindStringSubmatch(pattern); groups != nil {
		first, err := strconv.Atoi(groups[2])
		if err != nil {
			return mediaPattern{}, errors.New("invalid media range")
		}
		last, err := strconv.Atoi(groups[3])
		if err != nil || last < first || last-first > 100000 {
			return mediaPattern{}, errors.New("invalid media range bounds")
		}
		width := 0
		if len(groups[2]) == len(groups[3]) && strings.HasPrefix(groups[2], "0") {
			width = len(groups[2])
		}
		values := make([]string, 0, last-first+1)
		for index := 0; index <= last-first; index++ {
			value := first + index
			number := strconv.Itoa(value)
			if width > 0 {
				number = fmt.Sprintf("%0*d", width, value)
			}
			name := groups[1] + number + groups[4]
			if !metav1.ValidIdentifier(name) {
				return mediaPattern{}, errors.New("media range generates an invalid identifier")
			}
			values = append(values, name)
		}
		return mediaPattern{kind: "range", values: values}, nil
	}
	if strings.ContainsAny(pattern, `*?+|(){}[]\$^.`) {
		// Translate star and question-mark patterns into full-name regular
		// expressions; explicit regular expressions retain their operators.
		regex := pattern
		if !strings.ContainsAny(pattern, `+|(){}[]\$^.`) {
			var b strings.Builder
			for _, char := range pattern {
				switch char {
				case '*':
					b.WriteString(".*")
				case '?':
					b.WriteString(".")
				default:
					b.WriteString(regexp.QuoteMeta(string(char)))
				}
			}
			regex = b.String()
		}
		compiled, err := regexp.Compile("(?i)^(?:" + regex + ")$")
		if err != nil {
			return mediaPattern{}, errors.New("invalid media expression")
		}
		return mediaPattern{kind: "wildcard", expression: compiled}, nil
	}
	if !metav1.ValidIdentifier(pattern) {
		return mediaPattern{}, errors.New("invalid media identifier")
	}
	return mediaPattern{kind: "single", values: []string{pattern}}, nil
}

func validatePatternText(pattern string) error {
	if len(pattern) > 512 {
		return errors.New("media expression exceeds 512 bytes")
	}
	for _, char := range pattern {
		if unicode.IsControl(char) || unicode.IsSpace(char) || strings.ContainsRune("`;'\"", char) {
			return errors.New("media expression contains unsupported characters")
		}
	}
	return nil
}

// ValidateMediaPattern checks selector syntax before media configuration is persisted.
func ValidateMediaPattern(pattern string) error { _, err := parseMediaPattern(pattern); return err }

func compileMedia(source, target string) (mediaMapping, error) {
	left, err := parseMediaPattern(source)
	if err != nil {
		return mediaMapping{}, err
	}
	right, err := parseMediaPattern(target)
	if err != nil {
		return mediaMapping{}, err
	}
	if right.kind == "range" && (left.kind != "range" || len(left.values) != len(right.values)) {
		return mediaMapping{}, errors.New("source and target media ranges must have equal size")
	}
	return mediaMapping{source: left, target: right}, nil
}
