package mapping

import (
	"errors"
	"regexp"
	"sort"
	"strings"

	"xdts.io/mysql/internal/engine/row"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	valuev1alpha1 "xdts.io/mysql/proto/value/v1alpha1"
)

type columnRule struct {
	source     string
	target     string
	expression *regexp.Regexp
	template   []nameTemplatePart
}

func (r columnRule) matches(name string) bool {
	if r.expression != nil {
		return r.expression.MatchString(name)
	}
	return name == r.source
}

func mapEventColumnsWithRules(event *datav1alpha1.RowEvent, rules []columnRule, columnMode string) (*datav1alpha1.RowEvent, error) {
	event = event.DeepCopy()
	allNames := make(map[string]bool)
	for _, names := range [][]string{event.Columns, event.Keys, event.UpdatedColumns} {
		for _, name := range names {
			allNames[name] = true
		}
	}
	for _, values := range []map[string]*valuev1alpha1.SQLValue{event.Before, event.After} {
		for name := range values {
			allNames[name] = true
		}
	}
	for name := range event.ColumnKinds {
		allNames[name] = true
	}
	names := make([]string, 0, len(allNames))
	for name := range allNames {
		names = append(names, name)
	}
	sort.Strings(names)
	mapping, targetSources := make(map[string]string), make(map[string]string)
	exclude := strings.EqualFold(columnMode, "EXCLUDE")
	for _, name := range names {
		if !metav1.ValidIdentifier(name) {
			return event, errors.New("source column has an invalid identifier")
		}
		matched := -1
		for index, rule := range rules {
			if rule.matches(name) {
				if matched >= 0 {
					return event, errors.New("source column matches multiple mapping rules")
				}
				matched = index
			}
		}
		keep := len(rules) == 0 || (exclude && matched < 0) || (!exclude && matched >= 0)
		if !keep {
			if row.ContainsColumn(event.Keys, name) {
				return event, errors.New("column filtering removes a primary key")
			}
			continue
		}
		target := name
		if matched >= 0 && !exclude {
			rule := rules[matched]
			target = rule.target
			if rule.expression != nil {
				var err error
				target, err = renderNameTemplate(rule.template, rule.expression, name)
				if err != nil {
					return event, err
				}
			}
		}
		if previous, exists := targetSources[strings.ToLower(target)]; exists && previous != name {
			return event, errors.New("multiple source columns map to one target column")
		}
		mapping[name], targetSources[strings.ToLower(target)] = target, name
	}
	convertValues := func(input map[string]*valuev1alpha1.SQLValue) map[string]*valuev1alpha1.SQLValue {
		output := make(map[string]*valuev1alpha1.SQLValue, len(input))
		for name, value := range input {
			if target, keep := mapping[name]; keep {
				output[target] = value
			}
		}
		return output
	}
	convertNames := func(input []string) []string {
		output := make([]string, 0, len(input))
		for _, name := range input {
			if target, keep := mapping[name]; keep {
				output = append(output, target)
			}
		}
		return output
	}
	types := make(map[string]string, len(event.ColumnKinds))
	for name, dataKind := range event.ColumnKinds {
		if target, keep := mapping[name]; keep {
			types[target] = dataKind
		}
	}
	event.Before, event.After = convertValues(event.Before), convertValues(event.After)
	event.Columns, event.Keys, event.UpdatedColumns = convertNames(event.Columns), convertNames(event.Keys), convertNames(event.UpdatedColumns)
	event.ColumnKinds = types
	return event, nil
}

func compileColumnRules(columns []*corev1alpha1.ColumnPair, columnMode string) ([]columnRule, error) {
	if columnMode != "" && !strings.EqualFold(columnMode, "INCLUDE") && !strings.EqualFold(columnMode, "EXCLUDE") {
		return nil, errors.New("unsupported column mode")
	}
	if len(columns) > 1024 {
		return nil, errors.New("column mapping exceeds 1024 rules")
	}
	exclude := strings.EqualFold(columnMode, "EXCLUDE")
	rules := make([]columnRule, 0, len(columns))
	sources, targets := make(map[string]bool), make(map[string]bool)
	for _, column := range columns {
		rule := columnRule{source: column.Source, target: column.Target}
		switch strings.ToUpper(column.MatchMode) {
		case "", "EXACT":
			if !metav1.ValidIdentifier(column.Source) || (!exclude && !metav1.ValidIdentifier(column.Target)) {
				return nil, errors.New("invalid exact column mapping")
			}
			if sources["EXACT/"+column.Source] {
				return nil, errors.New("duplicate source column mapping")
			}
			sources["EXACT/"+column.Source] = true
			if !exclude {
				key := strings.ToLower(column.Target)
				if targets[key] {
					return nil, errors.New("column mappings share a target column")
				}
				targets[key] = true
			}
		case "REGEX":
			if column.Source == "" || validatePatternText(column.Source) != nil {
				return nil, errors.New("invalid column regular expression")
			}
			expression, err := regexp.Compile("(?i)^(?:" + column.Source + ")$")
			if err != nil {
				return nil, errors.New("invalid column regular expression")
			}
			if sources["REGEX/"+column.Source] {
				return nil, errors.New("duplicate source column expression")
			}
			sources["REGEX/"+column.Source] = true
			rule.expression = expression
			if !exclude {
				rule.template, err = parseNameTemplate(column.Target, expression)
				if err != nil {
					return nil, err
				}
			}
		default:
			return nil, errors.New("unsupported column match mode")
		}
		rules = append(rules, rule)
	}
	return rules, nil
}

// ValidateColumnMappings checks rule syntax before configuration is persisted or distributed.
// Overlapping regular expressions are also checked against actual source metadata at runtime.
func ValidateColumnMappings(columns []*corev1alpha1.ColumnPair, columnMode string) error {
	_, err := compileColumnRules(columns, columnMode)
	return err
}
