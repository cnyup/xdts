package mapping

import (
	"errors"
	"regexp"
	"strconv"
	"strings"

	metav1 "xdts.io/mysql/proto/meta/v1"
)

type nameTemplatePart struct {
	literal string
	capture int
}

// parseNameTemplate validates a column target template and its source captures.
func parseNameTemplate(template string, expression *regexp.Regexp) ([]nameTemplatePart, error) {
	if template == "" || len(template) > 512 {
		return nil, errors.New("name template must contain between 1 and 512 bytes")
	}
	parts := make([]nameTemplatePart, 0)
	var sample strings.Builder
	for len(template) > 0 {
		index := strings.IndexByte(template, '$')
		if index < 0 {
			parts = append(parts, nameTemplatePart{literal: template, capture: -1})
			sample.WriteString(template)
			break
		}
		if index > 0 {
			parts = append(parts, nameTemplatePart{literal: template[:index], capture: -1})
			sample.WriteString(template[:index])
		}
		template = template[index:]
		end := strings.IndexByte(template, '}')
		if !strings.HasPrefix(template, "${") || end < 3 || expression == nil {
			return nil, errors.New("name template requires a valid source capture reference")
		}
		reference := template[2:end]
		capture, err := strconv.Atoi(reference)
		if err != nil {
			capture = expression.SubexpIndex(reference)
		} else if strconv.Itoa(capture) != reference {
			capture = -1
		}
		if capture < 0 || capture > expression.NumSubexp() {
			return nil, errors.New("name template references an unknown source capture")
		}
		parts = append(parts, nameTemplatePart{capture: capture})
		sample.WriteByte('x')
		template = template[end+1:]
	}
	if !metav1.ValidIdentifier(sample.String()) {
		return nil, errors.New("name template contains an invalid identifier")
	}
	return parts, nil
}

// renderNameTemplate resolves a column target template for one source column.
func renderNameTemplate(parts []nameTemplatePart, expression *regexp.Regexp, source string) (string, error) {
	var captures []string
	if expression != nil {
		captures = expression.FindStringSubmatch(source)
		if captures == nil {
			return "", errors.New("name template source does not match expression")
		}
	}
	var result strings.Builder
	for _, part := range parts {
		value := part.literal
		if part.capture >= 0 {
			if part.capture >= len(captures) {
				return "", errors.New("name template capture is unavailable")
			}
			value = captures[part.capture]
		}
		if result.Len()+len(value) > 128 {
			return "", errors.New("rendered name exceeds identifier limit")
		}
		result.WriteString(value)
	}
	if !metav1.ValidIdentifier(result.String()) {
		return "", errors.New("name template generates an invalid identifier")
	}
	return result.String(), nil
}
