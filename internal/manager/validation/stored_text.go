package validation

import (
	"fmt"
	"unicode/utf8"

	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

const (
	// maxStoredCharacters is the width of the columns of the manager's repository that keep the host and
	// the user name of a data source, and the real name and the department of a user.
	maxStoredCharacters = 512
	// maxStoredDescription is what a TEXT column holds, in bytes: the descriptions of the resources.
	maxStoredDescription = 65535
)

// storedText refuses what a snapshot holds that is wider than the columns that keep it. The names of
// the resources are checked with their uniqueness. The repository would refuse a value that does not
// fit, with an answer that says the manager is unavailable and not that the value is not acceptable;
// a database that cuts values short would keep one that is not the one that was written.
func storedText(s *runtimev1alpha1.Snapshot) error {
	for _, value := range s.Nodes {
		if err := storedDescription("node", value.Description); err != nil {
			return err
		}
	}
	for _, value := range s.Sources {
		if err := storedDescription("data source", value.Description); err != nil {
			return err
		}
		if err := storedCharacters("data source", "host", value.Host); err != nil {
			return err
		}
		if err := storedCharacters("data source", "username", value.Username); err != nil {
			return err
		}
	}
	for _, value := range s.Channels {
		if err := storedDescription("channel", value.Description); err != nil {
			return err
		}
	}
	for _, value := range s.Pipelines {
		if err := storedDescription("pipeline", value.Description); err != nil {
			return err
		}
	}
	for _, value := range s.Mappings {
		if err := storedDescription("mapping", value.Description); err != nil {
			return err
		}
	}
	for _, value := range s.Scripts {
		if err := storedDescription("script", value.Description); err != nil {
			return err
		}
	}
	for _, value := range s.Users {
		if err := storedCharacters("user", "real name", value.RealName); err != nil {
			return err
		}
		if err := storedCharacters("user", "department", value.Department); err != nil {
			return err
		}
	}
	return nil
}

func storedDescription(kind, text string) error {
	if len(text) > maxStoredDescription {
		return fmt.Errorf("%s description must not exceed %d bytes", kind, maxStoredDescription)
	}
	return nil
}

func storedCharacters(kind, field, text string) error {
	if utf8.RuneCountInString(text) > maxStoredCharacters {
		return fmt.Errorf("%s %s must not exceed %d characters", kind, field, maxStoredCharacters)
	}
	return nil
}
