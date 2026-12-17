package v1alpha1

import (
	"errors"
	"net/url"
	"regexp"
	"strconv"
	"strings"
)

// KindNotificationConfiguration identifies notification settings documents.
const KindNotificationConfiguration = "NotificationConfiguration"

// Validate verifies resource identity, destinations, routing, and retry limits.
func (x *NotificationConfiguration) Validate() error {
	if x == nil || x.Spec == nil || x.GetApiVersion() != APIVersion || x.GetKind() != KindNotificationConfiguration {
		return errors.New("unsupported notification configuration apiVersion or kind")
	}
	if len(x.Spec.Receivers) > 16 || x.Spec.RetryLimit < 0 || x.Spec.RetryLimit > 5 {
		return errors.New("notification configuration allows at most 16 receivers and 0 to 5 retries")
	}
	names := make(map[string]bool, len(x.Spec.Receivers))
	for _, receiver := range x.GetSpec().GetReceivers() {
		if receiver == nil || !validReceiverName(receiver.Name) || names[receiver.Name] {
			return errors.New("notification receiver names must be unique DNS labels")
		}
		if err := receiver.Validate(); err != nil {
			return err
		}
		names[receiver.Name] = true
	}
	seen := make(map[string]bool, len(x.Spec.DefaultReceivers))
	for _, name := range x.Spec.DefaultReceivers {
		if !names[name] || seen[name] {
			return errors.New("default notification receivers must be unique configured names")
		}
		seen[name] = true
	}
	return nil
}

// Validate verifies a destination without including credentials in its errors.
func (x *NotificationDestination) Validate() error {
	if x == nil || !validReceiverName(x.Name) || len(x.Url) > 2048 || len(x.Secret) > 512 {
		return errors.New("invalid notification receiver name or credentials")
	}
	if x.Kind != "DingTalk" && x.Kind != "Feishu" && x.Kind != "WeCom" && x.Kind != "Webhook" {
		return errors.New("unsupported notification receiver type")
	}
	endpoint, err := url.Parse(x.Url)
	if err != nil || endpoint.Hostname() == "" || endpoint.User != nil || endpoint.Fragment != "" || endpoint.Scheme != "https" && !(x.Kind == "Webhook" && endpoint.Scheme == "http") {
		return errors.New("notification receivers require an HTTPS URL; webhooks also allow HTTP")
	}
	if port := endpoint.Port(); port != "" {
		number, err := strconv.Atoi(port)
		if err != nil || number < 1 || number > 65535 {
			return errors.New("notification receiver port must be between 1 and 65535")
		}
	}
	if x.Kind == "WeCom" && x.Secret != "" {
		return errors.New("WeCom robot authentication uses its webhook URL")
	}
	return nil
}

// MergeCredentialsFrom returns an independently owned configuration with omitted credentials restored.
func (x *NotificationConfiguration) MergeCredentialsFrom(current *NotificationConfiguration) (*NotificationConfiguration, error) {
	next := x.DeepCopy()
	if next == nil || next.Spec == nil {
		return nil, errors.New("invalid notification configuration document")
	}
	previous := make(map[string]*NotificationDestination)
	for _, receiver := range current.GetSpec().GetReceivers() {
		if receiver != nil {
			previous[receiver.Name] = receiver
		}
	}
	for _, receiver := range next.Spec.Receivers {
		if receiver == nil {
			return nil, errors.New("invalid notification destination")
		}
		if old, ok := previous[receiver.Name]; ok && old.Kind == receiver.Kind {
			if receiver.Url == "" {
				receiver.Url = old.Url
			}
			if receiver.Secret == "" {
				receiver.Secret = old.Secret
			}
		}
	}
	next.Status = nil
	return next, next.Validate()
}

// Public returns an independently owned document with credential values removed.
func (x *NotificationConfiguration) Public() *NotificationConfiguration {
	cfg := x.DeepCopy()
	if cfg == nil {
		return nil
	}
	cfg.Status = &NotificationConfigurationStatus{}
	for _, receiver := range cfg.GetSpec().GetReceivers() {
		if receiver == nil {
			continue
		}
		cfg.Status.Receivers = append(cfg.Status.Receivers, &NotificationDestinationStatus{Name: receiver.Name, Configured: receiver.Url != "", Signed: receiver.Secret != ""})
		receiver.Url, receiver.Secret = "", ""
	}
	return cfg
}

// Resolve selects explicitly named receivers or the configured default list.
func (x *NotificationConfiguration) Resolve(selection string) ([]*NotificationDestination, error) {
	names := x.GetSpec().GetDefaultReceivers()
	if strings.TrimSpace(selection) != "" {
		names = strings.Split(selection, ",")
	}
	result := make([]*NotificationDestination, 0, len(names))
	seen := make(map[string]bool, len(names))
	for _, name := range names {
		name = strings.TrimSpace(name)
		if seen[name] {
			return nil, errors.New("alarm notification receivers must be unique")
		}
		found := false
		for _, receiver := range x.GetSpec().GetReceivers() {
			if receiver != nil && receiver.Name == name {
				result = append(result, receiver.DeepCopy())
				found = true
				break
			}
		}
		if !found {
			return nil, errors.New("alarm notification receiver is not configured")
		}
		seen[name] = true
	}
	return result, nil
}

func validReceiverName(name string) bool {
	return len(name) > 0 && len(name) <= 63 && regexp.MustCompile(`^[a-z0-9]([a-z0-9-]*[a-z0-9])?$`).MatchString(name)
}
