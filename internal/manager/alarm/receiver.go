package alarm

import (
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"

	apiv1alpha1 "xdts.io/mysql/proto/api/v1alpha1"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
)

// The kinds of notification receivers. A webhook receives the first-party AlarmNotification document;
// the others are the group robots of their platforms and receive a text message.
const (
	KindDingTalk = "DingTalk"
	KindFeishu   = "Feishu"
	KindWeCom    = "WeCom"
	KindWebhook  = "Webhook"
)

// ValidReceiverName reports whether name can name a receiver: lowercase letters, digits and hyphens,
// beginning and ending with a letter or a digit, at most 63 bytes. A rule names its receivers so.
func ValidReceiverName(name string) bool {
	if name == "" || len(name) > 63 || name[0] == '-' || name[len(name)-1] == '-' {
		return false
	}
	for _, r := range name {
		if !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '-') {
			return false
		}
	}
	return true
}

// Destination is the part of a receiver that sending needs, as an independent value.
func Destination(receiver *corev1alpha1.NotificationReceiver) *apiv1alpha1.NotificationDestination {
	return &apiv1alpha1.NotificationDestination{Name: receiver.Name, Kind: receiver.Kind, Url: receiver.Url, Secret: receiver.Secret}
}

// ValidateReceiver refuses a receiver that the Manager should not keep. Its errors name no credential.
func ValidateReceiver(receiver *corev1alpha1.NotificationReceiver) error {
	if receiver == nil {
		return errors.New("notification receiver is required")
	}
	if len(receiver.Description) > MaxDescriptionBytes || !plainText(strings.ReplaceAll(receiver.Description, "\n", " ")) {
		return fmt.Errorf("notification receiver description must be text of at most %d bytes", MaxDescriptionBytes)
	}
	if err := Destination(receiver).Validate(); err != nil {
		return err
	}
	return validateEndpoint(receiver.Kind, receiver.Url)
}

// validateEndpoint holds a robot to the address that its platform gives, which keeps a receiver of a
// robot kind from being a way to send a request anywhere. A webhook is the kind that goes anywhere,
// and the address of one is checked by Destination.Validate only.
func validateEndpoint(kind, address string) error {
	if kind == KindWebhook {
		return nil
	}
	endpoint, err := url.Parse(address)
	if err != nil || endpoint.Scheme != "https" || endpoint.Port() != "" || endpoint.User != nil || endpoint.Fragment != "" {
		return errors.New("a robot receiver requires the official HTTPS webhook address of its platform")
	}
	host := strings.ToLower(endpoint.Hostname())
	valid := false
	switch kind {
	case KindDingTalk:
		valid = host == "oapi.dingtalk.com" && endpoint.Path == "/robot/send" && tokenQuery(endpoint.RawQuery, "access_token")
	case KindWeCom:
		valid = host == "qyapi.weixin.qq.com" && endpoint.Path == "/cgi-bin/webhook/send" && tokenQuery(endpoint.RawQuery, "key")
	case KindFeishu:
		token, found := strings.CutPrefix(endpoint.Path, "/open-apis/bot/v2/hook/")
		valid = (host == "open.feishu.cn" || host == "open.larksuite.com") && found && token != "" && endpoint.RawQuery == "" && tokenChars(token, false)
	}
	if !valid {
		return errors.New("a robot receiver requires the official HTTPS webhook address of its platform")
	}
	return nil
}

// tokenQuery reports whether the query is the one parameter name with a token as its value.
func tokenQuery(query, name string) bool {
	value, found := strings.CutPrefix(query, name+"=")
	return found && value != "" && tokenChars(value, true)
}

func tokenChars(token string, escapes bool) bool {
	for _, r := range token {
		ok := r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_'
		if escapes {
			ok = ok || r == '.' || r == '%' || r == '~'
		}
		if !ok {
			return false
		}
	}
	return true
}

// MergeCredentials gives a receiver the address and the secret that a write left out, from the receiver
// that the write changes. They carry over only when the name and the kind are the same: a receiver
// that is renamed or changed to another kind has to be given its credentials again.
func MergeCredentials(next, previous *corev1alpha1.NotificationReceiver) {
	if previous == nil || previous.Name != next.Name || previous.Kind != next.Kind {
		return
	}
	if next.Url == "" {
		next.Url = previous.Url
	}
	if next.Secret == "" {
		next.Secret = previous.Secret
	}
}

// Describe sets what a receiver says of its credentials, which the server decides and no client does.
func Describe(receiver *corev1alpha1.NotificationReceiver) {
	receiver.Configured = receiver.Url != ""
	receiver.Signed = receiver.Secret != ""
}

// Resolve returns the named receivers in order, or the default receivers for an empty selection.
func Resolve(selection string, receivers []*corev1alpha1.NotificationReceiver) []*corev1alpha1.NotificationReceiver {
	var result []*corev1alpha1.NotificationReceiver
	if listed := names(selection); len(listed) > 0 {
		for _, name := range listed {
			for _, receiver := range receivers {
				if receiver.Name == name && !slices.Contains(result, receiver) {
					result = append(result, receiver)
				}
			}
		}
		return result
	}
	for _, receiver := range receivers {
		if receiver.Default {
			result = append(result, receiver)
		}
	}
	slices.SortFunc(result, func(a, b *corev1alpha1.NotificationReceiver) int { return strings.Compare(a.Name, b.Name) })
	return result
}
