package alarm

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"time"

	apiv1alpha1 "xdts.io/mysql/proto/api/v1alpha1"
)

const (
	// sendTimeout bounds one delivery, from the connection to the last byte of the answer.
	sendTimeout = 9 * time.Second
	// maxAnswer is how much of an answer is read. A receiver that says more is not one to listen to.
	maxAnswer = 64 << 10
	// maxRetryAfter is the longest that a receiver can ask to be left alone for.
	maxRetryAfter = 90 * time.Second
)

// Result records the outcome of one notification delivery.
type Result struct {
	Sent bool
	// Retryable says that another attempt may work, and RetryAfter how long the receiver asked to wait.
	Retryable  bool
	RetryAfter time.Duration
	// Code says why it failed, in a word that holds nothing of the address or the secret.
	Code string
}

// Sender delivers notifications to the receivers. It is safe for use by several goroutines.
type Sender struct {
	// Client makes the requests. It does not follow a redirect: an address that moves is not one that
	// was configured.
	Client *http.Client
	// Now tells the time that a signature is made at.
	Now func() time.Time
}

// Send delivers a notification to a receiver once. It never returns an error: a failure is a Result,
// and holds nothing of the address or the secret of the receiver.
func (s *Sender) Send(ctx context.Context, destination *apiv1alpha1.NotificationDestination, spec *apiv1alpha1.AlarmNotificationSpec) Result {
	if destination == nil || spec == nil || destination.Validate() != nil || validateEndpoint(destination.Kind, destination.Url) != nil {
		return Result{Code: "INVALID_RECEIVER"}
	}
	ctx, cancel := context.WithTimeout(ctx, sendTimeout)
	defer cancel()
	target, header, body, err := s.request(destination, spec)
	if err != nil {
		return Result{Code: "INVALID_RECEIVER"}
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return Result{Code: "INVALID_RECEIVER"}
	}
	request.Header = header
	request.Header.Set("User-Agent", "xdts-alarm")
	response, err := s.Client.Do(request)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || timedOut(err) {
			return Result{Retryable: true, Code: "TIMEOUT"}
		}
		return Result{Retryable: true, Code: "TRANSPORT_FAILED"}
	}
	defer response.Body.Close()
	answer, err := io.ReadAll(io.LimitReader(response.Body, maxAnswer+1))
	if err != nil {
		return Result{Retryable: true, Code: "TRANSPORT_FAILED"}
	}
	if len(answer) > maxAnswer {
		return Result{Code: "RESPONSE_TOO_LARGE"}
	}
	if destination.Kind == KindWebhook {
		if response.StatusCode/100 == 2 {
			return Result{Sent: true}
		}
		return failure(response)
	}
	if response.StatusCode != http.StatusOK {
		return failure(response)
	}
	return platformResult(destination.Kind, answer)
}

// request makes the address, the headers and the body of the request for a receiver of a kind.
func (s *Sender) request(destination *apiv1alpha1.NotificationDestination, spec *apiv1alpha1.AlarmNotificationSpec) (string, http.Header, []byte, error) {
	now := s.Now
	if now == nil {
		now = time.Now
	}
	header := http.Header{"Content-Type": []string{"application/json; charset=utf-8"}}
	target := destination.Url
	switch destination.Kind {
	case KindWebhook:
		body, err := json.Marshal(&apiv1alpha1.AlarmNotification{ApiVersion: apiv1alpha1.APIVersion, Kind: KindAlarmNotification, Spec: spec})
		if err != nil {
			return "", nil, nil, err
		}
		header.Set("X-XDTS-Notification", spec.Id)
		if destination.Secret != "" {
			timestamp := strconv.FormatInt(now().Unix(), 10)
			header.Set("X-XDTS-Timestamp", timestamp)
			mac := hmac.New(sha256.New, []byte(destination.Secret))
			mac.Write([]byte(timestamp + "."))
			mac.Write(body)
			header.Set("X-XDTS-Signature", "sha256="+hex.EncodeToString(mac.Sum(nil)))
		}
		return target, header, body, nil
	case KindDingTalk, KindWeCom:
		if destination.Kind == KindDingTalk && destination.Secret != "" {
			milliseconds := strconv.FormatInt(now().UnixMilli(), 10)
			mac := hmac.New(sha256.New, []byte(destination.Secret))
			mac.Write([]byte(milliseconds + "\n" + destination.Secret))
			target += "&timestamp=" + milliseconds + "&sign=" + url.QueryEscape(base64.StdEncoding.EncodeToString(mac.Sum(nil)))
		}
		body, err := json.Marshal(map[string]any{"msgtype": "text", "text": map[string]string{"content": Text(spec)}})
		return target, header, body, err
	case KindFeishu:
		document := map[string]any{"msg_type": "text", "content": map[string]string{"text": Text(spec)}}
		if destination.Secret != "" {
			timestamp := strconv.FormatInt(now().Unix(), 10)
			mac := hmac.New(sha256.New, []byte(timestamp+"\n"+destination.Secret))
			document["timestamp"] = timestamp
			document["sign"] = base64.StdEncoding.EncodeToString(mac.Sum(nil))
		}
		body, err := json.Marshal(document)
		return target, header, body, err
	}
	return "", nil, nil, errors.New("unsupported receiver kind")
}

// NewSender returns a Sender that does not connect to the addresses that a host keeps for itself and
// its network, which is where cloud platforms keep the credentials of the machine.
func NewSender() *Sender {
	dialer := &net.Dialer{Timeout: 3 * time.Second, Control: refuseLocalLink}
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment, DialContext: dialer.DialContext, TLSHandshakeTimeout: 3 * time.Second,
		ResponseHeaderTimeout: 6 * time.Second, MaxIdleConns: 4, MaxIdleConnsPerHost: 2, IdleConnTimeout: 30 * time.Second,
	}
	client := &http.Client{Transport: transport, Timeout: sendTimeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return &Sender{Client: client, Now: time.Now}
}

// refuseLocalLink refuses a connection to a link-local, multicast or unspecified address.
func refuseLocalLink(_, address string, _ syscall.RawConn) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return err
	}
	ip := net.ParseIP(host)
	if ip != nil && (ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsMulticast() || ip.IsUnspecified()) {
		return errors.New("address is not one to send to")
	}
	return nil
}

func timedOut(err error) bool {
	var network net.Error
	return errors.As(err, &network) && network.Timeout()
}

// failure classifies a status that is not a success. A receiver that is busy, or has a fault of its
// own, may do better later; one that refuses the request will refuse it again.
func failure(response *http.Response) Result {
	result := Result{Code: "HTTP_" + strconv.Itoa(response.StatusCode)}
	if response.StatusCode == http.StatusTooManyRequests || response.StatusCode >= 500 {
		result.Retryable = true
		if seconds, err := strconv.Atoi(strings.TrimSpace(response.Header.Get("Retry-After"))); err == nil && seconds > 0 {
			result.RetryAfter = min(time.Duration(seconds)*time.Second, maxRetryAfter)
		}
	}
	return result
}

// platformResult reads the answer of a robot, which says in its body whether it took the message.
func platformResult(kind string, answer []byte) Result {
	var body map[string]json.RawMessage
	if err := json.Unmarshal(answer, &body); err != nil {
		return Result{Code: "INVALID_RESPONSE"}
	}
	key := "errcode"
	if kind == KindFeishu {
		key = "code"
		if _, found := body[key]; !found {
			key = "StatusCode"
		}
	}
	var code int64
	if raw, found := body[key]; !found || json.Unmarshal(raw, &code) != nil {
		return Result{Code: "INVALID_RESPONSE"}
	}
	if code == 0 {
		return Result{Sent: true}
	}
	// The codes of the platforms for a message that came too fast.
	limited := kind == KindDingTalk && code == 130101 || kind == KindWeCom && code == 45009 || kind == KindFeishu && code == 11232
	return Result{Retryable: limited, Code: "PLATFORM_" + strconv.FormatInt(code, 10)}
}
