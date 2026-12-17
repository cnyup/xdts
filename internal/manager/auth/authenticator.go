package auth

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"xdts.io/mysql/internal/iproto"
	statemodel "xdts.io/mysql/internal/manager/state"
	apiv1alpha1 "xdts.io/mysql/proto/api/v1alpha1"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
)

// ErrInvalidRequest reports a login body that cannot be decoded.
var ErrInvalidRequest = errors.New("invalid login request")

// ErrInvalidCredentials reports failed authentication without revealing its cause.
var ErrInvalidCredentials = errors.New("invalid credentials")

// Authenticator owns immutable session configuration and no business state.
type Authenticator struct {
	sessionTTL time.Duration
	// verify checks every login, including requests for unknown users.
	verify func(password, credential string) bool
	// unknownUser is a well-formed credential that no password matches. Logins
	// for a username without an account are verified against it, so they cost
	// the same as logins for a real account.
	unknownUser string
}

// LoginResult contains the new token and the session value to persist by the owner.
type LoginResult struct {
	Token   string `json:"-"`
	Session statemodel.UserSession
}

// Login reads caller-owned users and hashes synchronously and returns a new session.
// The password is always verified, also when the username has no account or the
// account is disabled: a refusal that returned early would take visibly less
// time than one that hashed the password, and tell callers which usernames exist.
func (a *Authenticator) Login(body []byte, users []*corev1alpha1.User, secrets map[string]string, now time.Time) (LoginResult, error) {
	var input apiv1alpha1.LoginRequest
	if err := json.Unmarshal(body, &input); err != nil {
		return LoginResult{}, ErrInvalidRequest
	}
	var account *corev1alpha1.User
	for _, user := range users {
		if user.Username == input.Username {
			account = user
			break
		}
	}
	credential := a.unknownUser
	if account != nil {
		credential = secrets[account.Id]
	}
	verified := a.verify(input.Password, credential)
	if account == nil || !account.Enabled || !verified {
		return LoginResult{}, ErrInvalidCredentials
	}
	token, err := newSessionToken()
	if err != nil {
		return LoginResult{}, err
	}
	return LoginResult{Token: token, Session: statemodel.UserSession{UserID: account.Id, Expires: now.Add(a.sessionTTL)}}, nil
}

// newSessionToken encodes 32 random bytes as unpadded URL-safe base64.
func newSessionToken() (string, error) {
	var value [32]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(value[:]), nil
}

// Authenticate reads current caller-owned sessions and users without retaining them.
func Authenticate(token string, users []*corev1alpha1.User, sessions map[string]statemodel.UserSession, now time.Time) (*corev1alpha1.User, bool) {
	if len(token) != base64.RawURLEncoding.EncodedLen(32) {
		return &corev1alpha1.User{}, false
	}
	if _, err := base64.RawURLEncoding.Strict().DecodeString(token); err != nil {
		return &corev1alpha1.User{}, false
	}
	session, ok := sessions[TokenHash(token)]
	if !ok || !now.Before(session.Expires) {
		return &corev1alpha1.User{}, false
	}
	for _, user := range users {
		user = iproto.CloneMessage(user)
		if user.Id == session.UserID && user.Enabled {
			user.Password = ""
			return user, true
		}
	}
	return &corev1alpha1.User{}, false
}

// New creates an authenticator with an independent session lifetime.
func New(sessionTTL time.Duration) *Authenticator {
	// Sixteen zero bytes of salt and thirty-two of key, in the stored format.
	return &Authenticator{sessionTTL: sessionTTL, verify: VerifyPassword, unknownUser: strings.Repeat("00", 16) + ":" + strings.Repeat("00", 32)}
}
