package server

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"xdts.io/mysql/internal/manager/resources"
	apiv1alpha1 "xdts.io/mysql/proto/api/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

const revisionHeader = "X-XDTS-Revision"

type revisionKey struct{}

// The owner writes actual at the position of the request in its group. HTTP
// reads it only after the reply handoff, and never on timeout or failure.
type revisions struct {
	expected *uint64
	actual   *uint64
}

func (s *handler) handleVersionedHTTPRequest(w http.ResponseWriter, r *http.Request) {
	s.serveAPIRequest(w, r, true)
}

func (s *handler) serveAPIRequest(w http.ResponseWriter, r *http.Request, versioned bool) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	respond := func(response *runtimev1alpha1.Response) {
		if versioned && response.Status >= http.StatusBadRequest {
			response = resources.VersionedFailure(response)
		}
		s.writeHTTPResponse(w, response)
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		respond(resources.Failure(http.StatusMethodNotAllowed, "business API requires POST"))
		return
	}
	if r.Header.Get("X-XDTS-Request") != "1" {
		respond(resources.Failure(http.StatusForbidden, "missing request header"))
		return
	}
	if origin := r.Header.Get("Origin"); origin != "" && !strings.HasSuffix(origin, "://"+r.Host) {
		respond(resources.Failure(http.StatusForbidden, "cross origin request rejected"))
		return
	}
	if versioned && r.URL.RawQuery != "" {
		respond(resources.Failure(http.StatusBadRequest, "versioned resource actions do not accept query parameters"))
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		respond(resources.Failure(http.StatusBadRequest, "invalid request body"))
		return
	}
	req, err := apiRequestForPath(r.URL.Path, body, versioned)
	if err != nil {
		respond(resources.Failure(http.StatusNotFound, "resource action not found"))
		return
	}
	if cookie, err := r.Cookie("xdts_session"); err == nil {
		req.SessionId = cookie.Value
	}
	// The Manager refuses everything but a login, and the public discovery of the
	// versioned API, without a session. Saying so here keeps anonymous requests
	// from costing it a state transaction each.
	if req.SessionId == "" && req.Resource != "login" && !(versioned && req.Resource == "discovery") {
		respond(resources.Failure(http.StatusUnauthorized, "authentication required"))
		return
	}
	meta := new(revisions)
	parent := context.WithValue(r.Context(), revisionKey{}, meta)
	if values := r.Header.Values(revisionHeader); len(values) != 0 {
		revision, err := strconv.ParseUint(values[0], 10, 64)
		roleWrite := req.Resource == "roles" && (req.Action == "" || req.Action == "create" || req.Action == "delete")
		command := req.Resource == "nodes" && req.Action == "commands"
		if err != nil || len(values) != 1 || (req.Action != "update" && !roleWrite && !command) {
			respond(resources.Failure(http.StatusBadRequest, "invalid configuration revision precondition"))
			return
		}
		meta.expected = &revision
	} else if req.Action == "update" {
		respond(resources.Failure(http.StatusPreconditionRequired, "configuration revision is required"))
		return
	}
	var finishLogin func(loginOutcome)
	if req.Resource == "login" {
		var credentials apiv1alpha1.LoginRequest
		if json.Unmarshal(body, &credentials) != nil {
			respond(resources.Failure(http.StatusBadRequest, "invalid login request"))
			return
		}
		done, retryAfter, admitted := s.logins.admit(clientKey(r.RemoteAddr), credentials.Username)
		if !admitted {
			w.Header().Set("Retry-After", strconv.Itoa(int((retryAfter+time.Second-1)/time.Second)))
			respond(resources.Failure(http.StatusTooManyRequests, "too many login attempts, retry later"))
			return
		}
		finishLogin = done
		if len(credentials.Username) > maxLoginUsername {
			// No account has such a name; there is nothing for the Manager to check.
			finishLogin(loginRefused)
			respond(resources.Failure(http.StatusUnauthorized, "invalid credentials"))
			return
		}
	}
	if finishLogin != nil {
		// The password hashing a login queued at the Manager carries on after the
		// client has hung up. Its slot has to stay taken until the Manager answers,
		// or a client that disconnects at once could queue work without bound.
		parent = context.WithoutCancel(parent)
	}
	ctx, cancel := context.WithTimeout(parent, 15*time.Second)
	defer cancel()
	response, err := s.dispatcher.AsyncCall(ctx, req)
	if finishLogin != nil {
		switch {
		case err == nil && response.Status == http.StatusOK:
			finishLogin(loginAccepted)
		case err == nil && response.Status == http.StatusUnauthorized:
			finishLogin(loginRefused)
		default:
			finishLogin(loginInconclusive)
		}
	}
	if err != nil {
		respond(resources.Failure(http.StatusServiceUnavailable, "manager unavailable"))
		return
	}
	if response.Status >= http.StatusOK && response.Status < http.StatusMultipleChoices && meta.actual != nil {
		w.Header().Set(revisionHeader, strconv.FormatUint(*meta.actual, 10))
	}
	if req.Resource == "login" && response.Status == http.StatusOK {
		token := string(response.Body)
		response = resources.Success(http.StatusOK, &apiv1alpha1.OperationResult{Ok: true})
		if versioned {
			response = resources.VersionedSuccess(http.StatusOK)
		}
		http.SetCookie(w, &http.Cookie{Name: "xdts_session", Value: token, Path: "/", HttpOnly: true, Secure: r.TLS != nil || r.Header.Get("X-Forwarded-Proto") == "https", SameSite: http.SameSiteStrictMode, MaxAge: int(s.config.SessionTTL.Seconds())})
	}
	if req.Resource == "logout" && response.Status == http.StatusOK {
		http.SetCookie(w, &http.Cookie{Name: "xdts_session", Value: "", Path: "/", HttpOnly: true, SameSite: http.SameSiteStrictMode, MaxAge: -1})
	}
	if req.Resource == "nodes" && req.Action == "deployment" && response.Status == http.StatusOK {
		w.Header().Set("Content-Type", "application/gzip")
		w.Header().Set("Content-Disposition", "attachment; filename=\"xdts-node-"+req.Id+".tar.gz\"")
	}
	respond(response)
}

func revisionMetadata(ctx context.Context) *revisions {
	if ctx == nil {
		return nil
	}
	meta, _ := ctx.Value(revisionKey{}).(*revisions)
	return meta
}

// RecordRevision attaches the committed configuration revision to the current response.
func RecordRevision(ctx context.Context, version uint64) {
	if meta := revisionMetadata(ctx); meta != nil {
		meta.actual = &version
	}
}

// ExpectedRevision returns the configuration precondition of an HTTP update.
func ExpectedRevision(ctx context.Context) *uint64 {
	if meta := revisionMetadata(ctx); meta != nil {
		return meta.expected
	}
	return nil
}
