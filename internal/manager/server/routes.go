package server

import (
	"errors"
	"net/http"
	"strings"

	"xdts.io/mysql/proto/api/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

func apiRequestForPath(path string, body []byte, versioned bool) (*runtimev1alpha1.Request, error) {
	req := &runtimev1alpha1.Request{Method: http.MethodPost, Body: body}
	if versioned {
		req.ApiVersion = v1alpha1.APIVersion
		switch strings.TrimSuffix(path, "/") {
		case "/apis":
			req.Resource, req.Action = "discovery", "groups"
			return req, nil
		case "/apis/" + v1alpha1.GroupName:
			req.Resource, req.Action = "discovery", "group"
			return req, nil
		case v1alpha1.APIPath:
			req.Resource, req.Action = "discovery", "resources"
			return req, nil
		}
		if !strings.HasPrefix(path, v1alpha1.APIPath+"/") {
			return req, errors.New("unsupported API path")
		}
		path = strings.TrimPrefix(path, v1alpha1.APIPath+"/")
	} else {
		path = strings.TrimPrefix(path, "/api/")
	}
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) == 0 || len(parts) > 3 || parts[0] == "" || parts[0] == "wire" || strings.HasPrefix(parts[0], "_") || versioned && parts[0] == "discovery" {
		return req, errors.New("unsupported API resource")
	}
	req.Resource = parts[0]
	if (req.Resource == "login" || req.Resource == "session" || req.Resource == "logout") && len(parts) != 1 {
		return req, errors.New("authentication resource does not accept path suffixes")
	}
	if len(parts) == 1 {
		switch req.Resource {
		case "login", "logout":
			return req, nil
		case "session":
			req.Action = "get"
			return req, nil
		case "snapshot", "metric-totals":
			if !versioned {
				req.Action = "get"
				return req, nil
			}
		default:
			if !versioned {
				return req, nil
			}
		}
		return req, errors.New("resource action is required")
	}
	if len(parts) == 2 {
		req.Action = parts[1]
		return req, nil
	}
	req.Id, req.Action = parts[1], parts[2]
	if !metav1.ValidID(req.Id) {
		return req, errors.New("invalid resource name")
	}
	return req, nil
}
