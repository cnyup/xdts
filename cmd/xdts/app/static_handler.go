package app

import (
	"bytes"
	"io/fs"
	"net/http"
	"path"
	"strings"
	"time"
)

type staticFileHandler struct {
	root  fs.FS
	files http.Handler
}

// ServeHTTP serves console assets and SPA routes while excluding runtime data.
func (s *staticFileHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.files == nil {
		http.Error(w, "static resources unavailable", 503)
		return
	}
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; font-src 'self'; frame-ancestors 'none'")
	if strings.Contains(r.URL.Path, "\\") {
		http.NotFound(w, r)
		return
	}
	for _, segment := range strings.Split(r.URL.Path, "/") {
		if segment == ".." {
			http.NotFound(w, r)
			return
		}
	}
	clean := strings.TrimPrefix(path.Clean("/"+r.URL.Path), "/")
	if clean == "data" || strings.HasPrefix(clean, "data/") || clean == "files" || strings.HasPrefix(clean, "files/") {
		http.NotFound(w, r)
		return
	}
	info, err := fs.Stat(s.root, clean)
	if err == nil && !info.IsDir() {
		s.files.ServeHTTP(w, r)
		return
	}
	if path.Ext(clean) != "" || clean == "assets" || strings.HasPrefix(clean, "assets/") {
		http.NotFound(w, r)
		return
	}
	index, err := fs.ReadFile(s.root, "index.html")
	if err != nil {
		http.Error(w, "console resources unavailable", 503)
		return
	}
	http.ServeContent(w, r, "index.html", time.Time{}, bytes.NewReader(index))
}

func newStaticFileHandler(root fs.FS) *staticFileHandler {
	if root == nil {
		return &staticFileHandler{}
	}
	return &staticFileHandler{root: root, files: http.FileServerFS(root)}
}
