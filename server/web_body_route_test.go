// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// The body cap is a property of the route, not of what a body says it is.

package main

import (
	"bytes"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

// body_endless is a request body of size bytes, counting what is read of it.
type body_endless struct {
	size int64
	read int64
}

func (b *body_endless) Read(p []byte) (int, error) {
	if b.read >= b.size {
		return 0, io.EOF
	}
	n := int64(len(p))
	if n > b.size-b.read {
		n = b.size - b.read
	}
	for i := range p[:n] {
		p[i] = 'x'
	}
	b.read += n
	return int(n), nil
}

// TestSignInBodyIsCappedWhateverItSays: a body labelled multipart to a route
// that reads its body whole is held to the general cap, not read to its end.
func TestSignInBodyIsCappedWhateverItSays(t *testing.T) {
	gin.SetMode(gin.TestMode)
	test_data_directory(t)
	db_create()
	r := gin.New()
	r.Use(web_body_limit)
	r.POST("/_/auth/passkey/finish", web_passkey_login_finish)
	body := &body_endless{size: 8 << 20}
	w := httptest.NewRecorder()
	request := httptest.NewRequest("POST", "http://localhost:8081/_/auth/passkey/finish", body)
	// From the server's own machine, which alone may run a ceremony at localhost.
	request.RemoteAddr = "127.0.0.1:1234"
	request.Header.Set("Content-Type", "multipart/form-data; boundary=x")
	r.ServeHTTP(w, request)
	if w.Code != http.StatusBadRequest {
		t.Errorf("an oversized body: %d %s, want 400", w.Code, w.Body.String())
	}
	if body.read > web_body_maximum+1<<16 {
		t.Errorf("THE POINT: %d bytes of a body labelled multipart were read, past the %d cap", body.read, web_body_maximum)
	}
}

// TestRestoreRouteTakesItsOwnSize: the restore upload replaces the general cap
// with its own, so a bundle past a megabyte still reaches the handler's checks
// and is not refused for its size.
func TestRestoreRouteTakesItsOwnSize(t *testing.T) {
	gin.SetMode(gin.TestMode)
	create_test_users_db(t)
	restore_tables_create(t)
	db_open("db/users.db").exec("insert into users (uid, username) values ('u1', 'first@example.com')")
	db_open("db/sessions.db").exec("replace into codes (code, username, expires) values (?, ?, ?)", "123456", "new@example.com", now()+300)
	saved := restore_upload_maximum
	restore_upload_maximum = 8 << 20
	t.Cleanup(func() { restore_upload_maximum = saved })

	body := &bytes.Buffer{}
	writer := multipart.NewWriter(body)
	writer.WriteField("email", "new@example.com")
	writer.WriteField("code", "123456")
	writer.WriteField("passphrase", "pp")
	part, err := writer.CreateFormFile("bundle", "bundle.zip")
	if err != nil {
		t.Fatal(err)
	}
	part.Write(bytes.Repeat([]byte("a"), 2<<20))
	writer.Close()

	r := gin.New()
	r.Use(web_body_limit)
	r.POST("/_/auth/restore", web_auth_restore)
	w := httptest.NewRecorder()
	request := httptest.NewRequest("POST", "/_/auth/restore", struct{ io.Reader }{body})
	request.Header.Set("Content-Type", writer.FormDataContentType())
	r.ServeHTTP(w, request)
	if w.Code == http.StatusRequestEntityTooLarge {
		t.Errorf("THE POINT: a 2MB bundle was refused for its size: %s", w.Body.String())
	}

	if !strings.Contains(function_body(t, "git.go", "func git_service_rpc("), "http.MaxBytesReader(c.Writer, web_body_original(c), maximum)") {
		t.Error("THE POINT: a pushed pack is bounded on the capped body, not the client's own")
	}
}

// TestAppUploadTakesItsOwnSize: an app action's upload is bounded by the
// caller's quota, which replaces the general cap, so a file past a megabyte
// still arrives.
func TestAppUploadTakesItsOwnSize(t *testing.T) {
	_, user, session := web_bearer_env(t)
	if err := os.MkdirAll(user_storage_dir(user), 0o755); err != nil {
		t.Fatal(err)
	}
	request_starlark()
	star := filepath.Join(t.TempDir(), "upload.star")
	if err := os.WriteFile(star, []byte("def action_upload(a):\n    f = a.file(\"upload\")\n    return {\"ok\": f != None}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	version := &AppVersion{
		Execute: []string{star},
		Actions: map[string]AppAction{"-/upload": {Function: "action_upload"}},
	}
	version.Architecture.Engine = "starlark"
	app := &App{id: "uploadsize", latest: version, versions: map[string]*AppVersion{"1.0": version}}
	version.app = app
	token, err := jwt_app_token("bearer-user", app.id, session, "bearer-test-secret-0123456789")
	if err != nil {
		t.Fatal(err)
	}

	body := &bytes.Buffer{}
	writer := multipart.NewWriter(body)
	part, err := writer.CreateFormFile("upload", "upload.bin")
	if err != nil {
		t.Fatal(err)
	}
	part.Write(bytes.Repeat([]byte("u"), 2<<20))
	writer.Close()

	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(web_body_limit)
	r.POST("/uploadsize/-/upload", func(c *gin.Context) { web_action(c, app, "-/upload", nil, routing_class) })
	w := httptest.NewRecorder()
	request := httptest.NewRequest("POST", "/uploadsize/-/upload", body)
	request.Header.Set("Content-Type", writer.FormDataContentType())
	request.Header.Set("Accept", "application/json")
	request.Header.Set("Authorization", "Bearer "+token)
	request.AddCookie(&http.Cookie{Name: "session", Value: session})
	r.ServeHTTP(w, request)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"ok":true`) {
		t.Errorf("THE POINT: a 2MB upload did not arrive: %d %s", w.Code, w.Body.String())
	}
}
