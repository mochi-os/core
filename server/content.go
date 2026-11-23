// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Mochi server: Matrix media
//
// The files the Matrix engine's accounts send and receive (the federation
// plan, phase 24). A file a hosted account sends is kept in its user's
// storage and named mxc://<domain>/<id>; another server fetches it signed,
// at /_matrix/federation/v1/media/download/<id>, as a multipart answer of
// its metadata and its bytes. A file another server's user sends is fetched
// the same way, signed as the account's domain, and kept in core's evictable
// cache, never in permanent storage: a miss fetches it again.

package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/matrix-org/gomatrixserverlib/fclient"
	"github.com/matrix-org/gomatrixserverlib/spec"
)

// content_id_re is the shape of a media id, ours and other servers'.
var content_id_re = regexp.MustCompile(`^[A-Za-z0-9_-]{1,255}$`)

// content_inline is the media the Matrix specification lets a download show
// in the browser rather than save; its text and JSON types are left out,
// since content_type_inline refuses them in this origin anyway.
var content_inline = []string{
	"image/jpeg", "image/gif", "image/png", "image/apng", "image/webp", "image/avif",
	"video/mp4", "video/webm", "video/ogg", "video/quicktime",
	"audio/mp4", "audio/webm", "audio/aac", "audio/mpeg", "audio/ogg", "audio/wave", "audio/wav", "audio/x-wav", "audio/x-pn-wav", "audio/flac", "audio/x-flac",
}

// content_tables makes the engine's table of the files its accounts sent.
func content_tables(db *DB) {
	db.exec("create table if not exists media (id text not null primary key, domain text not null, user text not null, type text not null, name text not null default '', size integer not null default 0, created integer not null)")
}

// content_store keeps a file a hosted account sends and answers what a
// message names it by: {url, name, type, size}, the url its mxc address.
func content_store(user *User, domain string, data []byte, kind string, name string) (map[string]any, error) {
	kind = strings.ToLower(strings.TrimSpace(kind))
	if kind == "" {
		kind = "application/octet-stream"
	}
	if len(kind) > 100 || !strings.Contains(kind, "/") || strings.ContainsAny(kind, " \r\n\"") {
		return nil, fmt.Errorf("invalid type")
	}
	id := strings.ReplaceAll(uid(), "-", "")
	if err := media_keep(user, id, data); err != nil {
		return nil, err
	}
	networks_database().exec("insert into media (id, domain, user, type, name, size, created) values (?, ?, ?, ?, ?, ?, ?)", id, domain, user.UID, kind, name, len(data), now())
	return map[string]any{"url": "mxc://" + domain + "/" + id, "name": name, "type": kind, "size": len(data)}, nil
}

// content_serve answers another server's request for one of this server's
// files: the metadata, empty, and the bytes, as the specification's
// multipart answer. A thumbnail is answered with the file itself.
func content_serve(c *gin.Context, r *fclient.FederationRequest, id string) {
	row, _ := networks_database().row("select domain, user, type, name from media where id=?", id)
	if row == nil || !strings.EqualFold(row_string(row, "domain"), string(r.Destination())) {
		federation_error(c, http.StatusNotFound, "M_NOT_FOUND", "no such file")
		return
	}
	user := user_by_uid(row_string(row, "user"))
	if user == nil {
		federation_error(c, http.StatusNotFound, "M_NOT_FOUND", "no such file")
		return
	}
	file, information := media_open(media_path(user, id))
	if file == nil {
		federation_error(c, http.StatusNotFound, "M_NOT_FOUND", "no such file")
		return
	}
	defer file.Close()
	// The parts before and after the file's bytes are made first, so the
	// answer's length is known and the file is copied between them from its
	// descriptor rather than held whole.
	var around bytes.Buffer
	writer := multipart.NewWriter(&around)
	metadata, _ := writer.CreatePart(textproto.MIMEHeader{"Content-Type": {"application/json"}})
	metadata.Write([]byte("{}"))
	header := textproto.MIMEHeader{"Content-Type": {row_string(row, "type")}}
	if name := row_string(row, "name"); name != "" {
		header.Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": name}))
	}
	writer.CreatePart(header)
	before := bytes.Clone(around.Bytes())
	around.Reset()
	writer.Close()
	c.Header("X-Content-Type-Options", "nosniff")
	c.Header("Content-Type", "multipart/mixed; boundary="+writer.Boundary())
	c.Header("Content-Length", strconv.FormatInt(int64(len(before))+information.Size()+int64(around.Len()), 10))
	c.Status(http.StatusOK)
	c.Writer.Write(before)
	io.CopyN(c.Writer, file, information.Size())
	c.Writer.Write(around.Bytes())
}

// content_address is where an app fetches a file another server's user
// sent, named by its mxc address: the federation path on its server, which
// mochi.account.media fetches signed for a hosted account.
func content_address(mxc string) string {
	server, id, ok := content_mxc(mxc)
	if !ok {
		return ""
	}
	return "https://" + server + "/_matrix/federation/v1/media/download/" + id
}

// content_mxc reads an mxc address: the server a file is on and its id
// there, each of the shape the specification gives it, so that neither can
// name anything but the file once put in an address; false where it is not
// one.
func content_mxc(mxc string) (string, string, bool) {
	rest, ok := strings.CutPrefix(mxc, "mxc://")
	if !ok {
		return "", "", false
	}
	server, id, found := strings.Cut(rest, "/")
	if !found || !content_id_re.MatchString(id) {
		return "", "", false
	}
	// A name of dots alone passes as a DNS name, and as a path's part names
	// the directory or the one above.
	if _, _, valid := spec.ParseAndValidateServerName(spec.ServerName(server)); !valid || server == "." || server == ".." {
		return "", "", false
	}
	return server, id, true
}

// content_download is the path on a home server's client interface a file is
// fetched from by its mxc address, or "" where it is not one: what a member
// sent names only a file there, never another path the account's credential
// would be sent to.
func content_download(mxc string) string {
	server, id, ok := content_mxc(mxc)
	if !ok {
		return ""
	}
	return "/_matrix/client/v1/media/download/" + url.PathEscape(server) + "/" + url.PathEscape(id)
}

// content_cached is where a fetched file is kept in the cache, and the files
// beside it holding its type and the name its server gave it.
func content_cached(user *User, server string, id string) string {
	return filepath.Join(cache_dir, "apps", user.UID, "matrix", strings.ReplaceAll(server, ":", "_"), id)
}

// content_name is a file's name: this server's own as it was uploaded, or
// another server's as that server gave it when fetched, or empty.
func content_name(user *User, server string, id string) string {
	if row, _ := networks_database().row("select name from media where id=? and domain=?", id, server); row != nil {
		return row_string(row, "name")
	}
	name, _ := os.ReadFile(content_cached(user, server, id) + ".name")
	return string(name)
}

// content_disposition is the file name a Content-Disposition header gives,
// its RFC 2231 form decoded, or empty.
func content_disposition(value string) string {
	_, parameters, err := mime.ParseMediaType(value)
	if err != nil {
		return ""
	}
	return parameters["filename"]
}

// content_fetch fetches a file another server's user sent, as a hosted
// account, from the cache where it is there: its status, type and bytes.
func content_fetch(ctx context.Context, h *matrix_hosted, address string) (int, string, []byte, error) {
	server, id, err := content_parse(address)
	if err != nil {
		return 0, "", nil, err
	}
	path := content_cached(h.user, server, id)
	if data, err := os.ReadFile(path); err == nil {
		kind, _ := os.ReadFile(path + ".type")
		touched := time.Now()
		os.Chtimes(path, touched, touched)
		return 200, string(kind), data, nil
	}
	mine, err := spec.NewUserID(h.address, true)
	if err != nil {
		return 0, "", nil, err
	}
	var kind, name string
	var data []byte
	if federation_local(spec.ServerName(server)) {
		row, _ := networks_database().row("select user, type from media where id=? and domain=?", id, server)
		owner := user_by_uid(row_string(row, "user"))
		if row == nil || owner == nil {
			return 404, "", nil, nil
		}
		if data, err = os.ReadFile(media_path(owner, id)); err != nil {
			return 404, "", nil, nil
		}
		kind = row_string(row, "type")
	} else {
		response, err := federation_client().DownloadMedia(ctx, mine.Domain(), spec.ServerName(server), id)
		if err != nil {
			return 0, "", nil, err
		}
		defer response.Body.Close()
		// A server from before federation media answers it as a path it
		// does not know: its own unauthenticated download, then.
		if response.StatusCode == http.StatusNotFound || response.StatusCode == http.StatusMethodNotAllowed || response.StatusCode == http.StatusBadRequest {
			legacy, err := content_legacy(ctx, server, id)
			if err != nil {
				return 0, "", nil, err
			}
			defer legacy.Body.Close()
			response = legacy
		}
		if response.StatusCode != 200 {
			return response.StatusCode, "", nil, nil
		}
		kind, name, data, err = content_read(ctx, h.user, response)
		if err != nil {
			return 0, "", nil, err
		}
	}
	if _, err := cache_write_file(path, bytes.NewReader(data)); err == nil {
		os.WriteFile(path+".type", []byte(kind), 0o644)
		if name != "" {
			os.WriteFile(path+".name", []byte(name), 0o644)
		}
	}
	return 200, kind, data, nil
}

// content_parse reads a Matrix file's address as content_address writes it:
// its server and its id. A server named "." or ".." is no server, and would
// name a directory above the cache's own for it.
func content_parse(address string) (string, string, error) {
	u, err := url.Parse(address)
	if err != nil {
		return "", "", err
	}
	id, ok := strings.CutPrefix(u.Path, "/_matrix/federation/v1/media/download/")
	if !ok || !content_id_re.MatchString(id) || u.Host == "" || u.Host == "." || u.Host == ".." {
		return "", "", fmt.Errorf("not a Matrix file")
	}
	return u.Host, id, nil
}

// content_open opens a file another server's user sent where this server
// holds it already, for a hosted account to be sent it from the descriptor:
// in the account's cache of fetched files, or this server's own. It answers
// nil where it holds neither, for content_fetch to fetch.
func content_open(h *matrix_hosted, address string) (*os.File, os.FileInfo, string) {
	server, id, err := content_parse(address)
	if err != nil {
		return nil, nil, ""
	}
	path := content_cached(h.user, server, id)
	if file, information := media_open(path); file != nil {
		kind, _ := os.ReadFile(path + ".type")
		touched := time.Now()
		os.Chtimes(path, touched, touched)
		return file, information, string(kind)
	}
	if !federation_local(spec.ServerName(server)) {
		return nil, nil, ""
	}
	row, _ := networks_database().row("select user, type from media where id=? and domain=?", id, server)
	owner := user_by_uid(row_string(row, "user"))
	if row == nil || owner == nil {
		return nil, nil, ""
	}
	file, information := media_open(media_path(owner, id))
	if file == nil {
		return nil, nil, ""
	}
	return file, information, row_string(row, "type")
}

// content_legacy asks a server for one of its files at its unauthenticated
// download path, as a server from before federation media serves them, and
// for its own file only.
func content_legacy(ctx context.Context, server string, id string) (*http.Response, error) {
	request, err := http.NewRequestWithContext(ctx, "GET", "matrix://"+server+"/_matrix/media/v3/download/"+url.PathEscape(server)+"/"+url.PathEscape(id)+"?allow_remote=false", nil)
	if err != nil {
		return nil, err
	}
	return (&http.Client{Transport: federation_transport{}, Timeout: federation_timeout}).Do(request)
}

// content_read reads a download's answer: the file, or the address it
// redirects to, from the multipart answer's second part, or the answer whole
// where it is not multipart; with its type and the name its server gives it.
func content_read(ctx context.Context, user *User, response *http.Response) (string, string, []byte, error) {
	media, parameters, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if err != nil || !strings.HasPrefix(media, "multipart/") {
		data, err := read_limited(response.Body, int64(media_maximum))
		return response.Header.Get("Content-Type"), content_disposition(response.Header.Get("Content-Disposition")), data, err
	}
	reader := multipart.NewReader(response.Body, parameters["boundary"])
	if _, err := reader.NextPart(); err != nil {
		return "", "", nil, err
	}
	part, err := reader.NextPart()
	if err != nil {
		return "", "", nil, err
	}
	name := content_disposition(part.Header.Get("Content-Disposition"))
	if location := part.Header.Get("Location"); location != "" {
		request, err := http.NewRequestWithContext(ctx, "GET", location, nil)
		if err != nil {
			return "", "", nil, err
		}
		redirected, err := network_request(ctx, user, "matrix", request, 3)
		if err != nil {
			return "", "", nil, err
		}
		defer redirected.Body.Close()
		if redirected.StatusCode != 200 {
			return "", "", nil, fmt.Errorf("the file's address answered %d", redirected.StatusCode)
		}
		if given := content_disposition(redirected.Header.Get("Content-Disposition")); given != "" {
			name = given
		}
		data, err := read_limited(redirected.Body, int64(media_maximum))
		return redirected.Header.Get("Content-Type"), name, data, err
	}
	data, err := read_limited(io.Reader(part), int64(media_maximum))
	return part.Header.Get("Content-Type"), name, data, err
}
