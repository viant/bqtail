package clickhouse

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/viant/afs"
	"github.com/viant/bqtail/base"
)

type authSecret struct{ calls int }

func (s *authSecret) Decode(_ context.Context, _ afs.Service, ref *base.Secret, target interface{}) error {
	s.calls++
	if ref.URL == "bad" {
		return fmt.Errorf("decrypted-password-must-not-leak")
	}
	return json.Unmarshal([]byte(`{"Username":"`+ref.URL+`","Password":"password-`+ref.URL+`"}`), target)
}

func TestDestinationCredentials(t *testing.T) {
	c, _ := NewClient("legacy", "legacy-password")
	decoder := &authSecret{}
	c.secrets = decoder
	for _, name := range []string{"a", "b", "a"} {
		d := Destination{Endpoint: "https://" + name, Auth: &Auth{Credentials: &base.Secret{URL: name, Key: "kms"}}}
		user, pass, err := c.basicCredentials(context.Background(), d)
		if err != nil || user != name || pass != "password-"+name {
			t.Fatalf("wrong credentials for %s: %v", name, err)
		}
	}
	if decoder.calls != 2 {
		t.Fatalf("decrypt calls: %d", decoder.calls)
	}
	for key, v := range c.credentials {
		v.expires = time.Time{}
		c.credentials[key] = v
	}
	d := Destination{Endpoint: "https://a", Auth: &Auth{Credentials: &base.Secret{URL: "a", Key: "kms"}}}
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, err := c.basicCredentials(context.Background(), d)
			if err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if decoder.calls != 3 {
		t.Fatalf("concurrent refresh calls: %d", decoder.calls)
	}
	d.Auth.Credentials.URL = "bad"
	_, _, err := c.basicCredentials(context.Background(), d)
	if err == nil || strings.Contains(err.Error(), "must-not-leak") {
		t.Fatalf("unsafe error: %v", err)
	}
	data, _ := json.Marshal(d)
	if strings.Contains(string(data), "password-") {
		t.Fatal("resolved credentials serialized")
	}
	user, _, err := c.basicCredentials(context.Background(), Destination{})
	if err != nil || user != "legacy" {
		t.Fatal("legacy fallback failed")
	}
	empty, _ := NewClient("", "")
	_, _, err = empty.basicCredentials(context.Background(), Destination{})
	if err == nil {
		t.Fatal("missing credentials accepted")
	}
}

func TestDestinationIAM(t *testing.T) {
	var audiences []string
	metadataServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		audiences = append(audiences, r.URL.Query().Get("audience"))
		fmt.Fprint(w, "test-id-token")
	}))
	defer metadataServer.Close()
	t.Setenv("GCE_METADATA_HOST", strings.TrimPrefix(metadataServer.URL, "http://"))
	c, _ := NewClient("legacy", "legacy-password")
	c.secrets = &authSecret{}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, pass, ok := r.BasicAuth()
		if !ok || user != "cluster" || pass != "password-cluster" {
			t.Error("wrong Basic auth")
		}
		if r.Header.Get("X-Serverless-Authorization") != "Bearer test-id-token" {
			t.Error("missing IAM token")
		}
		fmt.Fprint(w, "ok")
	}))
	defer server.Close()
	c.http.Transport = server.Client().Transport
	d := Destination{Endpoint: server.URL, Auth: &Auth{IAM: true, Credentials: &base.Secret{URL: "cluster", Key: "kms"}}}
	if _, err := c.query(context.Background(), d, "test", "SELECT 1", nil); err != nil {
		t.Fatal(err)
	}
	if len(audiences) != 1 || audiences[0] != server.URL {
		t.Fatalf("wrong audiences: %v", audiences)
	}
	// A second destination gets its own audience, without a process-wide origin.
	c.http.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("X-Serverless-Authorization") != "Bearer test-id-token" {
			t.Error("second destination missing IAM token")
		}
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(""))}, nil
	})
	d.Endpoint = "https://cluster-b.example.net"
	if _, err := c.query(context.Background(), d, "test-b", "SELECT 1", nil); err != nil {
		t.Fatal(err)
	}
	if len(audiences) != 2 || audiences[1] != d.Endpoint {
		t.Fatalf("second destination audience: %v", audiences)
	}
	d.Endpoint = server.URL
	// Explicit destination configuration overrides the legacy global IAM setting.
	t.Setenv("BQTAIL_CH_IAM_ORIGIN", server.URL)
	d.Auth.IAM = false
	c.http.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("X-Serverless-Authorization") != "" {
			t.Error("IAM enabled despite explicit false")
		}
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(""))}, nil
	})
	if _, err := c.query(context.Background(), d, "test", "SELECT 1", nil); err != nil {
		t.Fatal(err)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type blockingSecret struct{ started, release chan struct{} }

func (s *blockingSecret) Decode(ctx context.Context, _ afs.Service, _ *base.Secret, target interface{}) error {
	close(s.started)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.release:
	}
	return json.Unmarshal([]byte(`{"Username":"a","Password":"a-password"}`), target)
}

func TestDestinationRefreshIsolation(t *testing.T) {
	c, _ := NewClient("", "")
	decoder := &blockingSecret{started: make(chan struct{}), release: make(chan struct{})}
	c.secrets = decoder
	c.credentials["https://b\x00b\x00kms"] = cachedCredentials{credentials: credentials{Username: "b", Password: "b-password"}, expires: time.Now().Add(time.Minute)}
	d := Destination{Endpoint: "https://a", Auth: &Auth{Credentials: &base.Secret{URL: "a", Key: "kms"}}}
	done := make(chan error, 1)
	go func() { _, _, err := c.basicCredentials(context.Background(), d); done <- err }()
	<-decoder.started
	defer func() {
		close(decoder.release)
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := c.basicCredentials(ctx, d); err != context.Canceled {
		t.Fatalf("waiting caller did not cancel: %v", err)
	}
	d = Destination{Endpoint: "https://b", Auth: &Auth{Credentials: &base.Secret{URL: "b", Key: "kms"}}}
	// Use a distinct reference: destinations must remain immutable during requests.
	result := make(chan error, 1)
	go func() {
		user, _, err := c.basicCredentials(context.Background(), d)
		if user != "b" && err == nil {
			err = fmt.Errorf("wrong user")
		}
		result <- err
	}()
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("cluster B blocked by cluster A refresh")
	}
}

func TestDestinationIAP(t *testing.T) {
	const clientA = "123-cluster-a.apps.googleusercontent.com"
	const clientB = "456-cluster-b.apps.googleusercontent.com"
	metadataServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("format") != "full" {
			t.Error("IAP requires full metadata token format")
		}
		audience := r.URL.Query().Get("audience")
		if audience != clientA && audience != clientB {
			t.Errorf("unexpected IAP audience %q", audience)
		}
		fmt.Fprint(w, "token-for-"+audience)
	}))
	defer metadataServer.Close()
	t.Setenv("GCE_METADATA_HOST", strings.TrimPrefix(metadataServer.URL, "http://"))
	var redirected bool
	sink := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirected = true
		t.Error("redirect received authentication request")
	}))
	defer sink.Close()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, pass, ok := r.BasicAuth()
		if !ok || user != "user" || pass != "password" {
			t.Error("ClickHouse Basic auth lost")
		}
		if r.Header.Get("X-Serverless-Authorization") != "" {
			t.Error("Cloud Run header sent to IAP")
		}
		body, _ := io.ReadAll(r.Body)
		if r.Header.Get("Proxy-Authorization") != "Bearer token-for-"+string(body) {
			t.Error("wrong IAP bearer token")
		}
		if string(body) == clientB {
			http.Redirect(w, r, sink.URL, http.StatusTemporaryRedirect)
			return
		}
		fmt.Fprint(w, "ok")
	}))
	defer server.Close()
	c, _ := NewClient("user", "password")
	c.http.Transport = server.Client().Transport
	for _, id := range []string{clientA, clientB} {
		d := Destination{Endpoint: server.URL, Auth: &Auth{IAM: true, IAPClientID: id}}
		_, err := c.query(context.Background(), d, "iap-test", id, nil)
		if id == clientA && err != nil {
			t.Fatal(err)
		}
		if id == clientB && err == nil {
			t.Fatal("redirect accepted")
		}
	}
	if redirected {
		t.Fatal("token followed redirect")
	}
	for _, auth := range []*Auth{{IAPClientID: clientA}, {IAM: true, IAPClientID: "https://wrong.example"}, {IAM: true, IAPClientID: "bad\r\nheader"}} {
		if _, err := c.query(context.Background(), Destination{Endpoint: server.URL, Auth: auth}, "invalid", "SELECT 1", nil); err == nil {
			t.Fatal("invalid IAP configuration accepted")
		}
	}
}
