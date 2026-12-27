package workspace

import (
	"context"
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHTTPAccessChecker_CanUploadSuccess(t *testing.T) {
	workspaceID := "workspace-1"
	userID := "user-1"

	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/workspaces/"+workspaceID+"/participants", r.URL.Path)
		assert.Equal(t, userID, r.Header.Get("X-User-ID"))
		assert.Empty(t, r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	checker := NewHTTPAccessChecker(server.URL+"/", server.Client())

	allowed, err := checker.CanUpload(context.Background(), workspaceID, userID)
	require.NoError(t, err)
	assert.True(t, allowed)
}

func TestHTTPAccessChecker_TransportFailsClosed(t *testing.T) {
	var hits atomic.Int64
	plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits.Add(1); w.WriteHeader(http.StatusOK) }))
	defer plain.Close()
	secure := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits.Add(1); w.WriteHeader(http.StatusOK) }))
	defer secure.Close()
	redirect := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, plain.URL, http.StatusFound) }))
	defer redirect.Close()
	wrongName := secure.Client()
	wrongName.Transport.(*http.Transport).TLSClientConfig.ServerName = "wrong.invalid"
	// Separate TLS server above is needed because httptest.Client returns a
	// shared client; construct trusted and deliberately unsafe configurations.
	trusted := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: secure.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs}}}
	unsafe := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}} // rejected before network
	cases := []struct {
		name, endpoint string
		client         *http.Client
		wantError      bool
	}{
		{"plaintext", plain.URL, plain.Client(), true},
		{"unknown-ca", secure.URL, nil, true},
		{"wrong-name", secure.URL, wrongName, true},
		{"unsafe-client", secure.URL, unsafe, true},
		{"downgrade-redirect", redirect.URL, redirect.Client(), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := hits.Load()
			checker := NewHTTPAccessChecker(tc.endpoint, tc.client)
			allowed, err := checker.CanUpload(context.Background(), "workspace", "owner")
			if tc.wantError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.False(t, allowed)
			require.Equal(t, before, hits.Load(), "untrusted policy target was reached")
		})
	}
	allowed, err := NewHTTPAccessChecker(secure.URL, trusted).CanUpload(context.Background(), "workspace", "owner")
	require.NoError(t, err)
	require.True(t, allowed)
}

func TestHTTPAccessChecker_DeniedStatuses(t *testing.T) {
	tests := []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound}

	for _, status := range tests {
		t.Run(http.StatusText(status), func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(status)
			}))
			defer server.Close()

			checker := NewHTTPAccessChecker(server.URL, server.Client())
			allowed, err := checker.CanUpload(context.Background(), "workspace-1", "user-1")
			require.NoError(t, err)
			assert.False(t, allowed)
		})
	}
}

func TestHTTPAccessChecker_ServerError(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	checker := NewHTTPAccessChecker(server.URL, server.Client())
	allowed, err := checker.CanUpload(context.Background(), "workspace-1", "user-1")

	require.Error(t, err)
	assert.False(t, allowed)
	assert.Contains(t, err.Error(), "workspace service status: 500")
}

func TestHTTPAccessChecker_EmptyBaseURL(t *testing.T) {
	checker := NewHTTPAccessChecker("", nil)

	allowed, err := checker.CanUpload(context.Background(), "workspace-1", "user-1")
	require.Error(t, err)
	assert.False(t, allowed)
	assert.Contains(t, err.Error(), "workspace checker is not configured")
}

func TestHTTPAccessChecker_SkipsCallWhenInputIncomplete(t *testing.T) {
	callCount := 0
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount++
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	checker := NewHTTPAccessChecker(server.URL, server.Client())

	allowed, err := checker.CanUpload(context.Background(), "", "user-1")
	require.NoError(t, err)
	assert.False(t, allowed)

	allowed, err = checker.CanUpload(context.Background(), "workspace-1", "")
	require.NoError(t, err)
	assert.False(t, allowed)

	assert.Equal(t, 0, callCount)
}
