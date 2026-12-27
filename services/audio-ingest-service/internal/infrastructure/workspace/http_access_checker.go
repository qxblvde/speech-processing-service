package workspace

import (
	"context"
	"crypto/tls"
	"fmt"
	"github.com/DictAI/Microservices/contracts/identity/httpauth"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type HTTPAccessChecker struct {
	lookupSecret string
	baseURL      string
	client       *http.Client
	configErr    error
}

func NewHTTPAccessChecker(baseURL string, client *http.Client) *HTTPAccessChecker {
	c := &HTTPAccessChecker{
		baseURL: strings.TrimRight(baseURL, "/"),
	}
	u, err := url.Parse(c.baseURL)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		c.configErr = errorsNotConfigured("workspace endpoint must be HTTPS without credentials, query or fragment")
		return c
	}
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	copyClient := *client
	baseTransport := http.DefaultTransport
	if client.Transport != nil {
		baseTransport = client.Transport
	}
	t, ok := baseTransport.(*http.Transport)
	if !ok {
		c.configErr = errorsNotConfigured("workspace requires a verifying HTTP transport")
		return c
	}
	t = t.Clone()
	if t.TLSClientConfig == nil {
		t.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	} else {
		t.TLSClientConfig = t.TLSClientConfig.Clone()
		if t.TLSClientConfig.InsecureSkipVerify {
			c.configErr = errorsNotConfigured("workspace TLS verification cannot be disabled")
			return c
		}
		if t.TLSClientConfig.MinVersion < tls.VersionTLS12 {
			t.TLSClientConfig.MinVersion = tls.VersionTLS12
		}
	}
	copyClient.Transport = t
	// Never forward the asserted identity to a redirected endpoint, including
	// redirects within HTTPS. Only the configured policy endpoint is trusted.
	copyClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	c.client = &copyClient
	return c
}

func (c *HTTPAccessChecker) Validate() error { return c.configErr }

func (c *HTTPAccessChecker) CanUpload(ctx context.Context, workspaceID, userID string) (bool, error) {
	if c.configErr != nil {
		return false, c.configErr
	}
	if workspaceID == "" || userID == "" {
		return false, nil
	}

	endpoint := c.baseURL + "/workspaces/" + url.PathEscape(workspaceID) + "/participants"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return false, fmt.Errorf("build workspace request: %w", err)
	}

	req.Header.Set("X-User-ID", userID)

	httpauth.SignLookup(req, c.lookupSecret)
	resp, err := c.client.Do(req)
	if err != nil {
		return false, fmt.Errorf("call workspace service: %w", err)
	}
	defer func() {
		if closeErr := resp.Body.Close(); closeErr != nil {
			log.Printf("workspace access checker: close response body: %v", closeErr)
		}
	}()
	if resp.TLS == nil || len(resp.TLS.VerifiedChains) == 0 {
		return false, fmt.Errorf("workspace response has no verified TLS identity")
	}

	switch resp.StatusCode {
	case http.StatusOK:
		return true, nil
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound:
		return false, nil
	default:
		if resp.StatusCode >= http.StatusInternalServerError {
			return false, fmt.Errorf("workspace service status: %d", resp.StatusCode)
		}
		return false, nil
	}
}

func errorsNotConfigured(message string) error {
	return fmt.Errorf("workspace checker is not configured: %s", message)
}

func (c *HTTPAccessChecker) SetLookupSecret(secret string) { c.lookupSecret = secret }
