package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// OAuthConfig is the platform OAuth2 authorization-code client: endpoint
// URLs come from sources/platform.yaml (operator-provided config, never a
// hardcoded host); the client secret stays out of config files and is
// injected by the caller at construction time.
type OAuthConfig struct {
	ClientID     string
	ClientSecret string
	AuthorizeURL string
	TokenURL     string
	RedirectURI  string
	Scopes       []string
}

// Token is one OAuth2 token-endpoint response. ExpiresIn is seconds; the
// poller turns it into an absolute expiry.
type Token struct {
	AccessToken  string `json:"access_token"`
	TokenType    string `json:"token_type"`
	ExpiresIn    int    `json:"expires_in"`
	RefreshToken string `json:"refresh_token"`
	Scope        string `json:"scope"`
}

// tokenError is the RFC-6749 error payload a token endpoint returns on
// failure (HTTP 4xx with {"error": "..."}).
type tokenError struct {
	Error       string `json:"error"`
	Description string `json:"error_description"`
}

// AuthURL builds the authorization-request URL the operator opens in a
// browser to start the authorization-code flow. v1 ships no loopback
// callback listener: the operator copies the authorization code out of the
// redirect manually and feeds it to ExchangeCode. state is echoed by the
// authorization server and must be checked by the caller; the client
// secret is never part of the front-channel request.
func AuthURL(cfg OAuthConfig, state string) (string, error) {
	if strings.TrimSpace(cfg.AuthorizeURL) == "" {
		return "", errors.New("oauth: authorize url is empty")
	}
	if strings.TrimSpace(cfg.ClientID) == "" {
		return "", errors.New("oauth: client id is empty")
	}
	u, err := url.Parse(cfg.AuthorizeURL)
	if err != nil {
		return "", fmt.Errorf("oauth: parse authorize url: %w", err)
	}
	q := u.Query()
	q.Set("response_type", "code")
	q.Set("client_id", cfg.ClientID)
	if cfg.RedirectURI != "" {
		q.Set("redirect_uri", cfg.RedirectURI)
	}
	if len(cfg.Scopes) > 0 {
		q.Set("scope", strings.Join(cfg.Scopes, " "))
	}
	if state != "" {
		q.Set("state", state)
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// ExchangeCode swaps one authorization code for a token set at the token
// endpoint (form-encoded POST per RFC-6749 section 4.1.3). Fail-closed:
// any non-2xx, undecodable body, error payload, or missing access token is
// an error — never a partial token.
func ExchangeCode(ctx context.Context, cfg OAuthConfig, code string, hc *http.Client) (Token, error) {
	form := baseTokenForm(cfg)
	form.Set("grant_type", "authorization_code")
	form.Set("code", code)
	return tokenRequest(ctx, cfg.TokenURL, form, hc)
}

// Refresh swaps a refresh token for a fresh token set (RFC-6749 section 6).
func Refresh(ctx context.Context, cfg OAuthConfig, refreshToken string, hc *http.Client) (Token, error) {
	form := baseTokenForm(cfg)
	form.Set("grant_type", "refresh_token")
	form.Set("refresh_token", refreshToken)
	return tokenRequest(ctx, cfg.TokenURL, form, hc)
}

// baseTokenForm carries the client credentials every grant type needs.
func baseTokenForm(cfg OAuthConfig) url.Values {
	form := url.Values{}
	form.Set("client_id", cfg.ClientID)
	form.Set("client_secret", cfg.ClientSecret)
	if cfg.RedirectURI != "" {
		form.Set("redirect_uri", cfg.RedirectURI)
	}
	return form
}

// tokenRequest posts one grant to the token endpoint and decodes the
// response. The client_secret travels only in the POST body (never a URL).
func tokenRequest(ctx context.Context, tokenURL string, form url.Values, hc *http.Client) (Token, error) {
	if strings.TrimSpace(tokenURL) == "" {
		return Token{}, errors.New("oauth: token url is empty")
	}
	if hc == nil {
		hc = http.DefaultClient
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return Token{}, fmt.Errorf("oauth: build token request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	res, err := hc.Do(req)
	if err != nil {
		return Token{}, fmt.Errorf("oauth: token request: %w", err)
	}
	defer func() {
		_ = res.Body.Close()
	}()
	body, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if err != nil {
		return Token{}, fmt.Errorf("oauth: read token response: %w", err)
	}
	var terr tokenError
	_ = json.Unmarshal(body, &terr)
	if res.StatusCode < 200 || res.StatusCode > 299 || terr.Error != "" {
		return Token{}, fmt.Errorf("oauth: token endpoint rejected request status=%d error=%s (%s)", res.StatusCode, terr.Error, terr.Description)
	}
	var tok Token
	if err := json.Unmarshal(body, &tok); err != nil {
		return Token{}, fmt.Errorf("oauth: decode token response: %w", err)
	}
	if strings.TrimSpace(tok.AccessToken) == "" {
		return Token{}, errors.New("oauth: token response carries no access_token")
	}
	return tok, nil
}
