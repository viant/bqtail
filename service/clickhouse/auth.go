package clickhouse

import (
	"context"
	"fmt"
	"time"
)

type credentials struct {
	Username string
	Password string
}

type cachedCredentials struct {
	credentials
	expires time.Time
	loading chan struct{}
}

func (c *Client) basicCredentials(ctx context.Context, d Destination) (string, string, error) {
	if d.Auth == nil || d.Auth.Credentials == nil {
		if c.user == "" || c.pass == "" {
			return "", "", fmt.Errorf("ClickHouse credentials are required: configure Auth.Credentials or BQTAIL_CH_USER and BQTAIL_CH_PASSWORD")
		}
		return c.user, c.pass, nil
	}
	ref := d.Auth.Credentials
	if ref.URL == "" || ref.Key == "" {
		return "", "", fmt.Errorf("ClickHouse auth credentials require a secret URL and KMS key")
	}
	// Share decryptions within a warm instance, while allowing secret rotation.
	key := d.Endpoint + "\x00" + ref.URL + "\x00" + ref.Key
	var loading chan struct{}
	for {
		c.credentialsMu.Lock()
		cached, ok := c.credentials[key]
		if ok && cached.loading != nil {
			c.credentialsMu.Unlock()
			select {
			case <-ctx.Done():
				return "", "", ctx.Err()
			case <-cached.loading:
				continue
			}
		}
		if ok && time.Now().Before(cached.expires) {
			c.credentialsMu.Unlock()
			return cached.Username, cached.Password, nil
		}
		loading = make(chan struct{})
		c.credentials[key] = cachedCredentials{loading: loading}
		c.credentialsMu.Unlock()
		break
	}
	defer func() {
		c.credentialsMu.Lock()
		if c.credentials[key].loading != nil {
			delete(c.credentials, key)
		}
		close(loading)
		c.credentialsMu.Unlock()
	}()
	var value credentials
	if err := c.secrets.Decode(ctx, c.fs, ref, &value); err != nil {
		// The shared decoder can include decrypted bytes in its errors.
		return "", "", fmt.Errorf("could not decode ClickHouse credentials")
	}
	if value.Username == "" || value.Password == "" {
		return "", "", fmt.Errorf("ClickHouse secret requires Username and Password")
	}
	c.credentialsMu.Lock()
	c.credentials[key] = cachedCredentials{credentials: value, expires: time.Now().Add(5 * time.Minute)}
	c.credentialsMu.Unlock()
	return value.Username, value.Password, nil
}
