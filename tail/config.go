package tail

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/pkg/errors"
	"github.com/viant/afs"
	"github.com/viant/afs/cache"
	"github.com/viant/bqtail/base"
	"github.com/viant/bqtail/tail/config"
	"os"
	"strings"
)

// Config represents a tail config
type Config struct {
	base.Config
	config.Ruleset
	//Disabled if set, it globally disables all rules for new data ingestion - option intended for bqtail major version migration
	Disabled *bool
	//Async if set it globally changes status for all rule
	Async *bool
}

// init initializes config
func (c *Config) Init(ctx context.Context, fs afs.Service) error {
	err := c.Config.Init(ctx)
	if err != nil {
		return err
	}
	if err = c.Ruleset.Init(ctx, fs, c.ProjectID); err != nil {
		return err
	}
	c.initLoadedRules()
	return nil
}

// Match matches rule
func (c Config) Match(URL string) []*config.Rule {
	matched := c.Ruleset.Match(URL)
	if len(matched) > 0 {
		for i := range matched {
			if matched[i].UsesWorkflow() {
				rule := *matched[i]
				if rule.Dest != nil {
					dest := *rule.Dest
					rule.Dest = &dest
				}
				matched[i] = &rule
			}
			if c.Disabled != nil && *c.Disabled {
				matched[i].Disabled = true
			}
			if c.Async != nil && matched[i].ClickHouse == nil {
				matched[i].Async = *c.Async
			}
		}

	}
	return matched
}

// TaskURL returns task URL
func (c Config) TaskURL(rule *config.Rule) string {
	baseURL := c.SyncTaskURL
	if rule.Async {
		baseURL = c.AsyncTaskURL
	}
	return baseURL
}

func (c *Config) initLoadedRules() {
	if len(c.Rules) == 0 {
		return
	}
	for _, route := range c.Rules {
		if route.Batch != nil {
			route.Batch.Init()
		}
	}
}

// ReloadIfNeeded reloads rules if needed
func (c *Config) ReloadIfNeeded(ctx context.Context, fs afs.Service) error {
	changed, err := c.Ruleset.ReloadIfNeeded(ctx, fs)
	if err != nil {
		return err
	}
	if changed {
		c.initLoadedRules()
	}
	return err
}

// Validate checks if config is valid
func (c *Config) Validate() error {
	err := c.Config.Validate()
	if err != nil {
		return err
	}
	if c.CorruptedFileURL == "" {
		return fmt.Errorf("corruptedFileURL were empty")
	}
	if c.Ruleset.UsesBatchInSyncMode() && c.SyncTaskURL == "" {
		return fmt.Errorf("syncTaskURL were empty")
	}
	return c.Ruleset.Validate()
}

// NewConfigFromEnv creates config from env
func NewConfigFromEnv(ctx context.Context, key string) (*Config, error) {
	if key == "" {
		return nil, errors.New("os env cfg key was empty")
	}
	data := os.Getenv(key)
	if data == "" {
		return nil, fmt.Errorf("env.%v was empty", key)
	}
	cfg := &Config{}
	err := json.NewDecoder(strings.NewReader(data)).Decode(cfg)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to decode config :%s", data)
	}

	if err = cfg.Init(ctx, afs.New()); err != nil {
		return nil, err
	}
	err = cfg.Validate()
	return cfg, err
}

// NewConfigFromURL creates new config from URL
func NewConfigFromURL(ctx context.Context, URL string) (*Config, error) {
	storageService := cache.Singleton(URL)
	var data []byte
	var err error
	err = base.RunWithRetries(func() error {
		data, err = storageService.DownloadWithURL(ctx, URL)
		return err
	})
	if err != nil {
		return nil, err
	}
	cfg := &Config{}
	err = json.Unmarshal(data, cfg)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to decode config :%s", URL)
	}
	cfg.URL = URL
	if err = cfg.Init(ctx, storageService); err != nil {
		return cfg, err
	}
	err = cfg.Validate()
	return cfg, err
}

// NewConfig creates a new config from env (json or URL)
func NewConfig(ctx context.Context, keyOrURL string) (*Config, error) {
	if keyOrURL == "" {
		return nil, fmt.Errorf("config keyOrURL was empty")
	}
	if strings.Contains(keyOrURL, "://") {
		return NewConfigFromURL(ctx, keyOrURL)
	}
	value := os.Getenv(keyOrURL)
	if json.Valid([]byte(value)) {
		return NewConfigFromEnv(ctx, keyOrURL)
	}
	return NewConfigFromURL(ctx, value)
}
