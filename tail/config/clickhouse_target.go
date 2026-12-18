package config

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/viant/afs/file"
	"github.com/viant/afs/url"
	"github.com/viant/bqtail/service/clickhouse"
	"github.com/viant/bqtail/stage"
)

var clickHouseTargetTemplate = regexp.MustCompile(`^([a-zA-Z_][a-zA-Z0-9_]*)\.\$\{([a-zA-Z_][a-zA-Z0-9_]*)\}$`)

// HasClickHouseTargetTemplate reports whether the ClickHouse table comes from the source path.
func (r *Rule) HasClickHouseTargetTemplate() bool {
	dest := r.ClickHouseDestination()
	return dest != nil && (strings.Contains(dest.Target, "${") || len(r.Dest.AllowedClickHouseTargets) > 0)
}

func (r *Rule) validateClickHouseTarget() error {
	destination := r.ClickHouseDestination()
	if !r.HasClickHouseTargetTemplate() {
		return destination.ValidateConfig()
	}
	if r.HasBigQuery() {
		return fmt.Errorf("ClickHouse target templates require a ClickHouse-only destination")
	}
	template := clickHouseTargetTemplate.FindStringSubmatch(destination.Target)
	if template == nil || r.Dest.Pattern == "" || len(r.Dest.AllowedClickHouseTargets) == 0 {
		return fmt.Errorf("ClickHouse target templates require database.${parameter}, Dest.Pattern, and Dest.AllowedClickHouseTargets")
	}
	if err := r.Dest.ensurePattern(); err != nil {
		return fmt.Errorf("invalid ClickHouse destination pattern: %w", err)
	}
	parameters := make(map[string]bool)
	for _, parameter := range r.Dest.Parameters {
		if parameter == nil || parameter.Name == "" || parameter.Expression == "" || parameters[parameter.Name] {
			return fmt.Errorf("invalid or repeated ClickHouse destination parameter")
		}
		parameters[parameter.Name] = true
	}
	if !parameters[template[2]] {
		return fmt.Errorf("ClickHouse target template requires parameter %q", template[2])
	}
	resolved := *destination
	for _, target := range r.Dest.AllowedClickHouseTargets {
		if !strings.HasPrefix(target, template[1]+".") {
			return fmt.Errorf("allowed ClickHouse target %q must be in database %q", target, template[1])
		}
		resolved.Target = target
		if err := resolved.ValidateConfig(); err != nil {
			return fmt.Errorf("invalid allowed ClickHouse target %q: %w", target, err)
		}
	}
	return nil
}

// ResolveClickHouseDestination expands a target without modifying the cached rule.
func (r *Rule) ResolveClickHouseDestination(source *stage.Source) (*clickhouse.Destination, error) {
	destination := r.ClickHouseDestination()
	if !r.HasClickHouseTargetTemplate() {
		return destination, nil
	}
	dest := *r.Dest
	if err := dest.ensurePattern(); err != nil {
		return nil, err
	}
	_, sourcePath := url.Base(source.URL, file.Scheme)
	if !dest.compiled.MatchString(sourcePath) {
		return nil, fmt.Errorf("source path does not match the ClickHouse destination pattern")
	}
	target, err := dest.ExpandTable(destination.Target, source)
	if err != nil {
		return nil, err
	}
	if !slices.Contains(dest.AllowedClickHouseTargets, target) {
		return nil, fmt.Errorf("ClickHouse target %q is outside the allowed targets", target)
	}
	resolved := *destination
	resolved.Target = target
	return &resolved, nil
}
