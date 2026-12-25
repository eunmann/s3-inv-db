// Package appconfig loads the optional JSON config file consumed by
// the server and CLI binaries. Each field is a pointer so callers can
// distinguish "not set" from "set to zero".
package appconfig

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"strings"
)

// ErrInventoryKeysRequired is returned by validate when an inventory
// entry has a blank source or name.
var ErrInventoryKeysRequired = errors.New("inventories[]: source and name are required")

// ErrTrailingData is returned by Load for a file with anything after its
// JSON object.
var ErrTrailingData = errors.New("more after the closing brace")

// ErrInvalidPrefix is returned by ParsePrefixes for an entry that is
// neither a CIDR nor an IP address.
var ErrInvalidPrefix = errors.New("not a CIDR or IP address")

// Config mirrors the JSON file shape. Pointer fields are nil when the
// key was absent from the file.
type Config struct {
	Addr       *string `json:"addr,omitempty"`
	Verbose    *bool   `json:"verbose,omitempty"`
	PrettyLogs *bool   `json:"pretty_logs,omitempty"`
	PriceTable *string `json:"price_table,omitempty"`

	S3Source    *string `json:"s3_source,omitempty"`
	IndexSource *string `json:"index_source,omitempty"`
	CacheDir    *string `json:"cache_dir,omitempty"`

	AutoLoad                 *bool   `json:"auto_load,omitempty"`
	PollInterval             *string `json:"auto_load_poll_interval,omitempty"` // Go duration string
	MaxIndexDisk             *string `json:"max_index_disk,omitempty"`          // size string (e.g. "200GB")
	MaxConcurrentJobs        *int    `json:"max_concurrent_jobs,omitempty"`
	AutoLoadRetentionDefault *uint32 `json:"auto_load_retention_default,omitempty"`
	DiscoveryRefreshInterval *string `json:"discovery_refresh_interval,omitempty"` // Go duration string

	BuildEventLog *string `json:"build_event_log,omitempty"`
	QueryBatchMax *int    `json:"query_batch_max,omitempty"`
	LevelCache    *string `json:"level_cache,omitempty"` // size string (e.g. "64MB"); "0" turns it off

	// TrustedProxies lists the reverse proxies (CIDRs or bare IPs) whose
	// X-Forwarded-For entries the server believes. Empty means no proxy
	// is trusted and the client IP is the TCP peer address.
	TrustedProxies []string `json:"trusted_proxies,omitempty"`

	// AllowedHosts lists the host names (or IPs) requests may be
	// addressed to; empty allows any. See ParseHosts.
	AllowedHosts []string `json:"allowed_hosts,omitempty"`

	// BasePath is the URL prefix the server is served under behind a
	// reverse proxy ("/admin/inventory"); the server validates it.
	BasePath *string `json:"base_path,omitempty"`

	Inventories []InventoryEntry `json:"inventories,omitempty"`
}

// InventoryEntry sets auto-load for one inventory: AutoLoad off, or how
// many runs stay loaded. A field it omits takes the server's default.
type InventoryEntry struct {
	AutoLoad       *bool  `json:"auto_load,omitempty"`
	Source         string `json:"source"`
	Name           string `json:"name"`
	RetentionCount uint32 `json:"retention_count,omitempty"`
}

// Load returns an empty Config (not nil) when path is empty.
func Load(path string) (*Config, error) {
	if path == "" {
		return &Config{}, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var c Config
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("parse config %s: %w", path, err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("parse config %s: %w", path, ErrTrailingData)
	}
	for i := range c.Inventories {
		e := &c.Inventories[i]
		if e.Source == "" || e.Name == "" {
			return nil, fmt.Errorf("validate config %s: %w", path, ErrInventoryKeysRequired)
		}
	}
	if _, err := ParsePrefixes(c.TrustedProxies); err != nil {
		return nil, fmt.Errorf("validate config %s: trusted_proxies: %w", path, err)
	}
	if _, err := ParseHosts(c.AllowedHosts); err != nil {
		return nil, fmt.Errorf("validate config %s: allowed_hosts: %w", path, err)
	}

	return &c, nil
}

// ParsePrefixes parses CIDRs ("10.0.0.0/8") and bare IPs ("10.1.2.3",
// treated as a single-address prefix). Blank entries are skipped.
func ParsePrefixes(ss []string) ([]netip.Prefix, error) {
	out := make([]netip.Prefix, 0, len(ss))
	for _, s := range ss {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		if p, err := netip.ParsePrefix(s); err == nil {
			out = append(out, p.Masked())

			continue
		}
		addr, err := netip.ParseAddr(s)
		if err != nil {
			return nil, fmt.Errorf("%w: %q", ErrInvalidPrefix, s)
		}
		out = append(out, netip.PrefixFrom(addr, addr.BitLen()))
	}

	return out, nil
}

// ErrInvalidHost is returned for an allowed host that isn't a host name
// or IP address.
var ErrInvalidHost = errors.New("invalid host")

// ParseHosts normalizes host names and IPs as HostName does. Blank
// entries are skipped; a port, path or scheme is refused.
func ParseHosts(ss []string) ([]string, error) {
	out := make([]string, 0, len(ss))
	for _, s := range ss {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		if _, _, err := net.SplitHostPort(s); err == nil || strings.ContainsAny(s, "/?#@ *") {
			return nil, fmt.Errorf("%w: %q (want a name or IP, without scheme, port or path)", ErrInvalidHost, s)
		}
		out = append(out, HostName(s))
	}

	return out, nil
}

// HostName is a Host header without its port, brackets and trailing dot,
// in lower case.
func HostName(host string) string {
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}

	return strings.ToLower(strings.TrimSuffix(strings.Trim(host, "[]"), "."))
}

// PickFile collapses the "flag > file > default" precedence: returns
// flagVal when the flag was set explicitly, otherwise *get(cfg) when
// cfg is non-nil and get returns non-nil, otherwise flagVal (which is
// the flag's default).
//
//nolint:ireturn // T is the caller's concrete type, not an interface to satisfy
func PickFile[T any](flagVal T, explicit bool, cfg *Config, get func(*Config) *T) T {
	if explicit {
		return flagVal
	}
	if cfg != nil {
		if p := get(cfg); p != nil {
			return *p
		}
	}

	return flagVal
}
