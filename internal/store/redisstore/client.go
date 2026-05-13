package redisstore

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

type Config struct {
	URL          string
	PoolSize     int
	DialTimeout  time.Duration
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
}

func NewClient(ctx context.Context, cfg Config) (*redis.Client, error) {
	if cfg.URL == "" {
		return nil, fmt.Errorf("redis URL is required")
	}

	opts, err := redis.ParseURL(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("parsing redis URL: %w", err)
	}

	if cfg.PoolSize > 0 {
		opts.PoolSize = cfg.PoolSize
	}
	if cfg.DialTimeout > 0 {
		opts.DialTimeout = cfg.DialTimeout
	}
	if cfg.ReadTimeout > 0 {
		opts.ReadTimeout = cfg.ReadTimeout
	}
	if cfg.WriteTimeout > 0 {
		opts.WriteTimeout = cfg.WriteTimeout
	}

	client := redis.NewClient(opts)

	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		client.Close()
		return nil, fmt.Errorf("redis ping failed: %w", err)
	}

	return client, nil
}

// Future enhancements (not implemented; here as a roadmap):
//
//   1. Redis Sentinel support for high-availability deployments.
//      Sentinel watches a primary/replica set and promotes a replica
//      to primary if the primary fails. Use redis.NewFailoverClient
//      with FailoverOptions{MasterName, SentinelAddrs, ...}. Auth and
//      TLS still work via the URL; the URL scheme is "redis-sentinel://".
//
//   2. Redis Cluster support for horizontal sharding.
//      Use redis.NewClusterClient with ClusterOptions. The Lua scripts
//      in this package are already cluster-compatible because each script
//      only touches one key — multi-key Lua in a cluster requires the
//      keys to hash to the same slot using the {tag} syntax.
//
//   3. TLS configuration beyond the URL scheme.
//      ParseURL with "rediss://..." enables TLS with system roots and
//      hostname verification. Production deployments with self-signed
//      certs or custom CAs need direct TLSConfig manipulation on
//      opts.TLSConfig (custom RootCAs, InsecureSkipVerify for dev).
//
//   4. Background health monitoring.
//      The startup Ping verifies initial connectivity. A long-running
//      service should also detect mid-flight Redis outages — either via
//      periodic Ping in a goroutine (with metric emission) or by
//      tracking error rates from real operations and surfacing them
//      to a /healthz endpoint.
//
//   5. Retry policy for transient errors.
//      go-redis has built-in retry for some errors (network blips,
//      MOVED/ASK in cluster). The current Options.MaxRetries default
//      is 3. For rate-limiter-specific semantics, we might want
//      "fail fast and let the caller decide" rather than retry —
//      a rate limit decision delayed by retries can be worse than
//      a denial returned quickly.
//
//   6. Metrics integration.
//      Pool stats (PoolStats.Hits, Misses, Timeouts, TotalConns,
//      IdleConns, StaleConns) and command-level latency histograms.
//      Prometheus is the industry standard; the github.com/redis/go-redis
//      OpenTelemetry hook (redisotel) provides this with minimal code.
//
//   7. Read replica routing.
//      Rate limit reads (e.g., metrics/observability queries) could
//      go to replicas while writes (every Lua INCR) go to the primary.
//      Relevant once Sentinel or Cluster is in place.
