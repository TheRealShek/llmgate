package main

import (
	"fmt"
	"strconv"
	"time"
)

const (
	keyStoreTimeout       = 2 * time.Second
	authCacheCapacity     = 1024
	maxCountResponseBytes = 8 << 20
)

type quotaConfig struct {
	gracePercent       int64
	promptCountTimeout time.Duration
}

// loadQuotaConfig bounds daily grace and the time allowed to count a prompt.
func loadQuotaConfig(getenv func(string) string) (quotaConfig, error) {
	var cfg quotaConfig
	var err error

	if value := getenv("GATEWAY_QUOTA_GRACE_PERCENT"); value != "" {
		cfg.gracePercent, err = strconv.ParseInt(value, 10, 64)
		if err != nil || cfg.gracePercent < 0 || cfg.gracePercent > 100 {
			return quotaConfig{}, fmt.Errorf("validate GATEWAY_QUOTA_GRACE_PERCENT: requires an integer from 0 to 100")
		}
	}

	cfg.promptCountTimeout, err = envDuration(getenv, "GATEWAY_QUOTA_COUNT_TIMEOUT", 2*time.Second)
	if err != nil {
		return quotaConfig{}, err
	}

	return cfg, nil
}
