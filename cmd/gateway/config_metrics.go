package main

import (
	"fmt"
	"strconv"
	"time"
)

const (
	maxConcurrentScrapes = 2
	metricsScrapeTimeout = 2 * time.Second
)

// loadMetricsKeyCapacity defaults to grouping all authenticated keys under one label.
func loadMetricsKeyCapacity(getenv func(string) string) (int, error) {
	value := getenv("GATEWAY_METRICS_KEY_CAPACITY")
	if value == "" {
		return 0, nil
	}

	capacity, err := strconv.Atoi(value)
	if err != nil || capacity < 0 {
		return 0, fmt.Errorf("validate GATEWAY_METRICS_KEY_CAPACITY: requires a non-negative integer")
	}

	return capacity, nil
}
