package main

import "testing"

func TestChatTokenCeiling(t *testing.T) {
	for _, value := range []string{"bad", "0", "-1", "9223372036854775808", "9007199254740991", "9007199254740992"} {
		_, err := loadChatConfig(func(key string) string {
			if key == "GATEWAY_MAX_TOKENS" {
				return value
			}

			return ""
		})
		if (err == nil) != (value == "9007199254740991") {
			t.Errorf("unexpected validation for %s: %v", value, err)
		}
	}
}
