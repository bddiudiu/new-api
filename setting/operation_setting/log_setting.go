package operation_setting

import (
	"os"
	"strconv"
	"strings"
	"unicode"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/setting/config"
)

const (
	LogMaxRangeDaysOptionKey = "log_setting.max_range_days"
	LogSourceThirdParty      = "third_party"
	LogSourcePlayground      = "playground"
	LogSourceZhanAI          = "zhan_ai"
	LogSourceHeader          = "X-App-Source"
)

// LogSetting limits how far regular users can reach into usage logs.
type LogSetting struct {
	// UserExportEnabled lets regular users export their own usage logs.
	// Administrators can always export.
	UserExportEnabled bool `json:"user_export_enabled"`
	// MaxRangeDays is the longest time range a user can search in their logs
	// and dashboard, and the longest range any export can cover.
	MaxRangeDays int `json:"max_range_days"`
	// AllowedSources lists optional extra explicit source identifiers accepted from requests.
	AllowedSources []string `json:"allowed_sources,omitempty"`
}

var logSetting = LogSetting{
	UserExportEnabled: true,
	MaxRangeDays:      365,
}

func init() {
	config.GlobalConfig.Register("log_setting", &logSetting)
}

func GetLogSetting() *LogSetting {
	return &logSetting
}

func (s *LogSetting) MaxRangeSeconds() int64 {
	return int64(max(s.MaxRangeDays, 1)) * 24 * 60 * 60
}

func ValidateLogMaxRangeDays(value string) error {
	days, err := strconv.Atoi(value)
	if err != nil || days < 1 {
		return common.NewMessage("The longest log time range must be at least 1 day")
	}
	return nil
}

func cleanLogSourceName(raw string) string {
	source := strings.TrimSpace(raw)
	if source == "" || len(source) > 64 || strings.EqualFold(source, LogSourcePlayground) {
		return ""
	}
	for _, r := range source {
		if unicode.IsControl(r) {
			return ""
		}
	}
	return source
}

func IsAllowedLogSource(source string) bool {
	cleaned := cleanLogSourceName(source)
	if cleaned == "" {
		return false
	}
	if cleaned == LogSourceThirdParty || cleaned == LogSourceZhanAI {
		return true
	}
	for _, allowed := range logSetting.AllowedSources {
		if cleanLogSourceName(allowed) == cleaned {
			return true
		}
	}
	if raw := strings.TrimSpace(os.Getenv("LOG_ALLOWED_SOURCES")); raw != "" {
		for part := range strings.SplitSeq(raw, ",") {
			if cleanLogSourceName(part) == cleaned {
				return true
			}
		}
	}
	return false
}

func ResolveLogSource(explicit string) string {
	if cleaned := cleanLogSourceName(explicit); cleaned != "" && IsAllowedLogSource(cleaned) {
		return cleaned
	}
	return LogSourceThirdParty
}
