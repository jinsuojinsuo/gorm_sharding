package gorm_sharding

import (
	"fmt"
	"strconv"
	"time"
)

// strategyFunc 用函数组合实现 ShardingStrategy，避免为每种时间粒度写重复结构体。
type strategyFunc struct {
	suffix func(time.Time) string
	prev   func(time.Time) time.Time
	parse  func(string, *time.Location) (time.Time, bool)
}

// Suffix 调用具体策略的后缀生成函数。
func (s strategyFunc) Suffix(t time.Time) string {
	return s.suffix(t)
}

// Prev 调用具体策略的上一个分片时间计算函数。
func (s strategyFunc) Prev(t time.Time) time.Time {
	return s.prev(t)
}

// ParseSuffix 将不包含表前缀的真实分表后缀解析为指定时区下的周期开始时间。
// 例如 MonthStrategy 的 "202608" 会解析为 2026-08-01 00:00:00。
func (s strategyFunc) ParseSuffix(suffix string, location *time.Location) (time.Time, bool) {
	return s.parse(suffix, location)
}

var (
	// YearStrategy 按年分表，表名后缀格式为 2006。
	YearStrategy = strategyFunc{
		suffix: func(t time.Time) string { return t.Format("2006") },
		// 使用周期内部的时间代表上一年，避开年初午夜的时区跳变。
		prev: func(t time.Time) time.Time {
			return time.Date(t.Year()-1, time.July, 1, 12, 0, 0, 0, t.Location())
		},
		parse: func(suffix string, location *time.Location) (time.Time, bool) {
			return parseTimeSuffix("2006", suffix, location)
		},
	}
	// MonthStrategy 按月分表，表名后缀格式为 200601。
	MonthStrategy = strategyFunc{
		suffix: func(t time.Time) string { return t.Format("200601") },
		// 月中正午既避开月末溢出，也避开月初午夜不存在导致的跨月归一化。
		prev: func(t time.Time) time.Time {
			return time.Date(t.Year(), t.Month()-1, 15, 12, 0, 0, 0, t.Location())
		},
		parse: func(suffix string, location *time.Location) (time.Time, bool) {
			return parseTimeSuffix("200601", suffix, location)
		},
	}
	// WeekStrategy 按 ISO 周分表，表名后缀格式为 2006_w01。
	WeekStrategy = strategyFunc{
		suffix: func(t time.Time) string {
			year, week := t.ISOWeek()
			return fmt.Sprintf("%04d_w%02d", year, week)
		},
		prev: func(t time.Time) time.Time {
			// 上周四正午始终位于上一个 ISO 周内，避免周初午夜跳变跨到更早一周。
			weekday := (int(t.Weekday()) + 6) % 7
			return time.Date(t.Year(), t.Month(), t.Day()-weekday-4, 12, 0, 0, 0, t.Location())
		},
		parse: parseISOWeekSuffix,
	}
	// DayStrategy 按日分表，表名后缀格式为 20060102。
	DayStrategy = strategyFunc{
		suffix: func(t time.Time) string { return t.Format("20060102") },
		prev: func(t time.Time) time.Time {
			previous := time.Date(t.Year(), t.Month(), t.Day()-1, 12, 0, 0, 0, t.Location())
			if previous.Format("20060102") == t.Format("20060102") {
				// 跨日期变更线可能整日不存在；必须继续退回，不能停留在当前日。
				previous = previous.Add(-24 * time.Hour)
			}
			return previous
		},
		parse: func(suffix string, location *time.Location) (time.Time, bool) {
			return parseTimeSuffix("20060102", suffix, location)
		},
	}
	// HourStrategy 按小时分表，表名后缀格式为 2006010215。
	HourStrategy = strategyFunc{
		suffix: func(t time.Time) string { return t.Format("2006010215") },
		prev:   func(t time.Time) time.Time { return t.Add(-time.Hour) },
		parse: func(suffix string, location *time.Location) (time.Time, bool) {
			return parseTimeSuffix("2006010215", suffix, location)
		},
	}
)

// parseTimeSuffix 使用固定时区解析格式固定的分表后缀。
func parseTimeSuffix(layout, suffix string, location *time.Location) (time.Time, bool) {
	if location == nil {
		return time.Time{}, false
	}
	parsed, err := time.ParseInLocation(layout, suffix, location)
	if err != nil {
		return time.Time{}, false
	}
	if parsed.Format(layout) != suffix {
		// 午夜被时区跳变跳过时，Go 可能归一化到前一天；转换点才是周期起点。
		_, transition := parsed.ZoneBounds()
		if transition.IsZero() || transition.Format(layout) != suffix {
			return time.Time{}, false
		}
		parsed = transition
	}
	// 重复的本地午夜或小时需要取第一次出现的瞬间，不能漏掉回拨前的那一段。
	zoneStart, _ := parsed.ZoneBounds()
	if !zoneStart.IsZero() {
		_, previousOffset := zoneStart.Add(-time.Nanosecond).Zone()
		_, currentOffset := parsed.Zone()
		if previousOffset > currentOffset {
			earlier := parsed.Add(-time.Duration(previousOffset-currentOffset) * time.Second)
			if earlier.Format(layout) == suffix {
				parsed = earlier
			}
		}
	}
	return parsed, true
}

// parseISOWeekSuffix 将 2006_w01 格式后缀解析为该 ISO 周周一的零点。
func parseISOWeekSuffix(suffix string, location *time.Location) (time.Time, bool) {
	if location == nil || len(suffix) != 8 || suffix[4:6] != "_w" {
		return time.Time{}, false
	}
	year, yearErr := strconv.Atoi(suffix[:4])
	week, weekErr := strconv.Atoi(suffix[6:])
	if yearErr != nil || weekErr != nil || week < 1 {
		return time.Time{}, false
	}

	// 先在 UTC 中确定公历日期，避免本地午夜跳变改变周一所属日期。
	janFourth := time.Date(year, time.January, 4, 0, 0, 0, 0, time.UTC)
	weekdayOffset := (int(janFourth.Weekday()) + 6) % 7
	monday := janFourth.AddDate(0, 0, -weekdayOffset+7*(week-1))
	start := time.Date(monday.Year(), monday.Month(), monday.Day(), 0, 0, 0, 0, location)
	parsedYear, parsedWeek := start.ISOWeek()
	if parsedYear != year || parsedWeek != week {
		_, transition := start.ZoneBounds()
		transitionYear, transitionWeek := transition.ISOWeek()
		if transition.IsZero() || transitionYear != year || transitionWeek != week {
			return time.Time{}, false
		}
		start = transition
	}
	return start, true
}
