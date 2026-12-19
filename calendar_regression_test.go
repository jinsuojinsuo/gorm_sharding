package gorm_sharding

import (
	"testing"
	"time"
)

func TestCalendarPrevDoesNotSkipPeriodsAtOffsetChanges(t *testing.T) {
	for _, test := range []struct {
		name     string
		zone     string
		strategy ShardingStrategy
		year     int
		month    time.Month
		day      int
		hour     int
		want     string
	}{
		{"午夜缺失的前一日", "America/Sao_Paulo", DayStrategy, 2018, 11, 5, 0, "20181104"},
		{"整日跳过的前一日", "Pacific/Apia", DayStrategy, 2011, 12, 31, 12, "20111229"},
		{"月初午夜缺失的前一月", "America/Sao_Paulo", MonthStrategy, 1951, 1, 1, 0, "195012"},
		{"周初午夜缺失的前一周", "America/Argentina/Buenos_Aires", WeekStrategy, 1930, 12, 8, 0, "1930_w49"},
		{"年初午夜缺失的前一年", "America/Lima", YearStrategy, 1939, 1, 1, 0, "1938"},
	} {
		t.Run(test.name, func(t *testing.T) {
			location, err := time.LoadLocation(test.zone)
			if err != nil {
				t.Fatal(err)
			}
			at := time.Date(test.year, test.month, test.day, test.hour, 0, 0, 0, location)
			previous := test.strategy.Prev(at)
			if got := test.strategy.Suffix(previous); got != test.want || !previous.Before(at) {
				t.Fatalf("前一周期应为 %s 且时间必须递减: at=%s previous=%s suffix=%s", test.want, at, previous, got)
			}
		})
	}
}

func TestCalendarSuffixStartsAtFirstValidInstant(t *testing.T) {
	for _, test := range []struct {
		zone     string
		strategy ShardingStrategy
		suffix   string
		wantUTC  string
	}{
		{"America/Sao_Paulo", DayStrategy, "20181104", "2018-11-04T03:00:00Z"},
		{"America/Sao_Paulo", MonthStrategy, "195012", "1950-12-01T03:00:00Z"},
		{"America/Argentina/Buenos_Aires", WeekStrategy, "1930_w49", "1930-12-01T04:00:00Z"},
		{"America/Lima", YearStrategy, "1938", "1938-01-01T05:00:00Z"},
		{"Pacific/Apia", DayStrategy, "18920704", "1892-07-03T11:26:56Z"},
		{"Pacific/Apia", WeekStrategy, "1892_w27", "1892-07-03T11:26:56Z"},
	} {
		t.Run(test.suffix, func(t *testing.T) {
			location, err := time.LoadLocation(test.zone)
			if err != nil {
				t.Fatal(err)
			}
			start, ok := test.strategy.ParseSuffix(test.suffix, location)
			if !ok || start.UTC().Format(time.RFC3339) != test.wantUTC {
				t.Fatalf("午夜不存在时应从周期第一个有效瞬间开始: start=%s ok=%v want=%s", start, ok, test.wantUTC)
			}
		})
	}
}

func TestCalendarDoesNotAcceptEntirelySkippedPeriod(t *testing.T) {
	location, err := time.LoadLocation("Pacific/Apia")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := DayStrategy.ParseSuffix("20111230", location); ok {
		t.Fatal("日期变更线跳过的整日不能成为有效分表后缀")
	}
}
