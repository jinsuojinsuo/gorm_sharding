package gorm_sharding

import (
	"testing"
	"time"
)

func TestLikePrefixKeepsWholeMonthAfterMidnightGap(t *testing.T) {
	location, err := time.LoadLocation("America/Sao_Paulo")
	if err != nil {
		t.Fatal(err)
	}
	start, end, err := parseShardingLikePrefix("1950-12%", location)
	if err != nil {
		t.Fatal(err)
	}
	lastDay := time.Date(1950, 12, 31, 12, 0, 0, 0, location)
	if start.After(lastDay) || !end.After(lastDay) {
		t.Fatalf("月初午夜缺失不能截掉月末: start=%s end=%s lastDay=%s", start, end, lastDay)
	}
}

func TestLikeHourPrefixIncludesBothRepeatedHours(t *testing.T) {
	for _, test := range []struct{ zone, pattern, startUTC, endUTC string }{
		{"America/New_York", "2024-11-03 01%", "2024-11-03T05:00:00Z", "2024-11-03T07:00:00Z"},
		{"Europe/Berlin", "2024-10-27 02%", "2024-10-27T00:00:00Z", "2024-10-27T02:00:00Z"},
	} {
		t.Run(test.zone, func(t *testing.T) {
			location, err := time.LoadLocation(test.zone)
			if err != nil {
				t.Fatal(err)
			}
			start, end, err := parseShardingLikePrefix(test.pattern, location)
			if err != nil || start.UTC().Format(time.RFC3339) != test.startUTC || end.UTC().Format(time.RFC3339) != test.endUTC {
				t.Fatalf("重复小时应覆盖两个真实时间段: start=%s end=%s err=%v", start, end, err)
			}
		})
	}
}

func TestLikePrefixEndsAtTransitionWhenNextPeriodIsSkipped(t *testing.T) {
	for _, test := range []struct{ zone, pattern, endUTC string }{
		{"America/New_York", "2024-03-10 01%", "2024-03-10T07:00:00Z"},
		{"Pacific/Apia", "2011-12-29%", "2011-12-30T10:00:00Z"},
	} {
		t.Run(test.zone, func(t *testing.T) {
			location, err := time.LoadLocation(test.zone)
			if err != nil {
				t.Fatal(err)
			}
			_, end, err := parseShardingLikePrefix(test.pattern, location)
			if err != nil || end.UTC().Format(time.RFC3339) != test.endUTC {
				t.Fatalf("下一周期不存在时应以转换点为上界: end=%s err=%v", end, err)
			}
		})
	}
}
