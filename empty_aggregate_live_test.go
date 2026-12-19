package gorm_sharding_test

import (
	"testing"
	"time"
)

func TestEmptyAggregateLiveKeepsSQLSemantics(t *testing.T) {
	db, raw, logical := openBugLiveDB(t, 2, 0)
	at := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	seedBugLiveUser(t, raw, logical, at, 1)
	for _, condition := range []struct {
		name string
		sql  string
		args []interface{}
	}{
		{"矛盾范围", "created_at BETWEEN ? AND ?", []interface{}{at.AddDate(0, 0, 1), at}},
		{"缺失单表", "created_at = ?", []interface{}{at.AddDate(0, 0, 2)}},
		{"缺失多表", "created_at BETWEEN ? AND ?", []interface{}{at.AddDate(0, 0, 2), at.AddDate(0, 0, 3)}},
	} {
		t.Run(condition.name, func(t *testing.T) {
			var stats []struct {
				Total    int64
				ScoreSum int64
			}
			result := db.Model(&bugLiveUser{}).Select("COUNT(*) AS total, COALESCE(SUM(score), 0) AS score_sum").
				Where(condition.sql, condition.args...).Find(&stats)
			if result.Error != nil || len(stats) != 1 || stats[0].Total != 0 || stats[0].ScoreSum != 0 {
				t.Fatalf("无原始行的无分组聚合仍应返回一行零值: stats=%+v err=%v", stats, result.Error)
			}
		})
	}
}
