package gorm_sharding_test

import (
	"testing"
	"time"
)

func TestOrderLiveSelectedAliasAndPosition(t *testing.T) {
	db, raw, logical := openBugLiveDB(t, 2, 0)
	first := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	firstTable := seedBugLiveUser(t, raw, logical, first, 1)
	seedBugLiveUser(t, raw, logical, first.AddDate(0, 0, 1), 2)
	if err := raw.Table(firstTable).Create(&bugLiveUser{Score: 9, CreatedAt: first}).Error; err != nil {
		t.Fatal(err)
	}
	for _, order := range []string{"rank_value", "1"} {
		t.Run(order, func(t *testing.T) {
			var results []struct{ RankValue int }
			result := db.Model(&bugLiveUser{}).Select("-score AS rank_value").
				Where("created_at BETWEEN ? AND ?", first, first.AddDate(0, 0, 1)).
				Order(order).Limit(1).Scan(&results)
			// 全局最小的 -score 是 -9，与 ID 顺序无关。
			if result.Error != nil || len(results) != 1 || results[0].RankValue != -9 {
				t.Fatalf("投影排序应返回 -9: results=%+v err=%v", results, result.Error)
			}
		})
	}
	t.Run("限定通配列", func(t *testing.T) {
		var users []bugLiveUser
		result := db.Select(logical+".*").Where("created_at BETWEEN ? AND ?", first, first.AddDate(0, 0, 1)).Find(&users)
		if result.Error != nil || len(users) != 3 {
			t.Fatalf("限定通配列应返回全部三条记录: users=%+v err=%v", users, result.Error)
		}
	})
}
