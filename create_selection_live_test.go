package gorm_sharding_test

import (
	"testing"
	"time"

	sharding "github.com/jinsuojinsuo/gorm_sharding"
)

type selCreateUser struct {
	ID      uint64
	Score   int
	EventAt time.Time
}

func TestCreateSelectionLiveRetainsEverySelectedField(t *testing.T) {
	db, raw, logical := openBugLiveConfiguredDB(t, &selCreateUser{}, sharding.ShardingConfig{
		ShardingKey: "event_at", Strategy: sharding.DayStrategy, Location: time.UTC,
		MaxScanTables: 2, AutoCreateTable: true,
	})
	at := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	user := selCreateUser{Score: 7, EventAt: at}
	if err := db.Select(logical + ".*").Create(&user).Error; err != nil {
		t.Fatalf("限定通配符创建失败: %v", err)
	}
	var stored selCreateUser
	if err := raw.Table(logical + "_20260801").First(&stored).Error; err != nil || stored.Score != 7 || !stored.EventAt.Equal(at) {
		t.Fatalf("路由后不能丢掉用户选择的业务字段和自定义时间字段: user=%+v err=%v", stored, err)
	}
}
