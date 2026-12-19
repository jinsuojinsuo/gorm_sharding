package gorm_sharding_test

import (
	"testing"
	"time"

	sharding "github.com/jinsuojinsuo/gorm_sharding"
)

func TestCalendarLiveRangeIncludesDayWithMissingMidnight(t *testing.T) {
	location, err := time.LoadLocation("America/Sao_Paulo")
	if err != nil {
		t.Fatal(err)
	}
	db, raw, logical := openBugLiveConfiguredDB(t, &bugLiveUser{}, sharding.ShardingConfig{
		ShardingKey: "created_at", Strategy: sharding.DayStrategy, Location: location, MaxScanTables: 2,
	})
	at := time.Date(2018, 11, 4, 2, 0, 0, 0, location)
	table := logical + "_20181104"
	if err := raw.Table(table).AutoMigrate(&bugLiveUser{}); err != nil {
		t.Fatal(err)
	}
	if err := raw.Table(table).Create(&bugLiveUser{CreatedAt: at, Score: 7}).Error; err != nil {
		t.Fatal(err)
	}
	var users []bugLiveUser
	result := db.Where("created_at BETWEEN ? AND ?", at, time.Date(2018, 11, 5, 0, 0, 0, 0, location)).Find(&users)
	if result.Error != nil || len(users) != 1 || users[0].Score != 7 {
		t.Fatalf("跨午夜范围不能漏掉夏令时开始日: users=%+v err=%v", users, result.Error)
	}
}
