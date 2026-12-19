package gorm_sharding_test

import (
	"fmt"
	"os"
	"testing"
	"time"

	mysqlDriver "github.com/go-sql-driver/mysql"
	sharding "github.com/jinsuojinsuo/gorm_sharding"
	"gorm.io/gorm/clause"
)

func TestLikeLiveConnectionTimezoneAndRepeatedHour(t *testing.T) {
	for _, test := range []struct {
		zone         string
		strategy     sharding.ShardingStrategy
		suffixLayout string
		pattern      string
		times        []time.Time
	}{
		{"Asia/Shanghai", sharding.DayStrategy, "20060102", "2026-08-02%", []time.Time{time.Date(2026, 8, 1, 20, 0, 0, 0, time.UTC)}},
		{"Europe/Berlin", sharding.HourStrategy, "2006010215", "2024-10-27 02%", []time.Time{
			time.Date(2024, 10, 27, 0, 30, 0, 0, time.UTC), time.Date(2024, 10, 27, 1, 30, 0, 0, time.UTC),
		}},
	} {
		t.Run(test.zone, func(t *testing.T) {
			dsn := os.Getenv("GORM_SHARDING_TEST_DSN")
			if dsn == "" {
				t.Skip("需要设置真实 MySQL 测试 DSN")
			}
			config, err := mysqlDriver.ParseDSN(dsn)
			if err != nil {
				t.Fatal(err)
			}
			config.Loc, err = time.LoadLocation(test.zone)
			if err != nil {
				t.Fatal(err)
			}
			// 连接时间文本使用本地时区，物理表仍按 UTC 路由。
			t.Setenv("GORM_SHARDING_TEST_DSN", config.FormatDSN())
			db, raw, logical := openBugLiveConfiguredDB(t, &bugLiveUser{}, sharding.ShardingConfig{
				ShardingKey: "created_at", Strategy: test.strategy, Location: time.UTC, MaxScanTables: 2,
			})
			for _, at := range test.times {
				table := logical + "_" + at.Format(test.suffixLayout)
				if err := raw.Table(table).AutoMigrate(&bugLiveUser{}); err != nil {
					t.Fatal(err)
				}
				if err := raw.Table(table).Create(&bugLiveUser{CreatedAt: at, Score: 7}).Error; err != nil {
					t.Fatal(err)
				}
				var count int64
				if err := raw.Table(table).Where("created_at LIKE ?", test.pattern).Count(&count).Error; err != nil || count != 1 {
					t.Fatalf("原生 SQL 前缀应匹配当前记录: count=%d err=%v", count, err)
				}
			}
			var users []bugLiveUser
			if err := db.Where("created_at LIKE ?", test.pattern).Find(&users).Error; err != nil || len(users) != len(test.times) {
				t.Fatalf("SQL 前缀应覆盖全部实际时间段: users=%+v err=%v", users, err)
			}
			if err := db.Where(clause.Like{Column: "created_at", Value: test.pattern}).Find(&users).Error; err != nil || len(users) != len(test.times) {
				t.Fatalf("类型化前缀应与 SQL 前缀一致: users=%+v err=%v", users, err)
			}
			updated := db.Exec(fmt.Sprintf("UPDATE %s SET score = ? WHERE created_at LIKE ?", logical), 9, test.pattern)
			if updated.Error != nil || updated.RowsAffected != int64(len(test.times)) {
				t.Fatalf("Raw 前缀更新应覆盖全部匹配记录: rows=%d err=%v", updated.RowsAffected, updated.Error)
			}
		})
	}
}
