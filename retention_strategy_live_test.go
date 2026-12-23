package gorm_sharding_test

import (
	"strings"
	"testing"
	"time"

	sharding "github.com/jinsuojinsuo/gorm_sharding"
)

func TestRetentionLiveInvalidStrategyPreservesCommittedRow(t *testing.T) {
	db, raw, logical := openBugLiveConfiguredDB(t, &bugLiveUser{}, sharding.ShardingConfig{
		ShardingKey: "created_at", Strategy: forwardRetentionStrategy{}, Location: time.UTC,
		MaxScanTables: 1, MaxRetainTables: 2, AutoCreateTable: true,
	})
	at := time.Now().UTC().Truncate(time.Second)
	result := db.Create(&bugLiveUser{Score: 7, CreatedAt: at})
	if result.Error == nil || !strings.Contains(result.Error.Error(), "write committed but cleanup expired shards failed") {
		t.Fatalf("非法清理策略应明确报告写入已提交、清理失败: rows=%d err=%v", result.RowsAffected, result.Error)
	}
	var count int64
	if err := raw.Table(logical+"_"+at.Format("20060102")).Where("score = ?", 7).Count(&count).Error; err != nil || count != 1 {
		t.Fatalf("清理被拒绝后刚写入的记录必须仍然存在: count=%d err=%v", count, err)
	}
}
