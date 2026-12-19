package gorm_sharding_test

import (
	"testing"
	"time"
)

func TestAliasLiveMultiShardWritesKeepQuotedAlias(t *testing.T) {
	db, raw, logical := openBugLiveDB(t, 2, 0)
	first := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	times := []time.Time{first, first.AddDate(0, 0, 1)}
	for _, at := range times {
		seedBugLiveUser(t, raw, logical, at, 1)
	}
	// 点号是别名本身的一部分，拆表后不能被当成数据库名分隔符。
	updated := db.Table(logical+" AS `u.name`").Model(&bugLiveUser{}).
		Where("`u.name`.created_at IN ?", times).Update("score", 7)
	if updated.Error != nil || updated.RowsAffected != 2 {
		t.Fatalf("跨表更新必须保留完整别名: rows=%d err=%v", updated.RowsAffected, updated.Error)
	}
	deleted := db.Table(logical+" AS `u.name`").Where("`u.name`.created_at IN ? AND score = ?", times, 7).Delete(&bugLiveUser{})
	if deleted.Error != nil || deleted.RowsAffected != 2 {
		t.Fatalf("跨表删除必须保留完整别名: rows=%d err=%v", deleted.RowsAffected, deleted.Error)
	}
	for _, at := range times {
		var count int64
		if err := raw.Table(logical + "_" + at.Format("20060102")).Count(&count).Error; err != nil || count != 0 {
			t.Fatalf("两张分表都应删除成功: count=%d err=%v", count, err)
		}
	}
}
