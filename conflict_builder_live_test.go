package gorm_sharding_test

import (
	"testing"
	"time"

	"gorm.io/gorm/clause"
)

func TestConflictBuilderLiveCannotMoveExistingRecord(t *testing.T) {
	db, raw, logical := openBugLiveDB(t, 2, 0)
	at := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	table := seedBugLiveUser(t, raw, logical, at, 1)
	for _, conflict := range []clause.Expression{
		customTimeConflict{at: at.AddDate(0, 0, 1)},
		clause.OnConflict{DoNothing: true, DoUpdates: clause.Set{{Column: clause.Column{Name: "created_at"}, Value: at.AddDate(0, 0, 1)}}},
	} {
		if err := db.Clauses(conflict).Create(&bugLiveUser{ID: 1, Score: 9, CreatedAt: at}).Error; err == nil {
			t.Fatal("冲突更新不能把已有记录的时间移出当前分表")
		}
	}
	if err := db.Clauses(clause.OnConflict{DoNothing: true}).Create(&bugLiveUser{ID: 1, Score: 99, CreatedAt: at}).Error; err != nil {
		t.Fatalf("正常 DoNothing 应继续允许: %v", err)
	}
	var count int64
	if err := raw.Table(table).Where("created_at = ? AND score = ?", at, 1).Count(&count).Error; err != nil || count != 1 {
		t.Fatalf("拒绝的更新和 DoNothing 均不能修改已有记录: count=%d err=%v", count, err)
	}
	if err := db.Clauses(clause.OnConflict{DoUpdates: clause.Assignments(map[string]interface{}{"score": 7})}).Create(&bugLiveUser{ID: 1, CreatedAt: at}).Error; err != nil {
		t.Fatalf("仅更新业务字段的标准冲突更新应继续允许: %v", err)
	}
	if err := raw.Table(table).Where("created_at = ? AND score = ?", at, 7).Count(&count).Error; err != nil || count != 1 {
		t.Fatalf("合法冲突更新应保留原分表时间: count=%d err=%v", count, err)
	}
}
