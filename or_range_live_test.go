package gorm_sharding_test

import (
	"fmt"
	"testing"
	"time"
)

func TestOrRangeLiveReadsAndWritesEveryFiniteBranch(t *testing.T) {
	db, raw, logical := openBugLiveDB(t, 2, 0)
	first := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	second, fifth := first.AddDate(0, 0, 1), first.AddDate(0, 0, 4)
	for _, at := range []time.Time{first, second, fifth} {
		seedBugLiveUser(t, raw, logical, at, 1)
	}
	seedBugLiveUser(t, raw, logical, time.Now().UTC().Truncate(time.Second), 1)
	condition := "(created_at BETWEEN ? AND ? OR created_at = ?) AND score = ?"
	var users []bugLiveUser
	result := db.Where(condition, first, second, fifth, 1).Find(&users)
	if result.Error != nil || len(users) != 3 {
		t.Fatalf("完整 OR 分支应读取三张历史表: users=%+v err=%v", users, result.Error)
	}
	updated := db.Exec(fmt.Sprintf("UPDATE %s SET score = ? WHERE %s", logical, condition), 7, first, second, fifth, 1)
	if updated.Error != nil || updated.RowsAffected != 3 {
		t.Fatalf("Raw OR 应更新三条历史记录: rows=%d err=%v", updated.RowsAffected, updated.Error)
	}
	deleted := db.Where(condition, first, second, fifth, 7).Delete(&bugLiveUser{})
	if deleted.Error != nil || deleted.RowsAffected != 3 {
		t.Fatalf("ORM OR 应删除三条历史记录: rows=%d err=%v", deleted.RowsAffected, deleted.Error)
	}
	// OR 另一分支不限定时间时，不能把候选表错误缩窄为单个历史周期。
	if err := db.Where("created_at = ? OR score = ?", first, 1).Find(&users).Error; err != nil || len(users) != 1 {
		t.Fatalf("未知范围分支应保留最近表扫描，读取当前记录: users=%+v err=%v", users, err)
	}
}
