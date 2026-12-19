package gorm_sharding_test

import (
	"database/sql"
	"testing"
	"time"

	"gorm.io/gorm/clause"
)

func TestNamedLiveHistoricalReadAndWrite(t *testing.T) {
	db, raw, logical := openBugLiveDB(t, 2, 0)
	first := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	second := first.AddDate(0, 0, 1)
	firstTable := seedBugLiveUser(t, raw, logical, first, 1)
	secondTable := seedBugLiveUser(t, raw, logical, second, 1)
	// 嵌套 OR、重复参数和切片参数都必须参与路由，并按配置时区解析字符串。
	condition := db.Where("created_at = @at OR created_at = @at", map[string]interface{}{"at": "2026/08/01 12:00:00"}).
		Or("created_at IN @ats", sql.Named("ats", []time.Time{second}))
	var users []bugLiveUser
	if err := db.Where(condition).Find(&users).Error; err != nil || len(users) != 2 {
		t.Fatalf("命名参数应读取两张历史表: users=%+v err=%v", users, err)
	}
	for _, wrapped := range []clause.Expression{
		&clause.Eq{Column: "created_at", Value: first},
		clause.Where{Exprs: []clause.Expression{clause.Eq{Column: "created_at", Value: first}}},
	} {
		if err := db.Where(wrapped).Find(&users).Error; err != nil || len(users) != 1 {
			t.Fatalf("包装条件应读取一张历史表: users=%+v err=%v", users, err)
		}
	}
	result := db.Model(&bugLiveUser{}).Where("created_at BETWEEN @start AND @end", map[string]interface{}{
		"start": "2026/08/01 12:00:00", "end": "2026/08/02 12:00:00",
	}).Update("score", 7)
	if result.Error != nil || result.RowsAffected != 2 {
		t.Fatalf("命名范围应更新两张历史表: rows=%d err=%v", result.RowsAffected, result.Error)
	}
	if err := db.Where("id = @id", sql.Named("id", 1)).Delete(&bugLiveUser{}).Error; err == nil {
		t.Fatal("只有命名主键条件时必须拒绝删除")
	}
	model := bugLiveUser{ID: 1, CreatedAt: first}
	if err := db.Model(&model).Where("created_at = ?", "bad-time").Update("score", 9).Error; err == nil {
		t.Fatal("模型自带时间也必须拒绝非法 WHERE 时间")
	}
	for _, table := range []string{firstTable, secondTable} {
		var count int64
		if err := raw.Table(table).Where("score = ?", 7).Count(&count).Error; err != nil || count != 1 {
			t.Fatalf("更新应生效，拒绝的操作不能修改记录: table=%s count=%d err=%v", table, count, err)
		}
	}
}
