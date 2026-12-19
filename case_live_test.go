package gorm_sharding_test

import (
	"fmt"
	"testing"
	"time"

	"gorm.io/gorm/clause"
)

func TestCaseLiveColumnNamesAndWriteProtection(t *testing.T) {
	db, raw, logical := openBugLiveDB(t, 2, 0)
	at := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	table := seedBugLiveUser(t, raw, logical, at, 1)
	var users []bugLiveUser
	if err := db.Where("CREATED_AT = ?", at).Find(&users).Error; err != nil || len(users) != 1 {
		t.Fatalf("大写列名应读取到历史分表: users=%+v err=%v", users, err)
	}
	if err := db.Raw(fmt.Sprintf("SELECT * FROM %s WHERE CREATED_AT = ?", logical), at).Scan(&users).Error; err != nil || len(users) != 1 {
		t.Fatalf("Raw 大写列名应读取到历史分表: users=%+v err=%v", users, err)
	}
	model := bugLiveUser{}
	if err := db.Model(&model).Where("CREATED_AT = ?", at).Update("CREATED_AT", at.AddDate(0, 0, 1)).Error; err == nil {
		t.Fatal("ORM 大写赋值不能绕过保护")
	}
	if err := db.Exec(fmt.Sprintf("UPDATE %s SET CREATED_AT = ? WHERE CREATED_AT = ?", logical), at.AddDate(0, 0, 1), at).Error; err == nil {
		t.Fatal("Raw 大写赋值不能绕过保护")
	}
	if err := db.Clauses(clause.OnConflict{DoUpdates: clause.Set{{Column: clause.Column{Name: "CREATED_AT"}, Value: at.AddDate(0, 0, 1)}}}).
		Create(&bugLiveUser{ID: 1, CreatedAt: at}).Error; err == nil {
		t.Fatal("冲突更新不能绕过保护")
	}
	if err := db.Where("ID = ?", 1).Delete(&bugLiveUser{}).Error; err == nil {
		t.Fatal("大写主键条件不能绕过保护")
	}
	var count int64
	if err := raw.Table(table).Where("id = ? AND created_at = ? AND score = ?", 1, at, 1).Count(&count).Error; err != nil || count != 1 {
		t.Fatalf("被拒绝的操作不能修改或删除记录: count=%d err=%v", count, err)
	}
}
