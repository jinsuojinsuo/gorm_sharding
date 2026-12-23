package gorm_sharding_test

import (
	"testing"
	"time"
)

func TestCustomConditionLiveKeepsBindingsAndNegation(t *testing.T) {
	db, raw, logical := openBugLiveDB(t, 2, 0)
	first := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	second := first.AddDate(0, 0, 1)
	seedBugLiveUser(t, raw, logical, first, 1)
	seedBugLiveUser(t, raw, logical, second, 2)
	var users []bugLiveUser
	if err := db.Where(customEquality{column: "created_at", value: "2026/08/01 12:00:00"}).Find(&users).Error; err != nil || len(users) != 1 || users[0].Score != 1 {
		t.Fatalf("自定义构建器的字符串时间应按配置时区绑定并读取历史记录: users=%+v err=%v", users, err)
	}
	if err := db.Where("created_at BETWEEN ? AND ?", first, second).Not(customEquality{column: "score", value: 1}).Find(&users).Error; err != nil || len(users) != 1 || users[0].Score != 2 {
		t.Fatalf("自定义构建器在 NOT 中必须保留 GORM 原生取反语义: users=%+v err=%v", users, err)
	}
	if err := db.Where(customEquality{column: "id", value: 1}).Delete(&bugLiveUser{}).Error; err == nil {
		t.Fatal("自定义主键条件缺少时间时必须拒绝删除")
	}
	for _, suffix := range []string{"20260801", "20260802"} {
		var count int64
		if err := raw.Table(logical + "_" + suffix).Count(&count).Error; err != nil || count != 1 {
			t.Fatalf("拒绝的写入不能修改任一分表: count=%d err=%v", count, err)
		}
	}
}
