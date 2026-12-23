package gorm_sharding_test

import (
	"testing"
	"time"
)

func TestDDLTableOptionsLivePreserveOperationScope(t *testing.T) {
	db, raw, logical := openBugLiveDB(t, 2, 0)
	first := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	if err := db.Set("gorm:table_options", "COMMENT='operation_scope'").Create(&bugLiveUser{Score: 1, CreatedAt: first}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&bugLiveUser{Score: 2, CreatedAt: first.AddDate(0, 0, 1)}).Error; err != nil {
		t.Fatal(err)
	}
	for _, expected := range []struct{ suffix, comment string }{{"20260801", "operation_scope"}, {"20260802", ""}} {
		var comment string
		if err := raw.Raw("SELECT TABLE_COMMENT FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?", logical+"_"+expected.suffix).Scan(&comment).Error; err != nil || comment != expected.comment {
			t.Errorf("自动建表应继承当次选项且不泄漏到后续操作: suffix=%s comment=%q want=%q err=%v", expected.suffix, comment, expected.comment, err)
		}
	}
}
