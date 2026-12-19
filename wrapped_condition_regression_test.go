package gorm_sharding_test

import (
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

func TestWrappedConditionsKeepRoutingAndWriteProtection(t *testing.T) {
	at := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	for _, test := range []struct {
		name             string
		timeCondition    clause.Expression
		primaryCondition clause.Expression
	}{
		{"指针表达式", &clause.Eq{Column: "created_at", Value: at}, &clause.Eq{Column: "id", Value: 1}},
		{"WHERE 包装", clause.Where{Exprs: []clause.Expression{clause.Eq{Column: "created_at", Value: at}}}, clause.Where{Exprs: []clause.Expression{clause.Eq{Column: "id", Value: 1}}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			db := openBugReproDB(t, bugReproConfig(2, 0), nil).Session(&gorm.Session{DryRun: true})
			var users []bugReproUser
			result := db.Where(test.timeCondition).Find(&users)
			if result.Error != nil || !strings.Contains(result.Statement.SQL.String(), "gs_bug_repro_users_20260801") {
				t.Errorf("有效的 GORM 包装条件也必须命中历史分表: SQL=%s err=%v", result.Statement.SQL.String(), result.Error)
			}
			if err := db.Where(test.primaryCondition).Delete(&bugReproUser{}).Error; err == nil {
				t.Error("表达式包装不能绕过主键写保护")
			}
		})
	}
}
