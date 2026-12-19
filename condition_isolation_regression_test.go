package gorm_sharding_test

import (
	"sync"
	"testing"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

func TestRoutingDoesNotMutateReusableConditions(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(2, 0), nil).Session(&gorm.Session{DryRun: true})
	condition := clause.Expr{SQL: "created_at = ?", Vars: []interface{}{"2026/08/01 12:00:00"}}
	shared := db.Where(db.Where(condition)).Session(&gorm.Session{})
	var wait sync.WaitGroup
	for index := 0; index < 8; index++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			var users []bugReproUser
			if err := shared.Find(&users).Error; err != nil {
				t.Errorf("共享条件查询失败: %v", err)
			}
		}()
	}
	wait.Wait()
	if value, ok := condition.Vars[0].(string); !ok || value != "2026/08/01 12:00:00" {
		t.Fatalf("路由归一化不能修改调用方持有的条件: value=%#v", condition.Vars[0])
	}
}
