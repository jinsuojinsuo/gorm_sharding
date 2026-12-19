package gorm_sharding_test

import (
	"testing"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

func TestTypedPrimaryKeyComparisonsRequireShardingTime(t *testing.T) {
	for _, condition := range []struct {
		name string
		expr clause.Expression
	}{
		{"显式主键范围", clause.Gt{Column: "id", Value: 1}},
		{"GORM 主键占位列", clause.Neq{Column: clause.Column{Name: clause.PrimaryKey}, Value: 1}},
	} {
		t.Run(condition.name, func(t *testing.T) {
			db := openBugReproDB(t, bugReproConfig(2, 0), nil).Session(&gorm.Session{DryRun: true})
			if result := db.Where(condition.expr).Delete(&bugReproUser{}); result.Error == nil {
				t.Fatal("typed 主键条件应与 SQL 字符串条件执行相同的分表写保护")
			}
		})
	}
}
