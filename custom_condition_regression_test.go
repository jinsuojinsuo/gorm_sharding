package gorm_sharding_test

import (
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type customEquality struct {
	column string
	value  interface{}
}

func (condition customEquality) Build(builder clause.Builder) {
	builder.WriteQuoted(clause.Column{Name: condition.column})
	builder.WriteString(" = ")
	builder.AddVar(builder, condition.value)
}
func (condition customEquality) NegationBuild(builder clause.Builder) {
	builder.WriteQuoted(clause.Column{Name: condition.column})
	builder.WriteString(" <> ")
	builder.AddVar(builder, condition.value)
}

func TestCustomWhereBuilderParticipatesInRoutingAndProtection(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(2, 0), nil).Session(&gorm.Session{DryRun: true})
	var users []bugReproUser
	query := db.Where(customEquality{column: "created_at", value: time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)}).Find(&users)
	if query.Error != nil || !strings.Contains(query.Statement.SQL.String(), "gs_bug_repro_users_20260801") {
		t.Errorf("自定义构建器的实际时间条件必须参与历史路由: SQL=%s err=%v", query.Statement.SQL.String(), query.Error)
	}
	if err := db.Where(customEquality{column: "id", value: 1}).Delete(&bugReproUser{}).Error; err == nil {
		t.Error("自定义 WHERE 构建器不能绕过主键分表保护")
	}
}
