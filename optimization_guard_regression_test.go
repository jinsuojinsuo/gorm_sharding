package gorm_sharding

import (
	"strings"
	"testing"
	"time"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
	"vitess.io/vitess/go/vt/sqlparser"
)

type optimizationGuardRecord struct {
	ID        uint64 `gorm:"primaryKey"`
	Score     int
	CreatedAt time.Time
}

func (optimizationGuardRecord) TableName() string { return "optimization_guard" }

// optimizationDryDB 仅构建真实 GORM SQL，不连接数据库，也不执行已有测试代码。
func optimizationDryDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(mysql.New(mysql.Config{
		DSN: "gorm:gorm@tcp(127.0.0.1:1)/gorm?parseTime=true&loc=UTC", SkipInitializeWithVersion: true,
	}), &gorm.Config{DryRun: true, DisableAutomaticPing: true, SkipDefaultTransaction: true, Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pool.Close() })
	plugin := New()
	if err := plugin.Register(ShardingConfig{
		TablePrefix: "optimization_guard", ShardingKey: "created_at", Strategy: DayStrategy,
		Location: time.UTC, MaxScanTables: 2,
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Use(plugin); err != nil {
		t.Fatal(err)
	}
	return db
}

func TestOptimizationQualifiedWildcardCannotUpdateShardingTime(t *testing.T) {
	db := optimizationDryDB(t)
	at := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	result := db.Model(&optimizationGuardRecord{}).Where("created_at = ?", at).
		Select("optimization_guard.*").Updates(optimizationGuardRecord{Score: 9, CreatedAt: at.AddDate(0, 0, 1)})
	if result.Error == nil || !strings.Contains(result.Error.Error(), "updating sharding key") {
		t.Fatalf("限定通配符不能把记录留在旧分表却修改分表时间：err=%v SQL=%s", result.Error, result.Statement.SQL.String())
	}
}

func TestOptimizationWildcardAllowsMapWithoutShardingTime(t *testing.T) {
	db := optimizationDryDB(t)
	at := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	result := db.Model(&optimizationGuardRecord{}).Where("created_at = ?", at).
		Select("*").Updates(map[string]interface{}{"score": 9})
	if result.Error != nil {
		t.Fatalf("通配符选择不应阻止仅修改业务字段的 map 更新：%v", result.Error)
	}
	if !strings.Contains(result.Statement.SQL.String(), "`score`=?") || strings.Contains(result.Statement.SQL.String(), "`created_at`=?") {
		t.Fatalf("实际赋值必须只包含 score：%s", result.Statement.SQL.String())
	}
}

func TestOptimizationForeignOmitCannotDisableTimeProtection(t *testing.T) {
	db := optimizationDryDB(t)
	at := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	result := db.Model(&optimizationGuardRecord{}).Where("created_at = ?", at).
		Omit("other_table.created_at").Updates(optimizationGuardRecord{Score: 9, CreatedAt: at.AddDate(0, 0, 1)})
	if result.Error == nil || !strings.Contains(result.Error.Error(), "updating sharding key") {
		t.Fatalf("其他表的 Omit 不能关闭本表分表时间保护：err=%v SQL=%s", result.Error, result.Statement.SQL.String())
	}
}

func TestOptimizationClauseJoinAcrossShardsReturnsError(t *testing.T) {
	defer func() {
		if value := recover(); value != nil {
			t.Fatalf("不支持的跨表 JOIN 应返回错误，不能使业务进程 panic：%v", value)
		}
	}()
	db := optimizationDryDB(t)
	at := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	var records []optimizationGuardRecord
	result := db.Clauses(clause.From{Joins: []clause.Join{{
		Type: clause.InnerJoin, Table: clause.Table{Name: "optimization_lookup"},
		ON: clause.Where{Exprs: []clause.Expression{clause.Expr{SQL: "optimization_lookup.id = optimization_guard.id"}}},
	}}}).Where("optimization_guard.created_at IN ?", []time.Time{at, at.AddDate(0, 0, 1)}).Find(&records)
	if result.Error == nil {
		t.Fatalf("跨分表 JOIN 必须明确拒绝，不能丢失关联条件：%s", result.Statement.SQL.String())
	}
}

func TestOptimizationWindowPaginationKeepsCompleteInput(t *testing.T) {
	db := optimizationDryDB(t)
	at := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	var records []optimizationGuardRecord
	result := db.Select("id, ROW_NUMBER() OVER (ORDER BY id) AS row_position").
		Where("created_at IN ?", []time.Time{at, at.AddDate(0, 0, 1)}).Order("score DESC").Limit(1).Find(&records)
	if result.Error != nil {
		t.Fatal(result.Error)
	}
	statement, err := sqlparser.NewTestParser().Parse(result.Statement.SQL.String())
	if err != nil {
		t.Fatal(err)
	}
	outer := statement.(*sqlparser.Select)
	if outer.Limit == nil {
		t.Fatal("窗口函数查询必须保留外层分页")
	}
	// 行号依赖完整输入；提前按 score 截取每张表会改变按 id 计算的全局行号。
	_ = sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
		if inner, ok := node.(*sqlparser.Select); ok && inner != outer && inner.Limit != nil {
			t.Errorf("窗口计算前不能截断分表输入：%s", sqlparser.String(inner))
		}
		return true, nil
	}, statement)
}
