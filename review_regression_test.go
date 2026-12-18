package gorm_sharding_test

import (
	"database/sql/driver"
	"fmt"
	"strings"
	"testing"
	"time"

	mysqlDriver "github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"vitess.io/vitess/go/vt/sqlparser"
)

// 链式 Or 必须保留两个可命中的分表，而不能把两个不同时间当成交集。
func TestReviewChainedOrKeepsBothShards(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(3, 0), nil).Session(&gorm.Session{DryRun: true})
	first := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	second := first.AddDate(0, 0, 1)
	var users []bugReproUser
	result := db.Where("created_at = ?", first).Or("created_at = ?", second).Find(&users)
	if result.Error != nil {
		t.Fatalf("构建链式 OR 查询失败: %v", result.Error)
	}
	for _, table := range []string{"gs_bug_repro_users_20260801", "gs_bug_repro_users_20260802"} {
		if !strings.Contains(result.Statement.SQL.String(), table) {
			t.Errorf("OR 条件漏掉 %s，实际 SQL: %s", table, result.Statement.SQL.String())
		}
	}
}

// 每张分表必须从同一份未污染的 SQL 模板改写，不能继承上一张表的列限定名。
func TestReviewRawWriteDoesNotMutateOtherShardSQL(t *testing.T) {
	writes := 0
	backend := &bugReproBackend{}
	backend.exec = func(query string, _ []driver.NamedValue) (driver.Result, error) {
		writes++
		parsed, err := sqlparser.NewTestParser().Parse(query)
		if err != nil {
			t.Fatalf("解析分表写入 SQL 失败: %v", err)
		}
		update := parsed.(*sqlparser.Update)
		target := update.TableExprs[0].(*sqlparser.AliasedTableExpr).Expr.(sqlparser.TableName).Name.String()
		_ = sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
			if column, ok := node.(*sqlparser.ColName); ok {
				qualifier := column.Qualifier.Name.String()
				if qualifier != "" && qualifier != target {
					t.Errorf("当前目标 %s 却引用另一张表 %s，SQL: %s", target, qualifier, query)
				}
			}
			return true, nil
		}, update)
		return bugReproResult(1), nil
	}
	db := openBugReproDB(t, bugReproConfig(3, 0), backend)
	first := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	result := db.Exec("UPDATE gs_bug_repro_users SET gs_bug_repro_users.score = gs_bug_repro_users.score + 1 WHERE gs_bug_repro_users.created_at BETWEEN ? AND ?", first, first.AddDate(0, 0, 1))
	if result.Error != nil || writes != 2 || result.RowsAffected != 2 {
		t.Fatalf("应成功更新两张分表: writes=%d rows=%d err=%v", writes, result.RowsAffected, result.Error)
	}
}

type ReviewEmbeddedTimes struct{ CreatedAt time.Time }
type reviewEmbeddedUser struct {
	ID uint64
	*ReviewEmbeddedTimes
}

func (reviewEmbeddedUser) TableName() string { return "gs_bug_repro_users" }

// 嵌入指针尚未初始化时，应像 GORM 一样分配字段并填充创建时间。
func TestReviewCreateInitializesEmbeddedShardingTime(t *testing.T) {
	defer func() {
		if recovered := recover(); recovered != nil {
			t.Errorf("嵌入分表字段为空时不应 panic: %v", recovered)
		}
	}()
	at := time.Date(2026, 8, 4, 12, 0, 0, 0, time.UTC)
	db := openBugReproDB(t, bugReproConfig(3, 0), nil).
		Session(&gorm.Session{DryRun: true, NowFunc: func() time.Time { return at }})
	user := reviewEmbeddedUser{}
	result := db.Create(&user)
	if result.Error != nil {
		t.Fatalf("创建嵌入模型失败: %v", result.Error)
	}
	if user.ReviewEmbeddedTimes == nil || !user.CreatedAt.Equal(at) {
		t.Fatalf("应初始化嵌入字段并填充创建时间，实际 %+v", user)
	}
	if !strings.Contains(result.Statement.SQL.String(), "gs_bug_repro_users_20260804") {
		t.Fatalf("应写入创建时间所属分表，实际 SQL: %s", result.Statement.SQL.String())
	}
}

type reviewHookUser struct {
	ID           uint64
	Score        int
	CreatedAt    time.Time
	UpdateBefore int `gorm:"-"`
	UpdateAfter  int `gorm:"-"`
	DeleteBefore int `gorm:"-"`
	DeleteAfter  int `gorm:"-"`
}

func (reviewHookUser) TableName() string              { return "gs_bug_repro_users" }
func (u *reviewHookUser) BeforeUpdate(*gorm.DB) error { u.UpdateBefore++; return nil }
func (u *reviewHookUser) AfterUpdate(*gorm.DB) error  { u.UpdateAfter++; return nil }
func (u *reviewHookUser) BeforeDelete(*gorm.DB) error { u.DeleteBefore++; return nil }
func (u *reviewHookUser) AfterDelete(*gorm.DB) error  { u.DeleteAfter++; return nil }

// 业务发起一次批量操作，不能因为内部拆分而重复执行业务 Hook。
func TestReviewCrossShardWriteRunsHooksOnce(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(3, 0), nil).Session(&gorm.Session{DryRun: true})
	first := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	second := first.AddDate(0, 0, 1)
	user := reviewHookUser{}
	updated := db.Model(&user).Where("created_at IN ?", []time.Time{first, second}).Update("score", 7)
	if updated.Error != nil {
		t.Fatalf("跨表更新失败: %v", updated.Error)
	}
	if user.UpdateBefore != 1 || user.UpdateAfter != 1 {
		t.Errorf("一次更新应各调用一次 Hook，实际 before=%d after=%d", user.UpdateBefore, user.UpdateAfter)
	}
	deleted := db.Where("created_at IN ?", []time.Time{first, second}).Delete(&user)
	if deleted.Error != nil {
		t.Fatalf("跨表删除失败: %v", deleted.Error)
	}
	if user.DeleteBefore != 1 || user.DeleteAfter != 1 {
		t.Errorf("一次删除应各调用一次 Hook，实际 before=%d after=%d", user.DeleteBefore, user.DeleteAfter)
	}
}

// Raw 主表换成物理表后，投影和条件中的限定列必须仍能引用该物理表。
func TestReviewRawQualifiedColumnsFollowPhysicalTable(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(3, 0), nil).Session(&gorm.Session{DryRun: true})
	at := time.Date(2026, 8, 4, 12, 0, 0, 0, time.UTC)
	var users []bugReproUser
	result := db.Raw("SELECT gs_bug_repro_users.id FROM gs_bug_repro_users WHERE gs_bug_repro_users.created_at = ?", at).Find(&users)
	if result.Error != nil {
		t.Fatalf("构建 Raw 查询失败: %v", result.Error)
	}
	statement, err := sqlparser.NewTestParser().Parse(result.Statement.SQL.String())
	if err != nil {
		t.Fatalf("解析 Raw 查询失败: %v", err)
	}
	selectStmt := statement.(*sqlparser.Select)
	source := selectStmt.From[0].(*sqlparser.AliasedTableExpr)
	name := source.As.String()
	if name == "" {
		name = source.Expr.(sqlparser.TableName).Name.String()
	}
	_ = sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
		if column, ok := node.(*sqlparser.ColName); ok {
			qualifier := column.Qualifier.Name.String()
			if qualifier != "" && qualifier != name {
				t.Errorf("列 %s.%s 无法引用 FROM 中的 %s", qualifier, column.Name.String(), name)
			}
		}
		return true, nil
	}, selectStmt)
}

// 聚合先处理完整行集，外层 LIMIT 不能变成每张表先截一行。
func TestReviewAggregateLimitKeepsCompleteInput(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(3, 0), nil).Session(&gorm.Session{DryRun: true})
	first := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	var result []struct{ Scores string }
	query := db.Model(&bugReproUser{}).Select("GROUP_CONCAT(score ORDER BY score) AS scores").
		Where("created_at IN ?", []time.Time{first, first.AddDate(0, 0, 1)}).Limit(1).Find(&result)
	if query.Error != nil {
		t.Fatalf("构建聚合查询失败: %v", query.Error)
	}
	if count := strings.Count(strings.ToLower(query.Statement.SQL.String()), "limit"); count != 1 {
		t.Fatalf("聚合只应保留外层 LIMIT，实际 SQL: %s", query.Statement.SQL.String())
	}
}

func TestReviewRawRejectsLogicalShardInSubquery(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(3, 0), nil).Session(&gorm.Session{DryRun: true})
	var users []bugReproUser
	query := db.Raw("SELECT * FROM gs_bug_repro_users WHERE created_at = ? AND EXISTS (SELECT 1 FROM gs_bug_repro_users)", time.Now().UTC()).Find(&users)
	if query.Error == nil {
		t.Fatalf("子查询引用逻辑分表时必须明确拒绝，不能留下未改写的表名: %s", query.Statement.SQL.String())
	}
}

func TestReviewRawAllowsOrdinarySubqueryTimeColumn(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(3, 0), nil).Session(&gorm.Session{DryRun: true})
	var users []bugReproUser
	at := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	query := db.Raw("SELECT * FROM gs_bug_repro_users WHERE created_at = ? AND EXISTS (SELECT 1 FROM ordinary_records AS o WHERE o.created_at > ?)", at, "2000-01-01").Find(&users)
	if query.Error != nil {
		t.Fatalf("普通表的 created_at 不是当前模型的分表字段，应允许该子查询: %v", query.Error)
	}
}

func TestReviewBulkPredicateDoesNotTreatSubqueryIDAsPrimaryKey(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(3, 0), nil).Session(&gorm.Session{DryRun: true})
	query := db.Model(&bugReproUser{}).Where("EXISTS (SELECT 1 FROM ordinary_records AS o WHERE o.id = ?)", 7).Update("score", 8)
	if query.Error != nil {
		t.Fatalf("普通子查询的 id 不能触发当前模型的主键保护: %v", query.Error)
	}
}

func TestReviewRawContradictoryRangeReturnsZeroRows(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(3, 0), nil)
	start := time.Date(2026, 8, 2, 12, 0, 0, 0, time.UTC)
	query := db.Exec("UPDATE gs_bug_repro_users SET score = 7 WHERE created_at >= ? AND created_at < ?", start, start.AddDate(0, 0, -1))
	if query.Error != nil || query.RowsAffected != 0 {
		t.Fatalf("矛盾范围应跳过写入并成功返回零行: rows=%d err=%v", query.RowsAffected, query.Error)
	}
}

func TestReviewRawSingleMissingShardReturnsZeroRows(t *testing.T) {
	backend := &bugReproBackend{}
	backend.exec = func(string, []driver.NamedValue) (driver.Result, error) {
		return nil, &mysqlDriver.MySQLError{Number: 1146, Message: "requested shard doesn't exist"}
	}
	backend.query = func(string, []driver.NamedValue) (driver.Rows, error) {
		return bugReproRowsOf([]string{"count"}, []driver.Value{int64(0)}), nil
	}
	db := openBugReproDB(t, bugReproConfig(3, 0), backend)
	result := db.Exec("UPDATE gs_bug_repro_users SET score = 7 WHERE created_at = ?", time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC))
	if result.Error != nil || result.RowsAffected != 0 {
		t.Fatalf("缺失的单分表也应按空表处理: rows=%d err=%v", result.RowsAffected, result.Error)
	}
}

func TestReviewNewShardFromAnotherConnectionBecomesVisible(t *testing.T) {
	created := false
	at := time.Now().UTC()
	backend := &bugReproBackend{}
	backend.query = func(query string, args []driver.NamedValue) (driver.Rows, error) {
		if strings.Contains(strings.ToLower(query), "information_schema.tables") {
			data := [][]driver.Value{{args[1].Value}}
			if created {
				data = append(data, []driver.Value{args[0].Value})
			}
			return bugReproRowsOf([]string{"TABLE_NAME"}, data...), nil
		}
		data := [][]driver.Value{{int64(1), int64(1), at.AddDate(0, 0, -1)}}
		if created && strings.Contains(strings.ToLower(query), "union all") {
			data = append(data, []driver.Value{int64(2), int64(2), at})
		}
		return bugReproRowsOf([]string{"id", "score", "created_at"}, data...), nil
	}
	db := openBugReproDB(t, bugReproConfig(2, 0), backend)
	var users []bugReproUser
	if err := db.Find(&users).Error; err != nil || len(users) != 1 {
		t.Fatalf("首次读取应只有旧分表记录: users=%+v err=%v", users, err)
	}
	// 模拟另一连接已提交新分表与记录；当前插件没有收到本地建表通知。
	created = true
	if err := db.Find(&users).Error; err != nil || len(users) != 2 {
		t.Fatalf("新分表提交后不能继续只读旧缓存: users=%+v err=%v", users, err)
	}
}

type reviewTimestampUser struct {
	ID        uint64
	Score     int
	CreatedAt time.Time
	UpdatedAt time.Time
}

func (reviewTimestampUser) TableName() string { return "gs_bug_repro_users" }

func TestReviewSplitUpdatesPreserveAutomaticTimestamp(t *testing.T) {
	first := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	now := time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)
	for _, grouped := range []bool{false, true} {
		t.Run(fmt.Sprintf("实体分组=%t", grouped), func(t *testing.T) {
			writes := 0
			backend := &bugReproBackend{}
			backend.exec = func(query string, args []driver.NamedValue) (driver.Result, error) {
				writes++
				if !strings.Contains(query, "updated_at") {
					t.Errorf("拆表后不能丢失自动更新时间: %s", query)
				}
				found := false
				for _, arg := range args {
					if at, ok := arg.Value.(time.Time); ok && at.Equal(now) {
						found = true
					}
				}
				if !found {
					t.Errorf("更新应绑定本次操作的自动时间 %s", now)
				}
				return bugReproResult(1), nil
			}
			db := openBugReproDB(t, bugReproConfig(2, 0), backend).Session(&gorm.Session{NowFunc: func() time.Time { return now }})
			var model interface{} = &reviewTimestampUser{}
			if grouped {
				model = &[]reviewTimestampUser{{ID: 1, CreatedAt: first}, {ID: 2, CreatedAt: first.AddDate(0, 0, 1)}}
			}
			result := db.Model(model).Where("created_at IN ?", []time.Time{first, first.AddDate(0, 0, 1)}).Update("score", 7)
			if result.Error != nil || writes != 2 {
				t.Fatalf("两张分表都应更新: writes=%d err=%v", writes, result.Error)
			}
		})
	}
}

func TestReviewRejectsImplicitAutoUpdateOfShardingKey(t *testing.T) {
	cfg := bugReproConfig(2, 0)
	cfg.ShardingKey = "updated_at"
	db := openBugReproDB(t, cfg, nil).Session(&gorm.Session{DryRun: true})
	model := reviewTimestampUser{ID: 1, UpdatedAt: time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)}
	result := db.Model(&model).Select("score").Update("score", 7)
	if result.Error == nil {
		t.Fatalf("GORM 自动修改分表时间也必须被拒绝，实际 SQL: %s", result.Statement.SQL.String())
	}
}

type reviewReadonlyUser struct {
	ID        uint64
	Score     int
	CreatedAt time.Time `gorm:"<-:create"`
}

func (reviewReadonlyUser) TableName() string { return "gs_bug_repro_users" }

func TestReviewReadonlyShardingFieldDoesNotBlockOtherUpdates(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(2, 0), nil).Session(&gorm.Session{DryRun: true})
	model := reviewReadonlyUser{ID: 1, Score: 7, CreatedAt: time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)}
	result := db.Model(&model).Select("*").Updates(&model)
	if result.Error != nil {
		t.Fatalf("只读分表时间不会进入 SET，不应阻止其他字段更新: %v", result.Error)
	}
}

func TestReviewExplicitSetCannotChangeShardingKey(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(2, 0), nil).Session(&gorm.Session{DryRun: true})
	at := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	result := db.Model(&bugReproUser{}).Clauses(clause.Set{{Column: clause.Column{Name: "created_at"}, Value: at.AddDate(0, 0, 1)}}).
		Where("created_at = ?", at).Update("score", 7)
	if result.Error == nil {
		t.Fatalf("显式 SET 也不能绕过分表字段保护: %s", result.Statement.SQL.String())
	}
}

type reviewCompositeUser struct {
	TenantNo  uint64 `gorm:"primaryKey;autoIncrement:false"`
	RecordNo  uint64 `gorm:"primaryKey;autoIncrement:false"`
	Score     int
	CreatedAt time.Time
}

func (reviewCompositeUser) TableName() string { return "gs_bug_repro_users" }

func TestReviewCompositePrimaryKeyRequiresShardingTime(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(2, 0), nil).Session(&gorm.Session{DryRun: true})
	model := reviewCompositeUser{TenantNo: 1, RecordNo: 2}
	if err := db.Model(&model).Update("score", 7).Error; err == nil {
		t.Error("复合主键在不同分表也可能重复，不能缺少分表时间")
	}
	if err := db.Model(&reviewCompositeUser{}).Where("tenant_no = ? AND record_no = ?", 1, 2).Delete(&reviewCompositeUser{}).Error; err == nil {
		t.Error("WHERE 中的复合主键同样需要分表时间")
	}
}

func TestReviewExplicitTableIsNotOverriddenByModel(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(2, 0), nil).Session(&gorm.Session{DryRun: true})
	var users []bugReproUser
	query := db.Table("gs_archive_users").Where("created_at = ?", time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)).Find(&users)
	if query.Error != nil {
		t.Fatalf("显式指定另一张表时不能被模型分表配置覆盖: SQL=%s err=%v", query.Statement.SQL.String(), query.Error)
	}
	parsed, err := sqlparser.NewTestParser().Parse(query.Statement.SQL.String())
	if err != nil {
		t.Fatal(err)
	}
	source := parsed.(*sqlparser.Select).From[0].(*sqlparser.AliasedTableExpr).Expr.(sqlparser.TableName).Name.String()
	if source != "gs_archive_users" {
		t.Fatalf("实际 FROM 必须是用户指定的表，不能只保留同名别名: %s", query.Statement.SQL.String())
	}
}

func TestReviewQuotedAliasSurvivesRouting(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(2, 0), nil).Session(&gorm.Session{DryRun: true})
	var users []bugReproUser
	for _, alias := range []string{"u", "u.name"} {
		query := db.Table("gs_bug_repro_users AS `"+alias+"`").Where("`"+alias+"`.created_at = ?", time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)).Find(&users)
		if query.Error != nil || !strings.Contains(query.Statement.SQL.String(), "AS `"+alias+"`") {
			t.Fatalf("带反引号的显式别名必须保留: SQL=%s err=%v", query.Statement.SQL.String(), query.Error)
		}
	}
}

func TestReviewForeignTimeInJoinCannotRouteMainTable(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(2, 0), nil).Session(&gorm.Session{DryRun: true})
	var users []bugReproUser
	query := db.Joins("JOIN ordinary_orders AS o ON o.user_id = gs_bug_repro_users.id").
		Where("o.created_at = ?", time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)).Find(&users)
	if query.Error == nil {
		t.Fatalf("其他表的时间不能让主表被错误缩窄为单分表 JOIN: %s", query.Statement.SQL.String())
	}
}

func TestReviewClauseLikeRoutesHistoricalDate(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(2, 0), nil).Session(&gorm.Session{DryRun: true})
	var users []bugReproUser
	query := db.Where(clause.Like{Column: "created_at", Value: "2026-08-01%"}).Find(&users)
	if query.Error != nil || !strings.Contains(query.Statement.SQL.String(), "gs_bug_repro_users_20260801") {
		t.Fatalf("clause.Like 应与字符串 LIKE 一样定位历史日期: SQL=%s err=%v", query.Statement.SQL.String(), query.Error)
	}
}

func TestReviewUnsupportedClauseShardingOperatorIsRejected(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(2, 0), nil).Session(&gorm.Session{DryRun: true})
	var users []bugReproUser
	query := db.Where(clause.Neq{Column: "created_at", Value: time.Now().UTC()}).Find(&users)
	if query.Error == nil {
		t.Fatalf("不支持的分表条件应明确报错，不能与字符串 != 表现不同: %s", query.Statement.SQL.String())
	}
}

func TestReviewPartialStructUpdatesUseTheirOwnSchema(t *testing.T) {
	for _, key := range []string{"created_at", "updated_at"} {
		t.Run(key, func(t *testing.T) {
			defer func() {
				if recovered := recover(); recovered != nil {
					t.Errorf("局部更新结构体不应按完整模型下标读取分表字段: %v", recovered)
				}
			}()
			cfg := bugReproConfig(2, 0)
			cfg.ShardingKey = key
			db := openBugReproDB(t, cfg, nil).Session(&gorm.Session{DryRun: true})
			at := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
			model := reviewTimestampUser{ID: 1, CreatedAt: at, UpdatedAt: at}
			result := db.Model(&model).Updates(struct{ Score int }{Score: 7})
			if result.Error != nil {
				t.Errorf("局部更新结构体没有分表字段，也不会自动更新该字段，应允许: %v", result.Error)
			}
		})
	}
}
