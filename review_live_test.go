package gorm_sharding_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	sharding "github.com/jinsuojinsuo/gorm_sharding"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

func TestReviewLiveChainedOrCRUD(t *testing.T) {
	db, raw, logical := openBugLiveDB(t, 3, 0)
	first := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	second, third := first.AddDate(0, 0, 1), first.AddDate(0, 0, 2)
	seedBugLiveUser(t, raw, logical, first, 1)
	seedBugLiveUser(t, raw, logical, second, 2)
	seedBugLiveUser(t, raw, logical, third, 3)
	queries := []struct {
		name string
		db   *gorm.DB
		want int
	}{
		{"链式 OR", db.Where("created_at = ?", first).Or("created_at = ?", second), 2},
		{"OR 后的 AND 只限制右分支", db.Where("created_at = ?", first).Or("created_at = ?", second).Where("created_at >= ?", second), 2},
		{"分组 OR", db.Where(db.Where("created_at = ?", first).Or("created_at = ?", second)).Where("score > ?", 0), 2},
		{"先 Or 再 Where", db.Or("created_at = ?", first).Where("created_at = ?", second), 2},
		{"等值与范围 OR", db.Where("created_at = ?", first).Or("created_at BETWEEN ? AND ?", second, third), 3},
	}
	for _, query := range queries {
		t.Run(query.name, func(t *testing.T) {
			var users []bugLiveUser
			if err := query.db.Find(&users).Error; err != nil || len(users) != query.want {
				t.Fatalf("应返回 %d 条，实际 users=%+v err=%v", query.want, users, err)
			}
		})
	}
	updated := db.Model(&bugLiveUser{}).Where("created_at = ?", first).Or("created_at = ?", second).Update("score", gorm.Expr("score + 10"))
	if updated.Error != nil || updated.RowsAffected != 2 {
		t.Fatalf("OR 更新应命中两条记录: rows=%d err=%v", updated.RowsAffected, updated.Error)
	}
	deleted := db.Where("created_at = ?", first).Or("created_at = ?", second).Delete(&bugLiveUser{})
	if deleted.Error != nil || deleted.RowsAffected != 2 {
		t.Fatalf("OR 删除应命中两条记录: rows=%d err=%v", deleted.RowsAffected, deleted.Error)
	}
}

type reviewLiveEmbeddedUser struct {
	ID uint64
	*ReviewEmbeddedTimes
}

func TestReviewLiveEmbeddedModelCRUD(t *testing.T) {
	db, _, _ := openBugLiveModelDB(t, 3, 0, &reviewLiveEmbeddedUser{})
	at := time.Date(2026, 8, 4, 12, 0, 0, 0, time.UTC)
	db = db.Session(&gorm.Session{NowFunc: func() time.Time { return at }})
	user := reviewLiveEmbeddedUser{}
	if err := db.Create(&user).Error; err != nil || user.ReviewEmbeddedTimes == nil {
		t.Fatalf("创建空嵌入模型失败: user=%+v err=%v", user, err)
	}
	var loaded reviewLiveEmbeddedUser
	if err := db.Where("created_at = ?", at).First(&loaded).Error; err != nil || loaded.ID != user.ID {
		t.Fatalf("读取嵌入模型失败: user=%+v err=%v", loaded, err)
	}
	deleted := db.Delete(&user)
	if deleted.Error != nil || deleted.RowsAffected != 1 {
		t.Fatalf("按嵌入分表字段删除失败: rows=%d err=%v", deleted.RowsAffected, deleted.Error)
	}
}

type reviewLiveHookUser struct {
	ID        uint64
	Score     int
	CreatedAt time.Time
	Updates   int `gorm:"-"`
	Deletes   int `gorm:"-"`
}

func (u *reviewLiveHookUser) BeforeUpdate(*gorm.DB) error { u.Updates++; return nil }
func (u *reviewLiveHookUser) BeforeDelete(*gorm.DB) error { u.Deletes++; return nil }

func TestReviewLiveWriteHooksRunOnce(t *testing.T) {
	db, raw, logical := openBugLiveModelDB(t, 3, 0, &reviewLiveHookUser{})
	first := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	second := first.AddDate(0, 0, 1)
	seedBugLiveUser(t, raw, logical, first, 1)
	seedBugLiveUser(t, raw, logical, second, 2)
	model := reviewLiveHookUser{}
	updated := db.Model(&model).Where("created_at IN ?", []time.Time{first, second}).Update("score", 7)
	if updated.Error != nil || updated.RowsAffected != 2 || model.Updates != 1 {
		t.Fatalf("两张分表的一次更新应只触发一次 Hook: rows=%d hooks=%d err=%v", updated.RowsAffected, model.Updates, updated.Error)
	}
	deleted := db.Where("created_at IN ?", []time.Time{first, second}).Delete(&model)
	if deleted.Error != nil || deleted.RowsAffected != 2 || model.Deletes != 1 {
		t.Fatalf("两张分表的一次删除应只触发一次 Hook: rows=%d hooks=%d err=%v", deleted.RowsAffected, model.Deletes, deleted.Error)
	}
}

func TestReviewLiveRawQualifiedCRUDAndScopes(t *testing.T) {
	db, raw, logical := openBugLiveDB(t, 3, 0)
	first := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	second := first.AddDate(0, 0, 1)
	table := seedBugLiveUser(t, raw, logical, first, 1)
	seedBugLiveUser(t, raw, logical, second, 2)
	if err := raw.Table(table).Create(&bugLiveUser{Score: 3, CreatedAt: first}).Error; err != nil {
		t.Fatalf("创建同分表第二条记录失败: %v", err)
	}
	var users []bugLiveUser
	if err := db.Raw(fmt.Sprintf("SELECT %[1]s.* FROM %[1]s WHERE %[1]s.created_at = ?", logical), first).Scan(&users).Error; err != nil || len(users) != 2 {
		t.Fatalf("Raw 限定星号查询失败: users=%+v err=%v", users, err)
	}
	var scope struct{ Shadow, Correlated int }
	sql := fmt.Sprintf("SELECT (SELECT %[1]s.id FROM (SELECT 42 AS id) AS %[1]s) AS shadow, (SELECT 1 FROM DUAL WHERE %[1]s.id > 0) AS correlated FROM %[1]s WHERE %[1]s.created_at = ? LIMIT 1", logical)
	if err := db.Raw(sql, first).Scan(&scope).Error; err != nil || scope.Shadow != 42 || scope.Correlated != 1 {
		t.Fatalf("子查询局部别名和外层相关引用应分别解析: result=%+v err=%v", scope, err)
	}
	updated := db.Exec(fmt.Sprintf("UPDATE %[1]s SET %[1]s.score = %[1]s.score + 1 WHERE %[1]s.created_at BETWEEN ? AND ?", logical), first, second)
	if updated.Error != nil || updated.RowsAffected != 3 {
		t.Fatalf("Raw 限定名更新失败: rows=%d err=%v", updated.RowsAffected, updated.Error)
	}
	limited := db.Exec(fmt.Sprintf("DELETE FROM %[1]s WHERE %[1]s.created_at = ? LIMIT 1", logical), first)
	if limited.Error != nil || limited.RowsAffected != 1 {
		t.Fatalf("Raw 单表限定名 LIMIT 删除失败: rows=%d err=%v", limited.RowsAffected, limited.Error)
	}
	deleted := db.Exec(fmt.Sprintf("DELETE %[1]s FROM %[1]s WHERE %[1]s.created_at BETWEEN ? AND ?", logical), first, second)
	if deleted.Error != nil || deleted.RowsAffected != 2 {
		t.Fatalf("Raw DELETE 目标和列应同时改写: rows=%d err=%v", deleted.RowsAffected, deleted.Error)
	}
}

func TestReviewLiveAggregatePaginationKeepsEveryRow(t *testing.T) {
	db, raw, logical := openBugLiveDB(t, 2, 0)
	first := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	second := first.AddDate(0, 0, 1)
	one := seedBugLiveUser(t, raw, logical, first, 1)
	two := seedBugLiveUser(t, raw, logical, second, 3)
	for _, entry := range []struct {
		table string
		at    time.Time
		score int
	}{{one, first, 2}, {two, second, 4}} {
		if err := raw.Table(entry.table).Create(&bugLiveUser{Score: entry.score, CreatedAt: entry.at}).Error; err != nil {
			t.Fatalf("补充聚合数据失败: %v", err)
		}
	}
	var result struct{ Scores string }
	query := db.Model(&bugLiveUser{}).Select("GROUP_CONCAT(score ORDER BY score) AS scores").
		Where("created_at IN ?", []time.Time{first, second}).Limit(1).Scan(&result)
	if query.Error != nil || result.Scores != "1,2,3,4" {
		t.Fatalf("聚合应处理全部四行: result=%+v err=%v", result, query.Error)
	}
}

func TestReviewLiveOrdinarySubqueryAndEmptyWrites(t *testing.T) {
	db, raw, logical := openBugLiveDB(t, 2, 0)
	first := time.Now().UTC().Truncate(time.Second)
	second := first.AddDate(0, 0, -1)
	seedBugLiveUser(t, raw, logical, first, 1)
	seedBugLiveUser(t, raw, logical, second, 2)
	lookup := logical + "_lookup"
	if err := raw.Exec("CREATE TABLE `" + lookup + "` (id BIGINT PRIMARY KEY, created_at DATETIME)").Error; err != nil {
		t.Fatalf("创建普通查询表失败: %v", err)
	}
	if err := raw.Exec("INSERT INTO `"+lookup+"` VALUES (?, ?)", 1, "2000-01-01").Error; err != nil {
		t.Fatalf("创建普通查询数据失败: %v", err)
	}
	var users []bugLiveUser
	sql := fmt.Sprintf("SELECT * FROM %s WHERE created_at = ? AND EXISTS (SELECT 1 FROM %s AS o WHERE o.created_at >= ?)", logical, lookup)
	if err := db.Raw(sql, first, "1999-01-01").Scan(&users).Error; err != nil || len(users) != 1 {
		t.Fatalf("普通子查询的同名时间列应可查询: users=%+v err=%v", users, err)
	}
	updated := db.Model(&bugLiveUser{}).Where("EXISTS (SELECT 1 FROM `"+lookup+"` AS o WHERE o.id = ?)", 1).Update("score", 9)
	if updated.Error != nil || updated.RowsAffected != 2 {
		t.Fatalf("普通子查询的 id 不能阻止批量写入: rows=%d err=%v", updated.RowsAffected, updated.Error)
	}
	empty := db.Exec("UPDATE `"+logical+"` SET score = 10 WHERE created_at >= ? AND created_at < ?", first, second)
	if empty.Error != nil || empty.RowsAffected != 0 {
		t.Fatalf("矛盾范围应返回零行: rows=%d err=%v", empty.RowsAffected, empty.Error)
	}
	missing := db.Exec("DELETE FROM `"+logical+"` WHERE created_at = ?", first.AddDate(0, 0, -10))
	if missing.Error != nil || missing.RowsAffected != 0 {
		t.Fatalf("单个缺失分表应返回零行: rows=%d err=%v", missing.RowsAffected, missing.Error)
	}
	blocked := db.Raw("SELECT * FROM `"+logical+"` WHERE created_at = ? AND EXISTS (SELECT 1 FROM `"+logical+"`)", first).Scan(&users)
	if blocked.Error == nil || !strings.Contains(blocked.Error.Error(), "not supported") {
		t.Fatalf("逻辑分表子查询应在执行前被拒绝: %v", blocked.Error)
	}
}

func TestReviewLiveExternalCreationRefreshesScan(t *testing.T) {
	db, raw, logical := openBugLiveDB(t, 2, 0)
	now := time.Now().UTC().Truncate(time.Second)
	seedBugLiveUser(t, raw, logical, now.AddDate(0, 0, -1), 1)
	var users []bugLiveUser
	if err := db.Find(&users).Error; err != nil || len(users) != 1 {
		t.Fatalf("首次读取旧表失败: users=%+v err=%v", users, err)
	}
	seedBugLiveUser(t, raw, logical, now, 2)
	if err := db.Find(&users).Error; err != nil || len(users) != 2 {
		t.Fatalf("另一连接建表提交后应立即可见: users=%+v err=%v", users, err)
	}
}

type reviewLiveTimestampUser struct {
	ID        uint64
	Score     int
	CreatedAt time.Time
	UpdatedAt time.Time
}

func TestReviewLiveUpdateTimestampsAndGroupedPrimaryKeys(t *testing.T) {
	db, raw, logical := openBugLiveModelDB(t, 2, 0, &reviewLiveTimestampUser{})
	first := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	second := first.AddDate(0, 0, 1)
	now := time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)
	for index, at := range []time.Time{first, second} {
		table := logical + "_" + at.Format("20060102")
		if err := raw.Table(table).AutoMigrate(&reviewLiveTimestampUser{}); err != nil {
			t.Fatalf("创建时间戳分表失败: %v", err)
		}
		rows := []reviewLiveTimestampUser{{ID: 1, Score: 99, CreatedAt: at}, {ID: 2, Score: 99, CreatedAt: at}}
		rows[index].Score = index + 1
		if err := raw.Table(table).Create(&rows).Error; err != nil {
			t.Fatalf("创建重叠主键记录失败: %v", err)
		}
	}
	db = db.Session(&gorm.Session{NowFunc: func() time.Time { return now }})
	updated := db.Model(&reviewLiveTimestampUser{}).Where("created_at IN ? AND score < ?", []time.Time{first, second}, 99).Update("score", 7)
	if updated.Error != nil || updated.RowsAffected != 2 {
		t.Fatalf("跨表更新失败: rows=%d err=%v", updated.RowsAffected, updated.Error)
	}
	models := []reviewLiveTimestampUser{{ID: 1, CreatedAt: first}, {ID: 2, CreatedAt: second}}
	now = now.AddDate(0, 0, 1)
	grouped := db.Model(&models).Update("score", 8)
	if grouped.Error != nil || grouped.RowsAffected != 2 {
		t.Fatalf("实体分组更新失败: rows=%d err=%v", grouped.RowsAffected, grouped.Error)
	}
	for _, at := range []time.Time{first, second} {
		var changed, untouched int64
		table := logical + "_" + at.Format("20060102")
		if err := raw.Table(table).Where("score = ? AND updated_at = ?", 8, now).Count(&changed).Error; err != nil || changed != 1 {
			t.Fatalf("每张表仅目标记录应有自动更新时间: count=%d err=%v", changed, err)
		}
		if err := raw.Table(table).Where("score = ?", 99).Count(&untouched).Error; err != nil || untouched != 1 {
			t.Fatalf("其他分表的同名主键不能被误更新: count=%d err=%v", untouched, err)
		}
	}
	columns := db.Model(&reviewLiveTimestampUser{}).Where("created_at IN ? AND score = ?", []time.Time{first, second}, 8).UpdateColumn("score", 9)
	if columns.Error != nil || columns.RowsAffected != 2 {
		t.Fatalf("UpdateColumn 应继续支持跨表写入: rows=%d err=%v", columns.RowsAffected, columns.Error)
	}
	partial := db.Model(&reviewLiveTimestampUser{}).Where("created_at IN ? AND score = ?", []time.Time{first, second}, 9).Updates(struct{ Score int }{Score: 10})
	if partial.Error != nil || partial.RowsAffected != 2 {
		t.Fatalf("局部结构体应使用自身字段映射更新两张分表: rows=%d err=%v", partial.RowsAffected, partial.Error)
	}
}

func TestReviewLiveAutomaticShardingTimeCannotMoveRows(t *testing.T) {
	db, raw, logical := openBugLiveConfiguredDB(t, &reviewLiveTimestampUser{}, sharding.ShardingConfig{
		ShardingKey: "updated_at", Strategy: sharding.DayStrategy, Location: time.UTC,
		MaxScanTables: 2, AutoCreateTable: true,
	})
	at := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	model := reviewLiveTimestampUser{Score: 1, CreatedAt: at, UpdatedAt: at}
	if err := db.Create(&model).Error; err != nil {
		t.Fatalf("创建自动时间分表记录失败: %v", err)
	}
	if err := db.Model(&model).Select("score").Update("score", 7).Error; err == nil {
		t.Fatal("自动更新时间不能把记录写出当前物理周期")
	}
	if err := db.Model(&model).Omit("updated_at").Clauses(clause.Set{{Column: clause.Column{Name: "updated_at"}, Value: at.AddDate(0, 0, 1)}}).
		Where("id = ?", model.ID).Update("score", 7).Error; err == nil {
		t.Fatal("显式 SET 不能借助 Omit 绕过分表字段保护")
	}
	allowed := db.Model(&model).Omit("updated_at").Update("score", 8)
	if allowed.Error != nil || allowed.RowsAffected != 1 {
		t.Fatalf("明确省略分表时间后应可更新其他字段: rows=%d err=%v", allowed.RowsAffected, allowed.Error)
	}
	partial := db.Model(&model).Updates(struct{ Score int }{Score: 9})
	if partial.Error != nil || partial.RowsAffected != 1 {
		t.Fatalf("局部结构体没有分表字段时，不应误判自动更新时间: rows=%d err=%v", partial.RowsAffected, partial.Error)
	}
	var count int64
	if err := raw.Table(logical+"_20260801").Where("score = ? AND updated_at = ?", 9, at).Count(&count).Error; err != nil || count != 1 {
		t.Fatalf("记录必须仍位于原周期并保留分表时间: count=%d err=%v", count, err)
	}
}

func TestReviewLiveExplicitSourcesAliasesAndClauseLike(t *testing.T) {
	db, raw, logical := openBugLiveDB(t, 2, 0)
	at := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	seedBugLiveUser(t, raw, logical, at, 1)
	archive := logical + "_archive"
	if err := raw.Table(archive).AutoMigrate(&bugLiveUser{}); err != nil {
		t.Fatal(err)
	}
	if err := raw.Table(archive).Create(&bugLiveUser{Score: 99, CreatedAt: at}).Error; err != nil {
		t.Fatal(err)
	}
	var users []bugLiveUser
	if err := db.Table(archive).Where("created_at = ?", at).Find(&users).Error; err != nil || len(users) != 1 || users[0].Score != 99 {
		t.Fatalf("显式来源不能读成分表数据: users=%+v err=%v", users, err)
	}
	for _, alias := range []string{"u", "u.name"} {
		if err := db.Table(logical+" AS `"+alias+"`").Where("`"+alias+"`.created_at = ?", at).Find(&users).Error; err != nil || len(users) != 1 || users[0].Score != 1 {
			t.Fatalf("带引号别名应正常定位历史分表: alias=%s users=%+v err=%v", alias, users, err)
		}
	}
	if err := db.Where(clause.Like{Column: clause.Column{Table: clause.CurrentTable, Name: "created_at"}, Value: "2026-08-01%"}).Find(&users).Error; err != nil || len(users) != 1 {
		t.Fatalf("clause.Like 应定位历史日期: users=%+v err=%v", users, err)
	}
}

type reviewLiveCompositeUser struct {
	TenantNo  uint64 `gorm:"primaryKey;autoIncrement:false"`
	RecordNo  uint64 `gorm:"primaryKey;autoIncrement:false"`
	Score     int
	CreatedAt time.Time
}

func TestReviewLiveCompositePrimaryKeyWriteProtection(t *testing.T) {
	db, raw, logical := openBugLiveModelDB(t, 2, 0, &reviewLiveCompositeUser{})
	first := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	for _, at := range []time.Time{first, first.AddDate(0, 0, 1)} {
		table := logical + "_" + at.Format("20060102")
		if err := raw.Table(table).AutoMigrate(&reviewLiveCompositeUser{}); err != nil {
			t.Fatal(err)
		}
		if err := raw.Table(table).Create(&reviewLiveCompositeUser{TenantNo: 1, RecordNo: 2, Score: 1, CreatedAt: at}).Error; err != nil {
			t.Fatal(err)
		}
	}
	model := reviewLiveCompositeUser{TenantNo: 1, RecordNo: 2}
	if err := db.Model(&model).Update("score", 7).Error; err == nil {
		t.Fatal("缺少时间的复合主键更新应被拒绝")
	}
	if err := db.Where("tenant_no = ? AND record_no = ?", 1, 2).Delete(&reviewLiveCompositeUser{}).Error; err == nil {
		t.Fatal("缺少时间的复合主键删除应被拒绝")
	}
	updated := db.Model(&model).Where("created_at = ?", first).Update("score", 7)
	if updated.Error != nil || updated.RowsAffected != 1 {
		t.Fatalf("补充分表时间后应能精确更新: rows=%d err=%v", updated.RowsAffected, updated.Error)
	}
}

func TestReviewLiveJoinTimeBelongsToItsOwnTable(t *testing.T) {
	db, raw, logical := openBugLiveDB(t, 2, 0)
	first := time.Now().UTC().Truncate(time.Second)
	second := first.AddDate(0, 0, -1)
	seedBugLiveUser(t, raw, logical, first, 1)
	seedBugLiveUser(t, raw, logical, second, 2)
	orders := logical + "_orders"
	if err := raw.Exec("CREATE TABLE `" + orders + "` (user_id BIGINT, created_at DATETIME)").Error; err != nil {
		t.Fatal(err)
	}
	if err := raw.Exec("INSERT INTO `"+orders+"` VALUES (?, ?)", 1, second).Error; err != nil {
		t.Fatal(err)
	}
	var users []bugLiveUser
	joined := db.Joins("JOIN `"+orders+"` AS o ON o.user_id = "+logical+".id").Where("o.created_at = ?", second).Find(&users)
	if joined.Error == nil {
		t.Fatalf("只有订单时间时必须拒绝跨分表 JOIN，而不能静默只查某个用户分表: %+v", users)
	}
	single := db.Table(logical+" AS `u`").Joins("JOIN `"+orders+"` AS o ON o.user_id = u.id").
		Where("u.created_at = ?", first).Where("o.created_at = ?", second).Find(&users)
	if single.Error != nil || len(users) != 1 || users[0].Score != 1 {
		t.Fatalf("用户时间与订单时间应独立过滤，正确命中用户当前分表: users=%+v err=%v", users, single.Error)
	}
}
