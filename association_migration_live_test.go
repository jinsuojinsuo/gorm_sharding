package gorm_sharding_test

import (
	"context"
	"testing"
	"time"

	sharding "github.com/jinsuojinsuo/gorm_sharding"
)

type assocMigUser struct {
	ID        uint64 `gorm:"primaryKey;autoIncrement"`
	ParentID  *uint64
	CreatedAt time.Time
	Children  []assocMigUser `gorm:"foreignKey:ParentID"`
}

type migRegion struct {
	ID   uint64
	Name string
}
type migOwner struct {
	ID        uint64
	RegionID  uint64
	Region    migRegion
	CreatedAt time.Time
	Label     string
}

func TestAssociationMigrationLiveKeepsOrdinaryReference(t *testing.T) {
	db, raw, logical := openBugLiveModelDB(t, 2, 0, &migOwner{})
	t.Cleanup(func() { raw.Exec("DROP TABLE IF EXISTS `" + logical + "_20260801`") })
	regionTable := db.NamingStrategy.TableName("migRegion")
	if err := raw.Table(regionTable).AutoMigrate(&migRegion{}); err != nil {
		t.Fatal(err)
	}
	if err := raw.Table(regionTable).Create(&migRegion{ID: 1, Name: "kept"}).Error; err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	owner := migOwner{RegionID: 1, CreatedAt: time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)}
	if err := db.WithContext(ctx).Create(&owner).Error; err != nil {
		t.Fatalf("分表建表必须保留本模型列和普通表引用: %v", err)
	}
	var stored migOwner
	if err := raw.Table(logical + "_20260801").First(&stored).Error; err != nil || stored.RegionID != 1 {
		t.Fatalf("新分表应包含正确的关联主键: owner=%+v err=%v", stored, err)
	}
	var constraints int64
	if err := raw.Raw("SELECT COUNT(*) FROM information_schema.KEY_COLUMN_USAGE WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND REFERENCED_TABLE_NAME = ?", logical+"_20260801", regionTable).Scan(&constraints).Error; err != nil || constraints != 1 {
		t.Fatalf("新建分表必须保留指向普通表的原生外键: count=%d err=%v", constraints, err)
	}
}

func TestAssociationMigrationLiveUpdatesOnlyPhysicalModel(t *testing.T) {
	db, raw, logical := openBugLiveConfiguredDB(t, &migOwner{}, sharding.ShardingConfig{
		ShardingKey: "created_at", Strategy: sharding.DayStrategy, Location: time.UTC,
		MaxScanTables: 2, AutoMigrate: true,
	})
	table := logical + "_" + time.Now().UTC().Format("20060102")
	if err := raw.Exec("CREATE TABLE `" + table + "` (id BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT, region_id BIGINT UNSIGNED, created_at DATETIME)").Error; err != nil {
		t.Fatal(err)
	}
	if err := sharding.AutoMigrate(db, &migOwner{}); err != nil {
		t.Fatalf("关联模型的历史迁移应能补充自身字段: %v", err)
	}
	if !raw.Migrator().HasColumn(table, "label") {
		t.Fatal("历史物理表应补充 Label 字段")
	}
	var references int64
	regionTable := db.NamingStrategy.TableName("migRegion")
	if err := raw.Raw("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?", regionTable).Scan(&references).Error; err != nil || references != 0 {
		t.Fatalf("历史分表迁移不应顺带创建关联逻辑表: count=%d err=%v", references, err)
	}
}

func TestAssociationMigrationLiveCreatesPhysicalTableOnly(t *testing.T) {
	db, raw, logical := openBugLiveModelDB(t, 2, 0, &assocMigUser{})
	at := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	parent := assocMigUser{CreatedAt: at, Children: []assocMigUser{{CreatedAt: at}}}
	if err := db.Create(&parent).Error; err != nil {
		t.Fatalf("关联模型应能自动创建物理分表并保存父子记录: %v", err)
	}
	var templates int64
	if err := raw.Raw("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?", logical).Scan(&templates).Error; err != nil || templates != 0 {
		t.Fatalf("自动建表不能额外创建逻辑模板表: count=%d err=%v", templates, err)
	}
	var rows int64
	if err := raw.Table(logical + "_20260801").Count(&rows).Error; err != nil || rows != 2 {
		t.Fatalf("物理表应仅包含两条父子记录: count=%d err=%v", rows, err)
	}
}
