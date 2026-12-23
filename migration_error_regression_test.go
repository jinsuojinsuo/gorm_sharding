package gorm_sharding_test

import (
	"errors"
	"testing"

	sharding "github.com/jinsuojinsuo/gorm_sharding"
	"gorm.io/gorm"
)

func TestAutoMigrationStopsOnPriorError(t *testing.T) {
	for _, instance := range []bool{false, true} {
		cfg := bugReproConfig(2, 0)
		cfg.AutoMigrate = true
		db := openBugReproDB(t, cfg, nil)
		prior := errors.New("transaction setup failed")
		db.AddError(prior)
		var err error
		if instance {
			err = db.Config.Plugins["gorm_sharding"].(*sharding.Plugin).AutoMigrate(db, &bugReproUser{})
		} else {
			err = sharding.AutoMigrate(db, &bugReproUser{})
		}
		if !errors.Is(err, prior) {
			t.Fatalf("已有数据库错误时不能查询元数据或执行 DDL: instance=%v err=%v", instance, err)
		}
	}
}

func TestInstanceAutoMigrationRejectsNilDB(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(2, 0), nil)
	plugin := db.Config.Plugins["gorm_sharding"].(*sharding.Plugin)
	if err := plugin.AutoMigrate((*gorm.DB)(nil), &bugReproUser{}); err == nil {
		t.Fatal("空数据库连接必须返回错误")
	}
}
