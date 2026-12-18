package gorm_sharding

import (
	"fmt"
	"reflect"

	"gorm.io/gorm"
	"gorm.io/gorm/callbacks"
)

// groupUpdateValues 按分表字段把批量 Updates 的模型实体分组到对应真实分表。
// grouped 为 false 表示当前 Updates 的模型不是非空切片或数组，应继续使用普通条件路由。
func (p *Plugin) groupUpdateValues(db *gorm.DB, cfg ShardingConfig) (groups map[string]reflect.Value, grouped bool, err error) {
	value := db.Statement.ReflectValue
	if !value.IsValid() {
		value = reflect.ValueOf(db.Statement.Model)
	}
	for value.Kind() == reflect.Ptr {
		if value.IsNil() {
			return nil, false, nil
		}
		value = value.Elem()
	}
	if value.Kind() != reflect.Slice && value.Kind() != reflect.Array {
		return nil, false, nil
	}
	if value.Len() == 0 {
		return nil, false, nil
	}

	groups = make(map[string]reflect.Value)
	for i := 0; i < value.Len(); i++ {
		elem := value.Index(i)
		at, ok := valueTime(elem, db.Statement.Schema, cfg.ShardingKey)
		if !ok {
			return nil, true, fmt.Errorf("gorm_sharding: sharding key %s must be time.Time", cfg.ShardingKey)
		}
		table := cfg.tableName(at)
		group, ok := groups[table]
		if !ok {
			group = reflect.MakeSlice(groupSliceType(value), 0, 1)
		}
		groups[table] = reflect.Append(group, elem)
	}
	return groups, true, nil
}

// updateShardValues 更新一个真实分表中的一组实体，并保留调用方已有的 WHERE、Select、Omit 等状态。
func (p *Plugin) updateShardValues(db *gorm.DB, table string, values interface{}, updates interface{}) *gorm.DB {
	tx := db.Session(&gorm.Session{NewDB: true, SkipHooks: true}).Table(db.Statement.Table)
	copyWriteState(tx, db)
	setStatementTable(tx, table)
	tx = tx.Set(skipKey, true)
	return tx.Model(values).Updates(updates)
}

// splitUpdateValues 先由 GORM 计算赋值，内部跳过业务 Hook 时仍保留自动更新时间。
func splitUpdateValues(db *gorm.DB) (interface{}, error) {
	if _, exists := db.Statement.Clauses["SET"]; exists {
		return db.Statement.Dest, nil
	}
	prepared := db.Session(&gorm.Session{Initialized: true})
	assignments := callbacks.ConvertToAssignments(prepared.Statement)
	if prepared.Error != nil {
		return nil, fmt.Errorf("gorm_sharding: prepare shard update values err:%w", prepared.Error)
	}
	updates := make(map[string]interface{}, len(assignments))
	for _, assignment := range assignments {
		updates[assignment.Column.Name] = assignment.Value
	}
	return updates, nil
}
