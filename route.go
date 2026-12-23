package gorm_sharding

import (
	"fmt"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/schema"
	"vitess.io/vitess/go/vt/sqlparser"
)

var inArgumentPattern = regexp.MustCompile(`(?i)\bin\s+\?`)

// expandRoutingWhereExprs 使用 GORM 自身规则展开命名参数和 WHERE 包装，保留实际绑定语义。
func expandRoutingWhereExprs(db *gorm.DB, exprs []clause.Expression) error {
	for index, expression := range exprs {
		switch condition := expression.(type) {
		case clause.Expr, clause.Eq, clause.Neq, clause.Like, clause.IN, clause.Gt, clause.Gte, clause.Lt, clause.Lte:
			continue
		case clause.AndConditions:
			if err := expandRoutingWhereExprs(db, condition.Exprs); err != nil {
				return err
			}
			continue
		case clause.OrConditions:
			if err := expandRoutingWhereExprs(db, condition.Exprs); err != nil {
				return err
			}
			continue
		}
		// 命名参数、WHERE、自定义构建器及 NOT 由 GORM 构建，保留其原生 NegationBuild 语义。
		building := db.Session(&gorm.Session{Initialized: true})
		building.Statement.SQL.Reset()
		building.Statement.Vars = nil
		expression.Build(building.Statement)
		if building.Error != nil {
			return fmt.Errorf("gorm_sharding: expand routing condition err:%w", building.Error)
		}
		exprs[index] = clause.Expr{SQL: building.Statement.SQL.String(), Vars: building.Statement.Vars}
	}
	return nil
}

// timeFromStatement 从当前 GORM Statement 中提取精确的分表时间。
func timeFromStatement(db *gorm.DB, key string) (time.Time, bool) {
	// Create/Save 场景优先从 struct 本身取分表字段，Where 条件作为查询和写操作路由来源。
	if t, ok := timeFromReflect(db.Statement.ReflectValue, db.Statement.Schema, key); ok {
		return t, true
	}
	if where, ok := db.Statement.Clauses["WHERE"].Expression.(clause.Where); ok {
		return timeFromExprs(where.Exprs, key)
	}
	return time.Time{}, false
}

// timeRangeFromStatement 从当前 GORM Statement 中提取分表时间范围。
func timeRangeFromStatement(db *gorm.DB, key string) (time.Time, time.Time, bool) {
	if where, ok := db.Statement.Clauses["WHERE"].Expression.(clause.Where); ok {
		return timeRangeFromExprs(where.Exprs, key)
	}
	return time.Time{}, time.Time{}, false
}

// tablesFromExprs 从 where 表达式中提取分表路由目标，优先精确时间，其次时间范围。
func tablesFromExprs(exprs []clause.Expression, cfg ShardingConfig, key string) ([]string, bool, error) {
	return tablesFromConditionExprs(exprs, cfg, key, true)
}

func tablesFromConditionExprs(exprs []clause.Expression, cfg ShardingConfig, key string, topLevel bool) ([]string, bool, error) {
	if err := normalizeShardingExprs(exprs, cfg, key); err != nil {
		return nil, false, err
	}
	if branches, hasOr := splitWhereOrBranches(exprs, topLevel); hasOr {
		var tables []string
		seen := make(map[string]bool)
		for _, branch := range branches {
			targets, routed, err := tablesFromConditionExprs(branch, cfg, key, false)
			if err != nil || !routed {
				return nil, false, err
			}
			for _, table := range targets {
				if !seen[table] {
					tables = append(tables, table)
					seen[table] = true
				}
			}
		}
		return tables, true, nil
	}
	likeBounds, hasLike, err := likeRangeBoundsFromExprs(exprs, cfg, key)
	if err != nil {
		return nil, false, err
	}
	values, hasValues, err := timeValuesFromExprs(exprs, cfg, key)
	if err != nil {
		return nil, false, err
	}
	rangeBounds, hasRange, err := timeRangeBoundsFromExprs(exprs, cfg, key)
	if err != nil {
		return nil, false, err
	}
	if tables, ok, err := tablesForShardingConditions(cfg, values, hasValues, rangeBounds, hasRange, likeBounds, hasLike); ok || err != nil {
		return tables, ok, err
	}
	// 同一 AND 条件中任一完整有限子条件都能安全限定候选表，其余条件仍由 SQL 过滤。
	for _, expression := range exprs {
		tables, routed, err := tablesFromNestedExpression(expression, cfg, key)
		if routed || err != nil {
			return tables, routed, err
		}
	}
	// 所有分表字段条件已在预处理阶段完成校验。此处无法得出精确有限范围时，
	// 交给调用方扫描最近周期；该降级行为由 MaxScanTables 限制并在文档中明确说明。
	return nil, false, nil
}

func tablesFromNestedExpression(expression clause.Expression, cfg ShardingConfig, key string) ([]string, bool, error) {
	switch condition := expression.(type) {
	case clause.Expr:
		if parsed, ok := parseConditionSQL(condition.SQL); ok {
			return tablesFromVitessExpr(parsed, condition.Vars, cfg, key)
		}
	case clause.AndConditions:
		return tablesFromConditionExprs(condition.Exprs, cfg, key, false)
	case clause.OrConditions:
		var tables []string
		for _, branch := range condition.Exprs {
			part, routed, err := tablesFromConditionExprs([]clause.Expression{branch}, cfg, key, false)
			if !routed || err != nil {
				return nil, false, err
			}
			tables = unionRouteTables(tables, part)
		}
		return tables, len(condition.Exprs) > 0, nil
	}
	return nil, false, nil
}

// unionRouteTables 合并完整 OR 分支的候选表，同一物理表只执行一次。
func unionRouteTables(left, right []string) []string {
	out := append([]string(nil), left...)
	seen := make(map[string]bool, len(left)+len(right))
	for _, table := range left {
		seen[table] = true
	}
	for _, table := range right {
		if !seen[table] {
			out = append(out, table)
			seen[table] = true
		}
	}
	return out
}

// splitWhereOrBranches 按 GORM 的 OR 连接符划分 AND 分支，保留 SQL 的 AND 优先级。
func splitWhereOrBranches(exprs []clause.Expression, topLevel bool) ([][]clause.Expression, bool) {
	ordered := append([]clause.Expression(nil), exprs...)
	if topLevel {
		// GORM 的 WHERE 构建会把开头的单元素 OrConditions 移到首个普通条件之后。
		for index, expr := range ordered {
			condition, isOr := expr.(clause.OrConditions)
			if !isOr || len(condition.Exprs) != 1 {
				ordered[0], ordered[index] = ordered[index], ordered[0]
				break
			}
		}
	}
	var branches [][]clause.Expression
	var current []clause.Expression
	hasOr := false
	for index, expr := range ordered {
		if condition, ok := expr.(clause.OrConditions); ok && len(condition.Exprs) == 1 {
			hasOr = true
			if index > 0 {
				branches = append(branches, current)
				current = nil
			}
			expr = condition.Exprs[0]
		}
		current = append(current, expr)
	}
	if !hasOr {
		return nil, false
	}
	return append(branches, current), true
}

// tablesForShardingConditions 按 AND 语义合并精确时间、显式范围和 LIKE 前缀范围。
func tablesForShardingConditions(cfg ShardingConfig, values []time.Time, hasValues bool, rangeBounds timeRangeBounds, hasRange bool, likeBounds timeRangeBounds, hasLike bool) ([]string, bool, error) {
	var bounds timeRangeBounds
	hasBounds := false
	if hasRange {
		bounds = rangeBounds
		hasBounds = true
	}
	if hasLike {
		if hasBounds {
			bounds = intersectRangeBounds(bounds, likeBounds)
		} else {
			bounds = likeBounds
			hasBounds = true
		}
	}
	if hasValues {
		if hasBounds {
			values = filterTimesByBounds(values, bounds)
		}
		return tablesForTimes(cfg, values), true, nil
	}
	if hasBounds {
		tables, err := tablesForRangeBounds(cfg, bounds)
		return tables, true, err
	}
	return nil, false, nil
}

// filterTimesByBounds 保留满足完整范围条件的精确时间值。
func filterTimesByBounds(values []time.Time, bounds timeRangeBounds) []time.Time {
	out := make([]time.Time, 0, len(values))
	for _, value := range values {
		if !bounds.start.IsZero() && (value.Before(bounds.start) || (bounds.startExclusive && value.Equal(bounds.start))) {
			continue
		}
		if !bounds.end.IsZero() && (value.After(bounds.end) || (bounds.endExclusive && value.Equal(bounds.end))) {
			continue
		}
		out = append(out, value)
	}
	return out
}

// normalizeShardingExprs 在计算路由前遍历全部 WHERE 条件，归一化并校验所有分表字段参数。
// 路由选择可以只使用其中一部分条件，但不能因此遗漏后续条件的参数改写或错误。
func normalizeShardingExprs(exprs []clause.Expression, cfg ShardingConfig, key string) error {
	for index, expression := range exprs {
		switch expr := expression.(type) {
		case clause.Expr:
			parsed, ok := parseConditionSQL(expr.SQL)
			if !ok {
				if sqlMentionsColumn(expr.SQL, key) {
					return fmt.Errorf("gorm_sharding: unsupported sharding time expression")
				}
				continue
			}
			if err := normalizeVitessShardingExpr(parsed, expr.Vars, cfg, key); err != nil {
				return err
			}
		case clause.Eq:
			if !columnMatches(expr.Column, key) {
				continue
			}
			value, err := normalizeShardingClauseValue(expr.Value, cfg.Location)
			if err != nil {
				return err
			}
			expr.Value = value
			exprs[index] = expr
		case clause.Neq:
			if columnMatches(expr.Column, key) {
				return fmt.Errorf("gorm_sharding: unsupported sharding time expression")
			}
		case clause.Like:
			if columnMatches(expr.Column, key) {
				pattern, ok := expr.Value.(string)
				if !ok {
					return fmt.Errorf("gorm_sharding: unsupported sharding time LIKE pattern")
				}
				if _, _, err := parseShardingLikePrefix(pattern, cfg.likeTimeLocation()); err != nil {
					return fmt.Errorf("gorm_sharding: invalid sharding time LIKE pattern err:%w", err)
				}
			}
		case clause.IN:
			if !columnMatches(expr.Column, key) {
				continue
			}
			_, normalized, err := normalizeShardingClauseValues(expr.Values, cfg.Location)
			if err != nil {
				return err
			}
			values, ok := normalized.([]interface{})
			if !ok {
				return fmt.Errorf("gorm_sharding: unsupported sharding time expression")
			}
			expr.Values = values
			exprs[index] = expr
		case clause.Gt:
			if !columnMatches(expr.Column, key) {
				continue
			}
			value, err := normalizeShardingClauseValue(expr.Value, cfg.Location)
			if err != nil {
				return err
			}
			expr.Value = value
			exprs[index] = expr
		case clause.Gte:
			if !columnMatches(expr.Column, key) {
				continue
			}
			value, err := normalizeShardingClauseValue(expr.Value, cfg.Location)
			if err != nil {
				return err
			}
			expr.Value = value
			exprs[index] = expr
		case clause.Lt:
			if !columnMatches(expr.Column, key) {
				continue
			}
			value, err := normalizeShardingClauseValue(expr.Value, cfg.Location)
			if err != nil {
				return err
			}
			expr.Value = value
			exprs[index] = expr
		case clause.Lte:
			if !columnMatches(expr.Column, key) {
				continue
			}
			value, err := normalizeShardingClauseValue(expr.Value, cfg.Location)
			if err != nil {
				return err
			}
			expr.Value = value
			exprs[index] = expr
		case clause.AndConditions:
			if err := normalizeShardingExprs(expr.Exprs, cfg, key); err != nil {
				return err
			}
			exprs[index] = expr
		case clause.OrConditions:
			if err := normalizeShardingExprs(expr.Exprs, cfg, key); err != nil {
				return err
			}
			exprs[index] = expr
		case clause.NotConditions:
			if err := normalizeShardingExprs(expr.Exprs, cfg, key); err != nil {
				return err
			}
			exprs[index] = expr
		}
	}
	return nil
}

// normalizeVitessShardingExpr 归一化 Raw SQL 或 clause.Expr AST 中全部分表字段参数。
func normalizeVitessShardingExpr(expr sqlparser.Expr, vars []interface{}, cfg ShardingConfig, key string) error {
	switch node := expr.(type) {
	case *sqlparser.AndExpr:
		if err := normalizeVitessShardingExpr(node.Left, vars, cfg, key); err != nil {
			return err
		}
		return normalizeVitessShardingExpr(node.Right, vars, cfg, key)
	case *sqlparser.OrExpr:
		if err := normalizeVitessShardingExpr(node.Left, vars, cfg, key); err != nil {
			return err
		}
		return normalizeVitessShardingExpr(node.Right, vars, cfg, key)
	case *sqlparser.NotExpr:
		return normalizeVitessShardingExpr(node.Expr, vars, cfg, key)
	case *sqlparser.BetweenExpr:
		if !vitessColumnMatches(node.Left, key) {
			break
		}
		if _, err := timeFromVitessValue(node.From, vars, cfg.Location); err != nil {
			return err
		}
		_, err := timeFromVitessValue(node.To, vars, cfg.Location)
		return err
	case *sqlparser.ComparisonExpr:
		if !vitessColumnMatches(node.Left, key) {
			break
		}
		switch node.Operator {
		case sqlparser.EqualOp, sqlparser.InOp:
			_, _, err := timeValuesFromVitessValue(node.Right, vars, cfg.Location)
			return err
		case sqlparser.GreaterThanOp, sqlparser.GreaterEqualOp, sqlparser.LessThanOp, sqlparser.LessEqualOp:
			_, err := timeFromVitessValue(node.Right, vars, cfg.Location)
			return err
		case sqlparser.LikeOp:
			pattern, err := stringFromVitessValue(node.Right, vars)
			if err != nil {
				return err
			}
			_, _, err = parseShardingLikePrefix(pattern, cfg.likeTimeLocation())
			return err
		default:
			return fmt.Errorf("gorm_sharding: unsupported sharding time expression")
		}
	}
	if vitessExprReferencesColumn(expr, key) {
		return fmt.Errorf("gorm_sharding: unsupported sharding time expression")
	}
	return nil
}

// likeRangeBoundsFromExprs 识别 created_at LIKE ? 的连续日期前缀并转换为半开时间范围。
func likeRangeBoundsFromExprs(exprs []clause.Expression, cfg ShardingConfig, key string) (timeRangeBounds, bool, error) {
	if branches, hasOr := splitWhereOrBranches(exprs, false); hasOr {
		if len(branches) != 1 {
			return timeRangeBounds{}, false, nil
		}
		exprs = branches[0]
	}
	var bounds timeRangeBounds
	found := false
	for _, expression := range exprs {
		parsedBounds, matched, err := likeRangeBoundsFromExpression(expression, cfg, key)
		if err != nil {
			return timeRangeBounds{}, false, err
		}
		if !matched {
			continue
		}
		if found {
			bounds = intersectRangeBounds(bounds, parsedBounds)
		} else {
			bounds = parsedBounds
			found = true
		}
	}
	return bounds, found, nil
}

// likeRangeBoundsFromExpression 读取单个 GORM 条件中的 LIKE 前缀范围。
// OR 和 NOT 分支无法安全缩窄到单一 LIKE 范围，因此交给调用方按最近周期扫描。
func likeRangeBoundsFromExpression(expr clause.Expression, cfg ShardingConfig, key string) (timeRangeBounds, bool, error) {
	switch condition := expr.(type) {
	case clause.Like:
		if !columnMatches(condition.Column, key) {
			return timeRangeBounds{}, false, nil
		}
		pattern, ok := condition.Value.(string)
		if !ok {
			return timeRangeBounds{}, false, fmt.Errorf("gorm_sharding: unsupported sharding time LIKE pattern")
		}
		start, end, err := parseShardingLikePrefix(pattern, cfg.likeTimeLocation())
		if err != nil {
			return timeRangeBounds{}, false, fmt.Errorf("gorm_sharding: invalid sharding time LIKE pattern err:%w", err)
		}
		return timeRangeBounds{start: start, end: end, endExclusive: true}, true, nil
	case clause.Expr:
		parsed, ok := parseConditionSQL(condition.SQL)
		if !ok {
			return timeRangeBounds{}, false, nil
		}
		return likeRangeBoundsFromVitessExpr(parsed, condition.Vars, cfg, key)
	case clause.AndConditions:
		return likeRangeBoundsFromExprs(condition.Exprs, cfg, key)
	}
	return timeRangeBounds{}, false, nil
}

// timeFromReflect 从模型值里读取分表字段时间。
func timeFromReflect(v reflect.Value, s *schema.Schema, key string) (time.Time, bool) {
	if !v.IsValid() || s == nil {
		return time.Time{}, false
	}
	for v.Kind() == reflect.Ptr {
		if v.IsNil() {
			return time.Time{}, false
		}
		v = v.Elem()
	}

	if v.Kind() == reflect.Slice || v.Kind() == reflect.Array {
		if v.Len() == 0 {
			return time.Time{}, false
		}
		return valueTime(elemAt(v, 0), s, key)
	}
	return valueTime(v, s, key)
}

// timeFromExprs 从 GORM where 表达式中提取精确时间条件。
func timeFromExprs(exprs []clause.Expression, key string) (time.Time, bool) {
	cfg := ShardingConfig{Location: time.Local}
	for _, expr := range exprs {
		switch e := expr.(type) {
		case clause.Expr:
			// 支持 Where("created_at = ?", t) 以及 Where("created_at = ? AND name = ?", t, name)。
			if values, ok, err := timeValuesFromSQLExpr(e.SQL, e.Vars, cfg, key); err == nil && ok && len(values) > 0 {
				return values[0], true
			}
		case clause.Eq:
			if columnMatches(e.Column, key) {
				return asTime(e.Value)
			}
		case clause.AndConditions:
			if t, ok := timeFromExprs(e.Exprs, key); ok {
				return t, true
			}
		}
	}
	return time.Time{}, false
}

// timeValuesFromExprs 从 GORM where 表达式中提取精确时间值，支持 Eq、IN 和 OR 等值条件。
func timeValuesFromExprs(exprs []clause.Expression, cfg ShardingConfig, key string) ([]time.Time, bool, error) {
	if branches, hasOr := splitWhereOrBranches(exprs, false); hasOr {
		var values []time.Time
		for _, branch := range branches {
			part, matched, err := timeValuesFromExprs(branch, cfg, key)
			if err != nil || !matched {
				return nil, false, err
			}
			values = append(values, part...)
		}
		return values, true, nil
	}
	var out []time.Time
	found := false
	for index, expr := range exprs {
		var values []time.Time
		matched := false
		switch e := expr.(type) {
		case clause.Expr:
			parsedValues, ok, err := timeValuesFromSQLExpr(e.SQL, e.Vars, cfg, key)
			if err != nil {
				return nil, false, err
			}
			values, matched = parsedValues, ok
		case clause.Eq:
			if columnMatches(e.Column, key) {
				value, err := normalizeShardingClauseValue(e.Value, cfg.Location)
				if err != nil {
					return nil, false, err
				}
				e.Value = value
				exprs[index] = e
				values, matched = []time.Time{value}, true
			}
		case clause.IN:
			if columnMatches(e.Column, key) {
				parsedValues, normalized, err := normalizeShardingClauseValues(e.Values, cfg.Location)
				if err != nil {
					return nil, false, err
				}
				normalizedValues, ok := normalized.([]interface{})
				if !ok {
					return nil, false, fmt.Errorf("gorm_sharding: unsupported sharding time expression")
				}
				e.Values = normalizedValues
				exprs[index] = e
				values, matched = parsedValues, true
			}
		case clause.AndConditions:
			parsedValues, ok, err := timeValuesFromExprs(e.Exprs, cfg, key)
			if err != nil {
				return nil, false, err
			}
			if ok {
				exprs[index] = e
				values, matched = parsedValues, true
			}
		case clause.OrConditions:
			parsedValues, ok, err := timeValuesFromOrExprs(e.Exprs, cfg, key)
			if err != nil || !ok {
				return nil, false, err
			}
			exprs[index] = e
			values, matched = parsedValues, true
		}
		if !matched {
			continue
		}
		if !found {
			out = values
			found = true
			continue
		}
		out = intersectTimeValues(out, values)
	}
	if !found {
		return nil, false, nil
	}
	return out, true, nil
}

// timeValuesFromOrExprs 仅当 OR 的每个分支都能确定为精确时间集合时才返回并集。
func timeValuesFromOrExprs(exprs []clause.Expression, cfg ShardingConfig, key string) ([]time.Time, bool, error) {
	out := make([]time.Time, 0)
	for _, expr := range exprs {
		values, ok, err := timeValuesFromExprs([]clause.Expression{expr}, cfg, key)
		if err != nil {
			return nil, false, err
		}
		if !ok {
			return nil, false, nil
		}
		for _, value := range values {
			if !containsTime(out, value) {
				out = append(out, value)
			}
		}
	}
	return out, true, nil
}

// timeValuesFromSQLExpr 使用 Vitess AST 找出分表字段的等值或 IN 条件。
func timeValuesFromSQLExpr(sql string, vars []interface{}, cfg ShardingConfig, key string) ([]time.Time, bool, error) {
	expr, ok := parseConditionSQL(sql)
	if !ok {
		if sqlMentionsColumn(sql, key) {
			return nil, false, fmt.Errorf("gorm_sharding: unsupported sharding time expression")
		}
		return nil, false, nil
	}
	return timeValuesFromVitessExpr(expr, vars, cfg, key)
}

// timeRangeFromExprs 从 GORM where 表达式中提取时间范围条件。
func timeRangeFromExprs(exprs []clause.Expression, key string) (time.Time, time.Time, bool) {
	cfg := ShardingConfig{Location: time.Local}
	bounds, ok, err := timeRangeBoundsFromExprs(exprs, cfg, key)
	if err != nil {
		return time.Time{}, time.Time{}, false
	}
	if !ok {
		return time.Time{}, time.Time{}, false
	}
	return bounds.start, bounds.end, true
}

type timeRangeBounds struct {
	start          time.Time
	startExclusive bool
	end            time.Time
	endExclusive   bool
}

// timeRangeBoundsFromExprs 提取时间范围及上下界是否排除，供分表边界计算使用。
func timeRangeBoundsFromExprs(exprs []clause.Expression, cfg ShardingConfig, key string) (timeRangeBounds, bool, error) {
	bounds, found, err := collectRangeBounds(exprs, cfg, key)
	if err != nil {
		return timeRangeBounds{}, false, err
	}
	if !found || bounds.start.IsZero() || bounds.end.IsZero() {
		return timeRangeBounds{}, false, nil
	}
	return bounds, true, nil
}

// collectRangeBounds 收集表达式列表中的范围片段，并按 AND 语义取交集。
// 返回值允许只包含上界或下界，供调用方继续与其他 Where 表达式合并。
func collectRangeBounds(exprs []clause.Expression, cfg ShardingConfig, key string) (timeRangeBounds, bool, error) {
	if branches, hasOr := splitWhereOrBranches(exprs, false); hasOr {
		if len(branches) != 1 {
			return timeRangeBounds{}, false, nil
		}
		exprs = branches[0]
	}
	var bounds timeRangeBounds
	found := false
	for index, expr := range exprs {
		parsed, updated, ok, err := rangeBoundsFromExpression(expr, cfg, key)
		if err != nil {
			return timeRangeBounds{}, false, err
		}
		if !ok {
			continue
		}
		exprs[index] = updated
		if !found {
			bounds = parsed
			found = true
			continue
		}
		bounds = intersectRangeBounds(bounds, parsed)
	}
	return bounds, found, nil
}

// rangeBoundsFromExpression 读取单个 GORM 条件中的完整或部分范围边界。
func rangeBoundsFromExpression(expr clause.Expression, cfg ShardingConfig, key string) (timeRangeBounds, clause.Expression, bool, error) {
	switch e := expr.(type) {
	case clause.Expr:
		bounds, ok, err := timeRangeBoundsFromSQLExpr(e.SQL, e.Vars, cfg, key)
		return bounds, e, ok, err
	case clause.Gt, clause.Gte:
		var column interface{}
		var value interface{}
		exclusive := false
		switch condition := e.(type) {
		case clause.Gt:
			column, value, exclusive = condition.Column, condition.Value, true
		case clause.Gte:
			column, value = condition.Column, condition.Value
		}
		if columnMatches(column, key) {
			start, err := normalizeShardingClauseValue(value, cfg.Location)
			if err != nil {
				return timeRangeBounds{}, expr, false, err
			}
			switch condition := e.(type) {
			case clause.Gt:
				condition.Value = start
				return timeRangeBounds{start: start, startExclusive: exclusive}, condition, true, nil
			case clause.Gte:
				condition.Value = start
				return timeRangeBounds{start: start, startExclusive: exclusive}, condition, true, nil
			}
		}
	case clause.Lt, clause.Lte:
		var column interface{}
		var value interface{}
		exclusive := false
		switch condition := e.(type) {
		case clause.Lt:
			column, value, exclusive = condition.Column, condition.Value, true
		case clause.Lte:
			column, value = condition.Column, condition.Value
		}
		if columnMatches(column, key) {
			end, err := normalizeShardingClauseValue(value, cfg.Location)
			if err != nil {
				return timeRangeBounds{}, expr, false, err
			}
			switch condition := e.(type) {
			case clause.Lt:
				condition.Value = end
				return timeRangeBounds{end: end, endExclusive: exclusive}, condition, true, nil
			case clause.Lte:
				condition.Value = end
				return timeRangeBounds{end: end, endExclusive: exclusive}, condition, true, nil
			}
		}
	case clause.AndConditions:
		bounds, ok, err := collectRangeBounds(e.Exprs, cfg, key)
		return bounds, e, ok, err
	}
	return timeRangeBounds{}, expr, false, nil
}

// intersectRangeBounds 合并两个 AND 范围条件：下界取较晚值，上界取较早值，并保留开闭边界。
func intersectRangeBounds(left, right timeRangeBounds) timeRangeBounds {
	if !right.start.IsZero() && (left.start.IsZero() || right.start.After(left.start)) {
		left.start = right.start
		left.startExclusive = right.startExclusive
	} else if !right.start.IsZero() && right.start.Equal(left.start) {
		// 相同下界时，只要任一条件为 >，合并后也必须保持开区间。
		left.startExclusive = left.startExclusive || right.startExclusive
	}
	if !right.end.IsZero() {
		if left.end.IsZero() || right.end.Before(left.end) {
			left.end = right.end
			left.endExclusive = right.endExclusive
		} else if right.end.Equal(left.end) {
			left.endExclusive = left.endExclusive || right.endExclusive
		}
	}
	return left
}

// timeRangeFromSQLExpr 从字符串 where 条件中提取 BETWEEN 或上下界时间条件。
func timeRangeFromSQLExpr(sql string, vars []interface{}, key string) (time.Time, time.Time, bool) {
	cfg := ShardingConfig{Location: time.Local}
	bounds, ok, err := timeRangeBoundsFromSQLExpr(sql, vars, cfg, key)
	if err != nil {
		return time.Time{}, time.Time{}, false
	}
	if !ok {
		return time.Time{}, time.Time{}, false
	}
	return bounds.start, bounds.end, true
}

// timeRangeBoundsFromSQLExpr 使用 Vitess AST 从字符串条件中提取时间范围。
func timeRangeBoundsFromSQLExpr(sql string, vars []interface{}, cfg ShardingConfig, key string) (timeRangeBounds, bool, error) {
	expr, ok := parseConditionSQL(sql)
	if !ok {
		if sqlMentionsColumn(sql, key) {
			return timeRangeBounds{}, false, fmt.Errorf("gorm_sharding: unsupported sharding time expression")
		}
		return timeRangeBounds{}, false, nil
	}
	return timeRangeBoundsFromVitessExpr(expr, vars, cfg, key)
}

// parseConditionSQL 把 GORM 的字符串条件包装为 SELECT，再交给 Vitess 解析。
func parseConditionSQL(sql string) (sqlparser.Expr, bool) {
	// GORM 的 IN ? 会把时间切片作为一个参数传入，而 Vitess 要求列表参数带圆括号。
	// 字段识别仍完全依赖后续 Vitess AST，不使用字符串匹配分表字段。
	sql = inArgumentPattern.ReplaceAllString(sql, "IN (?)")
	stmt, err := sqlparser.NewTestParser().Parse("SELECT 1 WHERE " + sql)
	if err != nil {
		return nil, false
	}
	selectStmt, ok := stmt.(*sqlparser.Select)
	if !ok || selectStmt.Where == nil {
		return nil, false
	}
	return selectStmt.Where.Expr, true
}

// rawStatementTables 从 Raw SQL 的 WHERE AST 中计算精确目标分表。
// routed 为 false 表示条件不含可识别的分表字段，调用方可按默认最近表策略处理。
func rawStatementTables(stmt sqlparser.Statement, vars []interface{}, cfg ShardingConfig, key string) ([]string, bool, error) {
	var where *sqlparser.Where
	switch s := stmt.(type) {
	case *sqlparser.Select:
		where = s.Where
	case *sqlparser.Update:
		where = s.Where
	case *sqlparser.Delete:
		where = s.Where
	default:
		return nil, false, nil
	}
	if where == nil {
		return nil, false, nil
	}
	if err := normalizeVitessShardingExpr(where.Expr, vars, cfg, key); err != nil {
		return nil, false, err
	}
	return tablesFromVitessExpr(where.Expr, vars, cfg, key)
}

// tablesFromVitessExpr 分别路由有限 OR 分支，避免范围与等值混合时漏掉历史表。
func tablesFromVitessExpr(expr sqlparser.Expr, vars []interface{}, cfg ShardingConfig, key string) ([]string, bool, error) {
	if condition, ok := expr.(*sqlparser.OrExpr); ok {
		left, leftRouted, err := tablesFromVitessExpr(condition.Left, vars, cfg, key)
		if err != nil {
			return nil, false, err
		}
		right, rightRouted, err := tablesFromVitessExpr(condition.Right, vars, cfg, key)
		if err != nil || !leftRouted || !rightRouted {
			return nil, false, err
		}
		return unionRouteTables(left, right), true, nil
	}
	likeBounds, hasLike, err := likeRangeBoundsFromVitessExpr(expr, vars, cfg, key)
	if err != nil {
		return nil, false, err
	}
	values, hasValues, err := timeValuesFromVitessExpr(expr, vars, cfg, key)
	if err != nil {
		return nil, false, err
	}
	rangeBounds, hasRange, err := timeRangeBoundsFromVitessExpr(expr, vars, cfg, key)
	if err != nil {
		return nil, false, err
	}
	if hasRange && (rangeBounds.start.IsZero() || rangeBounds.end.IsZero()) {
		hasRange = false
	}
	if tables, ok, err := tablesForShardingConditions(cfg, values, hasValues, rangeBounds, hasRange, likeBounds, hasLike); ok || err != nil {
		return tables, ok, err
	}
	if condition, ok := expr.(*sqlparser.AndExpr); ok {
		left, routed, err := tablesFromVitessExpr(condition.Left, vars, cfg, key)
		if routed || err != nil {
			return left, routed, err
		}
		return tablesFromVitessExpr(condition.Right, vars, cfg, key)
	}
	// normalizeVitessShardingExpr 已拒绝非法或无法解释的分表字段表达式。
	// 合法但无法精确路由的条件由调用方退化为最近周期扫描。
	return nil, false, nil
}

// timeValuesFromVitessExpr 提取 AND/OR 组合中的精确分表时间。
// OR 任一分支无法化为精确时间时，调用方会按最近周期扫描；参数校验已由预处理完成。
func timeValuesFromVitessExpr(expr sqlparser.Expr, vars []interface{}, cfg ShardingConfig, key string) ([]time.Time, bool, error) {
	switch e := expr.(type) {
	case *sqlparser.AndExpr:
		left, leftOK, err := timeValuesFromVitessExpr(e.Left, vars, cfg, key)
		if err != nil {
			return nil, false, err
		}
		right, rightOK, err := timeValuesFromVitessExpr(e.Right, vars, cfg, key)
		if err != nil {
			return nil, false, err
		}
		if !leftOK {
			return right, rightOK, nil
		}
		if !rightOK {
			return left, true, nil
		}
		return intersectTimeValues(left, right), true, nil
	case *sqlparser.OrExpr:
		left, leftOK, err := timeValuesFromVitessExpr(e.Left, vars, cfg, key)
		if err != nil {
			return nil, false, err
		}
		right, rightOK, err := timeValuesFromVitessExpr(e.Right, vars, cfg, key)
		if err != nil {
			return nil, false, err
		}
		if !leftOK || !rightOK {
			return nil, false, nil
		}
		return append(left, right...), true, nil
	case *sqlparser.ComparisonExpr:
		if !vitessColumnMatches(e.Left, key) {
			return nil, false, nil
		}
		switch e.Operator {
		case sqlparser.EqualOp:
			return timeValuesFromVitessValue(e.Right, vars, cfg.Location)
		case sqlparser.InOp:
			return timeValuesFromVitessValue(e.Right, vars, cfg.Location)
		}
	}
	return nil, false, nil
}

// intersectTimeValues 返回两个精确时间集合在同一 AND 条件中的交集。
func intersectTimeValues(left, right []time.Time) []time.Time {
	out := make([]time.Time, 0)
	for _, candidate := range left {
		if containsTime(out, candidate) {
			continue
		}
		for _, other := range right {
			if candidate.Equal(other) {
				out = append(out, candidate)
				break
			}
		}
	}
	return out
}

func containsTime(values []time.Time, target time.Time) bool {
	for _, value := range values {
		if value.Equal(target) {
			return true
		}
	}
	return false
}

// timeRangeBoundsFromVitessExpr 仅接受 AND 组合的范围条件，避免 OR 条件被错误缩窄。
func timeRangeBoundsFromVitessExpr(expr sqlparser.Expr, vars []interface{}, cfg ShardingConfig, key string) (timeRangeBounds, bool, error) {
	switch e := expr.(type) {
	case *sqlparser.AndExpr:
		left, leftOK, err := timeRangeBoundsFromVitessExpr(e.Left, vars, cfg, key)
		if err != nil {
			return timeRangeBounds{}, false, err
		}
		right, rightOK, err := timeRangeBoundsFromVitessExpr(e.Right, vars, cfg, key)
		if err != nil {
			return timeRangeBounds{}, false, err
		}
		if !leftOK && !rightOK {
			return timeRangeBounds{}, false, nil
		}
		if !leftOK {
			return right, true, nil
		}
		if !rightOK {
			return left, true, nil
		}
		// AND 条件的下界取较晚值、上界取较早值，不能依赖条件书写顺序。
		if !right.start.IsZero() && (left.start.IsZero() || right.start.After(left.start)) {
			left.start = right.start
			left.startExclusive = right.startExclusive
		} else if !right.start.IsZero() && right.start.Equal(left.start) {
			// 相同下界时，只要任一条件为 >，合并后也必须保持开区间。
			left.startExclusive = left.startExclusive || right.startExclusive
		}
		if !right.end.IsZero() {
			if left.end.IsZero() || right.end.Before(left.end) {
				left.end = right.end
				left.endExclusive = right.endExclusive
			} else if right.end.Equal(left.end) {
				// 相同上界时，只要任一条件为 <，合并后也必须保持开区间。
				left.endExclusive = left.endExclusive || right.endExclusive
			}
		}
		return left, true, nil
	case *sqlparser.BetweenExpr:
		if !e.IsBetween || !vitessColumnMatches(e.Left, key) {
			return timeRangeBounds{}, false, nil
		}
		start, err := timeFromVitessValue(e.From, vars, cfg.Location)
		if err != nil {
			return timeRangeBounds{}, false, err
		}
		end, err := timeFromVitessValue(e.To, vars, cfg.Location)
		if err != nil {
			return timeRangeBounds{}, false, err
		}
		return timeRangeBounds{start: start, end: end}, true, nil
	case *sqlparser.ComparisonExpr:
		if !vitessColumnMatches(e.Left, key) {
			return timeRangeBounds{}, false, nil
		}
		switch e.Operator {
		case sqlparser.GreaterThanOp, sqlparser.GreaterEqualOp, sqlparser.LessThanOp, sqlparser.LessEqualOp:
		default:
			return timeRangeBounds{}, false, nil
		}
		value, err := timeFromVitessValue(e.Right, vars, cfg.Location)
		if err != nil {
			return timeRangeBounds{}, false, err
		}
		switch e.Operator {
		case sqlparser.GreaterThanOp:
			return timeRangeBounds{start: value, startExclusive: true}, true, nil
		case sqlparser.GreaterEqualOp:
			return timeRangeBounds{start: value}, true, nil
		case sqlparser.LessThanOp:
			return timeRangeBounds{end: value, endExclusive: true}, true, nil
		case sqlparser.LessEqualOp:
			return timeRangeBounds{end: value}, true, nil
		}
	}
	return timeRangeBounds{}, false, nil
}

// vitessColumnMatches 判断 Vitess AST 中的列是否等于分表字段。
func vitessColumnMatches(expr sqlparser.Expr, key string) bool {
	column, ok := expr.(*sqlparser.ColName)
	return ok && scopedColumnMatches(column.Name.String(), column.Qualifier.Name.String(), key)
}

// likeRangeBoundsFromVitessExpr 提取分表字段 LIKE 连续日期前缀。
func likeRangeBoundsFromVitessExpr(expr sqlparser.Expr, vars []interface{}, cfg ShardingConfig, key string) (timeRangeBounds, bool, error) {
	switch e := expr.(type) {
	case *sqlparser.AndExpr:
		left, leftOK, err := likeRangeBoundsFromVitessExpr(e.Left, vars, cfg, key)
		if err != nil {
			return timeRangeBounds{}, false, err
		}
		right, rightOK, err := likeRangeBoundsFromVitessExpr(e.Right, vars, cfg, key)
		if err != nil {
			return timeRangeBounds{}, false, err
		}
		if !leftOK {
			return right, rightOK, nil
		}
		if !rightOK {
			return left, true, nil
		}
		return intersectRangeBounds(left, right), true, nil
	case *sqlparser.ComparisonExpr:
		if !vitessColumnMatches(e.Left, key) {
			return timeRangeBounds{}, false, nil
		}
		if e.Operator != sqlparser.LikeOp {
			return timeRangeBounds{}, false, nil
		}
		pattern, err := stringFromVitessValue(e.Right, vars)
		if err != nil {
			return timeRangeBounds{}, false, err
		}
		start, end, err := parseShardingLikePrefix(pattern, cfg.likeTimeLocation())
		if err != nil {
			return timeRangeBounds{}, false, err
		}
		return timeRangeBounds{start: start, end: end, endExclusive: true}, true, nil
	}
	return timeRangeBounds{}, false, nil
}

// timeValuesFromVitessValue 从 AST 值表达式中读取一个或多个绑定时间参数。
func timeValuesFromVitessValue(expr sqlparser.Expr, vars []interface{}, location *time.Location) ([]time.Time, bool, error) {
	if argument, ok := expr.(*sqlparser.Argument); ok {
		if index, ok := vitessArgumentIndex(argument, len(vars)); ok {
			values, normalized, err := normalizeShardingClauseValues(vars[index], location)
			if err != nil {
				return nil, false, err
			}
			vars[index] = normalized
			return values, true, nil
		}
		return nil, false, fmt.Errorf("gorm_sharding: unsupported sharding time expression")
	}
	if value, err := timeFromVitessValue(expr, vars, location); err == nil {
		return []time.Time{value}, true, nil
	} else if !isUnsupportedVitessValue(expr) {
		return nil, false, err
	}
	tuple, ok := expr.(sqlparser.ValTuple)
	if !ok {
		if isInlineLiteral(expr) {
			return nil, false, fmt.Errorf("gorm_sharding: inline sharding time literal is not supported")
		}
		return nil, false, fmt.Errorf("gorm_sharding: unsupported sharding time expression")
	}
	out := make([]time.Time, 0, len(tuple))
	for _, item := range tuple {
		values, ok, err := timeValuesFromVitessValue(item, vars, location)
		if err != nil {
			return nil, false, err
		}
		if !ok {
			return nil, false, fmt.Errorf("gorm_sharding: unsupported sharding time expression")
		}
		out = append(out, values...)
	}
	return out, len(out) > 0, nil
}

// timeFromVitessValue 根据 Vitess 自动生成的 v1、v2 占位符读取 GORM 参数。
func timeFromVitessValue(expr sqlparser.Expr, vars []interface{}, location *time.Location) (time.Time, error) {
	argument, ok := expr.(*sqlparser.Argument)
	if !ok {
		if isInlineLiteral(expr) {
			return time.Time{}, fmt.Errorf("gorm_sharding: inline sharding time literal is not supported")
		}
		return time.Time{}, fmt.Errorf("gorm_sharding: unsupported sharding time expression")
	}
	index, ok := vitessArgumentIndex(argument, len(vars))
	if !ok {
		return time.Time{}, fmt.Errorf("gorm_sharding: unsupported sharding time expression")
	}
	value, err := normalizeShardingClauseValue(vars[index], location)
	if err != nil {
		return time.Time{}, err
	}
	vars[index] = value
	return value, nil
}

// vitessArgumentIndex 把 Vitess 自动生成的 v1、v2 占位符转换为 GORM 参数下标。
func vitessArgumentIndex(argument *sqlparser.Argument, length int) (int, bool) {
	if !strings.HasPrefix(argument.Name, "v") {
		return 0, false
	}
	index, err := strconv.Atoi(strings.TrimPrefix(argument.Name, "v"))
	if err != nil || index <= 0 || index > length {
		return 0, false
	}
	return index - 1, true
}

// normalizeShardingClauseValue 只用于已经确认属于 ShardingKey 的条件参数。
func normalizeShardingClauseValue(value interface{}, location *time.Location) (time.Time, error) {
	return parseShardingTime(value, effectiveShardingLocation(location))
}

// normalizeShardingClauseValues 处理 ShardingKey 的 IN 参数，支持单个切片或数组参数。
func normalizeShardingClauseValues(value interface{}, location *time.Location) ([]time.Time, interface{}, error) {
	if at, err := normalizeShardingClauseValue(value, location); err == nil {
		return []time.Time{at}, at, nil
	}
	rv := reflect.ValueOf(value)
	if !rv.IsValid() {
		return nil, nil, fmt.Errorf("gorm_sharding: sharding time must be time.Time or supported string")
	}
	for rv.Kind() == reflect.Ptr {
		if rv.IsNil() {
			return nil, nil, fmt.Errorf("gorm_sharding: sharding time must be time.Time or supported string")
		}
		rv = rv.Elem()
	}
	if rv.Kind() != reflect.Slice && rv.Kind() != reflect.Array {
		return nil, nil, fmt.Errorf("gorm_sharding: sharding time must be time.Time or supported string")
	}
	values := make([]time.Time, 0, rv.Len())
	normalized := make([]interface{}, 0, rv.Len())
	for i := 0; i < rv.Len(); i++ {
		at, err := normalizeShardingClauseValue(rv.Index(i).Interface(), location)
		if err != nil {
			return nil, nil, err
		}
		values = append(values, at)
		normalized = append(normalized, at)
	}
	return values, normalized, nil
}

// stringFromVitessValue 读取 LIKE 的绑定字符串；内联 LIKE 字面量同样拒绝。
func stringFromVitessValue(expr sqlparser.Expr, vars []interface{}) (string, error) {
	argument, ok := expr.(*sqlparser.Argument)
	if !ok {
		if isInlineLiteral(expr) {
			return "", fmt.Errorf("gorm_sharding: inline sharding time literal is not supported")
		}
		return "", fmt.Errorf("gorm_sharding: unsupported sharding time expression")
	}
	index, ok := vitessArgumentIndex(argument, len(vars))
	if !ok {
		return "", fmt.Errorf("gorm_sharding: unsupported sharding time expression")
	}
	pattern, ok := vars[index].(string)
	if !ok {
		return "", fmt.Errorf("gorm_sharding: unsupported sharding time LIKE pattern")
	}
	return pattern, nil
}

func effectiveShardingLocation(location *time.Location) *time.Location {
	if location == nil {
		return time.Local
	}
	return location
}

func isInlineLiteral(expr sqlparser.Expr) bool {
	_, ok := expr.(*sqlparser.Literal)
	return ok
}

func isUnsupportedVitessValue(expr sqlparser.Expr) bool {
	if _, ok := expr.(sqlparser.ValTuple); ok {
		return true
	}
	return isInlineLiteral(expr)
}

func vitessExprReferencesColumn(expr sqlparser.Expr, key string) bool {
	found := false
	_ = sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
		switch node.(type) {
		case *sqlparser.Subquery, *sqlparser.DerivedTable:
			// 子查询拥有自己的字段作用域，同名列不等于当前模型的分表字段。
			return false, nil
		}
		column, ok := node.(*sqlparser.ColName)
		if ok && vitessColumnMatches(column, key) {
			found = true
			return false, nil
		}
		return true, nil
	}, expr)
	return found
}

func sqlMentionsColumn(sql, key string) bool {
	if sqlExprReferencesColumn(sql, key) {
		return true
	}
	return strings.Contains(strings.ToLower(sql), strings.ToLower(key))
}

// columnMatches 判断 GORM 条件里的列名是否等于分表字段。
func columnMatches(column interface{}, key string) bool {
	switch c := column.(type) {
	case clause.Column:
		table := c.Table
		if table == "" {
			table = columnQualifier(c.Name)
		}
		return scopedColumnMatches(c.Name, table, key)
	case string:
		return scopedColumnMatches(c, columnQualifier(c), key)
	}
	return false
}

// scopedColumnMatches 允许未限定列和当前表别名，不把其他表的同名列当作分表字段。
func scopedColumnMatches(name, table, key string) bool {
	// MySQL 列名不区分大小写；表名和别名仍按各自作用域精确匹配。
	if !strings.EqualFold(normalizeColumnName(name), normalizeColumnName(key)) {
		return false
	}
	owner := columnQualifier(key)
	return owner == "" || table == "" || table == owner || table == clause.CurrentTable
}

func columnQualifier(column string) string {
	index := strings.LastIndex(column, ".")
	if index < 0 {
		return ""
	}
	owner := strings.TrimSpace(column[:index])
	if strings.HasPrefix(owner, "`") && strings.HasSuffix(owner, "`") {
		return strings.ReplaceAll(owner[1:len(owner)-1], "``", "`")
	}
	return normalizeColumnName(owner)
}

// asTime 判断输入值是否是非零 time.Time。
func asTime(v interface{}) (time.Time, bool) {
	t, ok := v.(time.Time)
	return t, ok && !t.IsZero()
}

// asTimes 从单个 time.Time 或 time.Time 切片中提取非零分表时间。
func asTimes(v interface{}) ([]time.Time, bool) {
	if t, ok := asTime(v); ok {
		return []time.Time{t}, true
	}
	rv := reflect.ValueOf(v)
	if !rv.IsValid() {
		return nil, false
	}
	for rv.Kind() == reflect.Ptr {
		if rv.IsNil() {
			return nil, false
		}
		rv = rv.Elem()
	}
	if rv.Kind() != reflect.Slice && rv.Kind() != reflect.Array {
		return nil, false
	}
	out := make([]time.Time, 0, rv.Len())
	for i := 0; i < rv.Len(); i++ {
		if t, ok := asTime(rv.Index(i).Interface()); ok {
			out = append(out, t)
		}
	}
	if len(out) == 0 {
		return nil, false
	}
	return out, true
}

// tablesForTimes 根据一组精确时间计算分表列表，并去重保序。
func tablesForTimes(cfg ShardingConfig, values []time.Time) []string {
	out := make([]string, 0, len(values))
	seen := make(map[string]struct{})
	for _, value := range values {
		table := cfg.tableName(value)
		if _, ok := seen[table]; ok {
			continue
		}
		seen[table] = struct{}{}
		out = append(out, table)
	}
	return out
}

// columnCandidates 返回字符串 where 中可能出现的分表字段写法。
func columnCandidates(key string) []string {
	key = strings.ToLower(normalizeColumnName(key))
	return []string{
		key,
		"`" + key + "`",
		"." + key,
		".`" + key + "`",
	}
}

// tablesForRangeBounds 返回显式时间范围内的全部真实分表。
func tablesForRangeBounds(cfg ShardingConfig, bounds timeRangeBounds) ([]string, error) {
	start, end := cfg.shardTime(bounds.start), cfg.shardTime(bounds.end)
	if end.Before(start) || (end.Equal(start) && (bounds.startExclusive || bounds.endExclusive)) {
		// 原始 WHERE 条件必定为空集，不能交换边界后扫描无关的历史分表。
		return nil, nil
	}
	if bounds.endExclusive && cfg.tableName(end) != cfg.tableName(end.Add(-time.Nanosecond)) {
		// 上界恰好位于下一个分片起点时，该分片不属于 [start, end)。
		end = end.Add(-time.Nanosecond)
	}
	if end.Before(start) {
		// 排他上界跨越分片边界时会回退一个纳秒；回退后也可能形成空集。
		return nil, nil
	}
	out := make([]string, 0)
	seen := make(map[string]struct{})
	cursor := end
	startTable := cfg.tableName(start)
	// MaxScanTables 只限制无完整时间条件的扫描，不能截断业务明确请求的范围。
	for !cursor.Before(start) || cfg.tableName(cursor) == startTable {
		table := cfg.tableName(cursor)
		if _, ok := seen[table]; !ok {
			out = append(out, table)
			seen[table] = struct{}{}
		}
		// 已经包含起始分片后立即停止；比较具体时间会在半开区间中多退一张表。
		if table == startTable {
			break
		}
		// 从结束时间往前推，直到起始周期；策略负责返回前一个周期。
		previous := cfg.Strategy.Prev(cursor)
		if !previous.Before(cursor) {
			// 自定义策略必须让时间严格递减，否则显式范围可能永远无法结束。
			return nil, fmt.Errorf("gorm_sharding: strategy Prev must return an earlier time")
		}
		cursor = previous
	}
	return out, nil
}
