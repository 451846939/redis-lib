package redisfuncs

import (
	"fmt"
	"reflect"
)

/*
选择器 & 标签工具：
- FieldTag[T](func(*T) any) string
- 自动类型推断（数字=TypeNum，其他=TypeStr）
- 条件构造：EQ/NE/GT/GE/LT/LE/EX/NEX
- 写入构造：Set / Incr
- SetFromStruct: 结构转 HSET 列表（仅非零值；忽略 `redis:"-"`）
*/

func FieldTag[T any](sel func(*T) any) string {
	var zero T
	rv := reflect.ValueOf(&zero).Elem()
	got := reflect.ValueOf(sel(&zero))
	if got.Kind() != reflect.Ptr {
		panic("selector must return pointer to field")
	}
	ptr := got.Pointer()

	rt := rv.Type()
	for i := 0; i < rt.NumField(); i++ {
		fv := rv.Field(i)
		if !fv.CanAddr() {
			continue
		}
		if fv.Addr().Pointer() == ptr {
			tag := rt.Field(i).Tag.Get("redis")
			if tag == "" || tag == "-" {
				panic(fmt.Sprintf("field %s missing `redis` tag", rt.Field(i).Name))
			}
			return tag
		}
	}
	panic("selector didn't match any field")
}

func fieldTagAndType[T any](sel func(*T) any) (string, ValType) {
	var zero T
	rv := reflect.ValueOf(&zero).Elem()
	got := reflect.ValueOf(sel(&zero))
	if got.Kind() != reflect.Ptr {
		panic("selector must return pointer to field")
	}
	ptr := got.Pointer()

	rt := rv.Type()
	for i := 0; i < rt.NumField(); i++ {
		sf := rt.Field(i)
		fv := rv.Field(i)
		if !fv.CanAddr() {
			continue
		}
		if fv.Addr().Pointer() == ptr {
			tag := sf.Tag.Get("redis")
			if tag == "" || tag == "-" {
				panic(fmt.Sprintf("field %s missing `redis` tag", sf.Name))
			}
			typ := TypeStr
			switch fv.Kind() {
			case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
				reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
				reflect.Float32, reflect.Float64:
				typ = TypeNum
			}
			return tag, typ
		}
	}
	panic("selector didn't match any field")
}

func stringify(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case []byte:
		return string(t)
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return fmt.Sprintf("%d", rv.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return fmt.Sprintf("%d", rv.Uint())
	case reflect.Float32, reflect.Float64:
		return fmt.Sprintf("%v", rv.Float())
	case reflect.Bool:
		if rv.Bool() {
			return "1"
		}
		return "0"
	default:
		return fmt.Sprintf("%v", v)
	}
}

/*********** 条件 DSL ***********/

func condAutoType[T any](op Op, sel func(*T) any, val any) Condition {
	tag, vt := fieldTagAndType[T](sel)
	return Condition{Field: tag, Value: stringify(val), Op: op, Type: vt}
}

func EQ[T any](sel func(*T) any, val any) Condition { return condAutoType[T](OpEQ, sel, val) }
func NE[T any](sel func(*T) any, val any) Condition { return condAutoType[T](OpNE, sel, val) }
func GT[T any](sel func(*T) any, val any) Condition { return condAutoType[T](OpGT, sel, val) }
func GE[T any](sel func(*T) any, val any) Condition { return condAutoType[T](OpGE, sel, val) }
func LT[T any](sel func(*T) any, val any) Condition { return condAutoType[T](OpLT, sel, val) }
func LE[T any](sel func(*T) any, val any) Condition { return condAutoType[T](OpLE, sel, val) }

func EX[T any](sel func(*T) any) Condition {
	tag, _ := fieldTagAndType[T](sel)
	return Condition{Field: tag, Value: "", Op: OpEX, Type: TypeStr}
}
func NEX[T any](sel func(*T) any) Condition {
	tag, _ := fieldTagAndType[T](sel)
	return Condition{Field: tag, Value: "", Op: OpNEX, Type: TypeStr}
}

/*********** 写入 DSL ***********/

func Set[T any](sel func(*T) any, v any) FieldValue {
	tag, _ := fieldTagAndType[T](sel)
	return FieldValue{Field: tag, Value: stringify(v)}
}

func Incr[T any](sel func(*T) any, delta int64) FieldDelta {
	tag, _ := fieldTagAndType[T](sel)
	return FieldDelta{Field: tag, Delta: delta}
}

/*********** Struct → HSET Pairs ***********/

func SetFromStruct(v any) []FieldValue {
	rv := reflect.ValueOf(v)
	if rv.Kind() == reflect.Ptr {
		rv = rv.Elem()
	}
	rt := rv.Type()
	out := make([]FieldValue, 0, rt.NumField())
	for i := 0; i < rt.NumField(); i++ {
		sf := rt.Field(i)
		tag := sf.Tag.Get("redis")
		if tag == "" || tag == "-" {
			continue
		}
		fv := rv.Field(i)
		// 只写“非零值”
		if isZeroValue(fv) {
			continue
		}
		out = append(out, FieldValue{Field: tag, Value: stringify(fv.Interface())})
	}
	return out
}

func isZeroValue(v reflect.Value) bool {
	switch v.Kind() {
	case reflect.String:
		return v.Len() == 0
	case reflect.Bool:
		return !v.Bool()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return v.Int() == 0
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return v.Uint() == 0
	case reflect.Float32, reflect.Float64:
		return v.Float() == 0
	case reflect.Slice, reflect.Array, reflect.Map:
		return v.Len() == 0
	case reflect.Interface, reflect.Ptr:
		return v.IsNil()
	default:
		zero := reflect.Zero(v.Type())
		return reflect.DeepEqual(v.Interface(), zero.Interface())
	}
}
