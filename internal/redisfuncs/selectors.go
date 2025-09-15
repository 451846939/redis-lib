package redisfuncs

import (
	"fmt"
	"reflect"
	"unsafe"
)

// FieldTag 从“字段选择器”推导出 redis tag
func FieldTag[T any](sel func(*T) any) (fieldTag string) {
	var zero T
	rv := reflect.ValueOf(&zero).Elem()
	rt := rv.Type()

	// 拿到选择器返回的“该字段的指针”
	ptr := reflect.ValueOf(sel(&zero))
	if ptr.Kind() != reflect.Ptr {
		panic("selector must return a *field")
	}
	want := unsafe.Pointer(ptr.Pointer())

	// 在 zero 上逐字段比对地址，命中即返回 tag
	for i := 0; i < rv.NumField(); i++ {
		fi := rv.Field(i)
		if !fi.CanAddr() {
			continue
		}
		if unsafe.Pointer(fi.Addr().Pointer()) == want {
			tag := rt.Field(i).Tag.Get("redis")
			if tag == "" || tag == "-" {
				panic("field has no redis tag")
			}
			return tag
		}
	}
	panic("selector did not point to a field of T")
}

// ===== 条件/更新构造（基于 selector） =====

func EQ[T any](sel func(*T) any, v any) Condition {
	tag := FieldTag[T](sel)
	return Condition{Field: tag, Op: OpEQ, Value: fmt.Sprintf("%v", v), Type: guessType(v)}
}
func NE[T any](sel func(*T) any, v any) Condition {
	tag := FieldTag[T](sel)
	return Condition{Field: tag, Op: OpNE, Value: fmt.Sprintf("%v", v), Type: guessType(v)}
}
func GT[T any](sel func(*T) any, v any) Condition {
	tag := FieldTag[T](sel)
	return Condition{Field: tag, Op: OpGT, Value: fmt.Sprintf("%v", v), Type: TypeNum}
}
func GE[T any](sel func(*T) any, v any) Condition {
	tag := FieldTag[T](sel)
	return Condition{Field: tag, Op: OpGE, Value: fmt.Sprintf("%v", v), Type: TypeNum}
}
func LT[T any](sel func(*T) any, v any) Condition {
	tag := FieldTag[T](sel)
	return Condition{Field: tag, Op: OpLT, Value: fmt.Sprintf("%v", v), Type: TypeNum}
}
func LE[T any](sel func(*T) any, v any) Condition {
	tag := FieldTag[T](sel)
	return Condition{Field: tag, Op: OpLE, Value: fmt.Sprintf("%v", v), Type: TypeNum}
}
func EX[T any](sel func(*T) any) Condition {
	tag := FieldTag[T](sel)
	return Condition{Field: tag, Op: OpEX, Value: "", Type: TypeStr}
}
func NEX[T any](sel func(*T) any) Condition {
	tag := FieldTag[T](sel)
	return Condition{Field: tag, Op: OpNEX, Value: "", Type: TypeStr}
}

func Set[T any](sel func(*T) any, v any) FieldValue {
	tag := FieldTag[T](sel)
	return FieldValue{Field: tag, Value: fmt.Sprintf("%v", v)}
}
func Incr[T any](sel func(*T) any, delta int64) FieldDelta {
	tag := FieldTag[T](sel)
	return FieldDelta{Field: tag, Delta: delta}
}

// 从 struct 非零值批量构造 HSET 列表（忽略 redis:"-"）
func SetFromStruct(v any) []FieldValue {
	rv := reflect.ValueOf(v)
	if rv.Kind() == reflect.Pointer {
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
		if isZero(fv) {
			continue
		}
		out = append(out, FieldValue{Field: tag, Value: fmt.Sprintf("%v", fv.Interface())})
	}
	return out
}

func isZero(v reflect.Value) bool {
	switch v.Kind() {
	case reflect.String:
		return v.Len() == 0
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return v.Int() == 0
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return v.Uint() == 0
	case reflect.Bool:
		return !v.Bool()
	case reflect.Pointer, reflect.Interface, reflect.Map, reflect.Slice:
		return v.IsNil()
	}
	z := reflect.Zero(v.Type())
	return reflect.DeepEqual(v.Interface(), z.Interface())
}

func guessType(v any) ValType {
	switch v.(type) {
	case int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64,
		float32, float64:
		return TypeNum
	default:
		return TypeStr
	}
}
