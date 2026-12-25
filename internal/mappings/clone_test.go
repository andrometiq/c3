package mappings

import (
	"fmt"
	"reflect"
	"testing"
	"time"
)

func TestClone_DeepCopyIsolatesMutations(t *testing.T) {
	original := &MappingsFile{
		SchemaVersion: 1,
		Channels: map[string]ChannelConfig{
			"telegram": {
				BotToken: "tok",
				Groups: map[string]GroupConfig{
					"main": {ChatID: -100, Title: "Main"},
				},
				Topics: []Topic{{ChatID: -100, TopicID: 1, Name: "a"}},
			},
		},
		Mappings: map[string]Mapping{
			"/home/u/proj": {Channel: "telegram", ChatID: -100, TopicID: 1, CreatedAt: time.Now()},
		},
		Plugins: map[string]map[string]any{
			"stt": {"enabled": true},
		},
	}

	clone := original.Clone()

	// Mutate every nested container in the clone; verify original unchanged.
	clone.Channels["telegram"] = ChannelConfig{BotToken: "tampered"}
	clone.Channels["new"] = ChannelConfig{BotToken: "added-after-clone"}
	clone.Mappings["/home/u/proj"] = Mapping{Name: "tampered"}
	clone.Mappings["/new"] = Mapping{Name: "added-after-clone"}
	clone.Plugins["stt"]["enabled"] = false

	if got := original.Channels["telegram"].BotToken; got != "tok" {
		t.Errorf("clone leak: original.Channels[telegram].BotToken = %q, want tok", got)
	}
	if _, ok := original.Channels["new"]; ok {
		t.Error("clone leak: original.Channels has post-clone insertion 'new'")
	}
	if got := original.Mappings["/home/u/proj"].ChatID; got != -100 {
		t.Errorf("clone leak: original.Mappings[/home/u/proj].ChatID = %d, want -100", got)
	}
	if _, ok := original.Mappings["/new"]; ok {
		t.Error("clone leak: original.Mappings has post-clone insertion '/new'")
	}
	if got := original.Plugins["stt"]["enabled"]; got != true {
		t.Errorf("clone leak: original.Plugins[stt][enabled] = %v, want true", got)
	}

	// Topics slice: mutating clone's slice must not touch original.
	clone.Channels["telegram"] = ChannelConfig{
		Topics: []Topic{{ChatID: 999, TopicID: 999}},
	}
	if got := original.Channels["telegram"].Topics[0].ChatID; got != -100 {
		t.Errorf("topics slice leak: got %d, want -100", got)
	}
}

func TestClone_AllFields(t *testing.T) {
	var orig MappingsFile
	n := 0
	fillValue(t, reflect.ValueOf(&orig).Elem(), &n)

	clone := orig.Clone()
	if !reflect.DeepEqual(clone, &orig) {
		t.Fatalf("Clone mismatch:\ngot  %+v\nwant %+v", clone, &orig)
	}
	assertNoSharedRefs(t, "MappingsFile", reflect.ValueOf(&orig), reflect.ValueOf(clone))
}

func fillValue(t *testing.T, v reflect.Value, n *int) {
	t.Helper()
	if v.Type() == reflect.TypeOf(time.Time{}) {
		*n++
		v.Set(reflect.ValueOf(time.Date(2026, 1, 2, 3, 4, *n, 0, time.UTC)))
		return
	}
	switch v.Kind() {
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		*n++
		v.SetInt(int64(*n))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		*n++
		v.SetUint(uint64(*n))
	case reflect.String:
		*n++
		v.SetString(fmt.Sprintf("v%d", *n))
	case reflect.Interface:
		if v.NumMethod() != 0 {
			t.Fatalf("unsupported interface type %s", v.Type())
		}
		*n++
		v.Set(reflect.ValueOf(fmt.Sprintf("v%d", *n)))
	case reflect.Pointer:
		p := reflect.New(v.Type().Elem())
		fillValue(t, p.Elem(), n)
		v.Set(p)
	case reflect.Slice:
		s := reflect.MakeSlice(v.Type(), 1, 1)
		fillValue(t, s.Index(0), n)
		v.Set(s)
	case reflect.Map:
		m := reflect.MakeMap(v.Type())
		k := reflect.New(v.Type().Key()).Elem()
		fillValue(t, k, n)
		elem := reflect.New(v.Type().Elem()).Elem()
		fillValue(t, elem, n)
		m.SetMapIndex(k, elem)
		v.Set(m)
	case reflect.Struct:
		for i := range v.NumField() {
			if f := v.Type().Field(i); !f.IsExported() {
				t.Fatalf("unexported field %s.%s", v.Type(), f.Name)
			}
			fillValue(t, v.Field(i), n)
		}
	default:
		t.Fatalf("unsupported kind %s (%s)", v.Kind(), v.Type())
	}
}

func assertNoSharedRefs(t *testing.T, path string, a, b reflect.Value) {
	t.Helper()
	if a.Type() == reflect.TypeOf(time.Time{}) {
		return
	}
	switch a.Kind() {
	case reflect.Pointer:
		if a.IsNil() || b.IsNil() {
			return
		}
		if a.Pointer() == b.Pointer() {
			t.Errorf("%s shares pointer with original", path)
			return
		}
		assertNoSharedRefs(t, path, a.Elem(), b.Elem())
	case reflect.Map:
		if a.IsNil() || b.IsNil() {
			return
		}
		if a.Pointer() == b.Pointer() {
			t.Errorf("%s shares map with original", path)
			return
		}
		for iter := a.MapRange(); iter.Next(); {
			assertNoSharedRefs(t, fmt.Sprintf("%s[%v]", path, iter.Key().Interface()), iter.Value(), b.MapIndex(iter.Key()))
		}
	case reflect.Slice:
		if a.IsNil() || b.IsNil() || a.Len() == 0 || b.Len() == 0 {
			return
		}
		if a.Pointer() == b.Pointer() {
			t.Errorf("%s shares slice with original", path)
			return
		}
		for i := range a.Len() {
			assertNoSharedRefs(t, fmt.Sprintf("%s[%d]", path, i), a.Index(i), b.Index(i))
		}
	case reflect.Struct:
		for i := range a.NumField() {
			if f := a.Type().Field(i); f.IsExported() {
				assertNoSharedRefs(t, path+"."+f.Name, a.Field(i), b.Field(i))
			}
		}
	case reflect.Interface:
		if !a.IsNil() && !b.IsNil() {
			assertNoSharedRefs(t, path, a.Elem(), b.Elem())
		}
	}
}

func TestClone_NilSafe(t *testing.T) {
	var mf *MappingsFile
	if got := mf.Clone(); got != nil {
		t.Errorf("nil.Clone() = %v, want nil", got)
	}
	empty := &MappingsFile{SchemaVersion: 1}
	clone := empty.Clone()
	if !reflect.DeepEqual(clone, empty) {
		t.Errorf("empty.Clone() = %+v, want %+v", clone, empty)
	}
}
