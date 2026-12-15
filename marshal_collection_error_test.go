//go:build all || unit
// +build all unit

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package gocql

import (
	"errors"
	"strings"
	"testing"
)

var errCassgo146Sentinel = errors.New("sentinel marshal failure")

type cassgo146FailingMarshaler struct{}

func (cassgo146FailingMarshaler) MarshalCQL(TypeInfo) ([]byte, error) {
	return nil, errCassgo146Sentinel
}

func TestMarshalCollectionErrorContext(t *testing.T) {
	id := UUID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	setUUID := CollectionType{typ: TypeSet, Elem: uuidType{}}
	listUUID := CollectionType{typ: TypeList, Elem: uuidType{}}
	listSetUUID := CollectionType{typ: TypeList, Elem: setUUID}
	setInt := CollectionType{typ: TypeSet, Elem: intTypeInfo{}}
	mapTextUUID := CollectionType{typ: TypeMap, Key: varcharLikeTypeInfo{typ: TypeVarchar}, Elem: uuidType{}}
	mapUUIDInt := CollectionType{typ: TypeMap, Key: uuidType{}, Elem: intTypeInfo{}}

	const uuidElemErr = "can not marshal uint8 into UUID. Accepted types: UUID, [16]byte, string, UnsetValue."

	tests := []struct {
		name  string
		info  TypeInfo
		value interface{}
		want  string
	}{
		{
			name:  "single UUID into set",
			info:  setUUID,
			value: id,
			want:  "can not marshal gocql.UUID into set<uuid>: " + uuidElemErr,
		},
		{
			name:  "single UUID into list",
			info:  listUUID,
			value: id,
			want:  "can not marshal gocql.UUID into list<uuid>: " + uuidElemErr,
		},
		{
			name:  "pointer to UUID into set",
			info:  setUUID,
			value: &id,
			want:  "can not marshal gocql.UUID into set<uuid>: " + uuidElemErr,
		},
		{
			name:  "[16]byte into set",
			info:  setUUID,
			value: [16]byte(id),
			want:  "can not marshal [16]uint8 into set<uuid>: " + uuidElemErr,
		},
		{
			name:  "[]byte into set",
			info:  setUUID,
			value: id[:],
			want:  "can not marshal []uint8 into set<uuid>: " + uuidElemErr,
		},
		{
			name:  "set given as map[int]struct{} reports the map type once",
			info:  setUUID,
			value: map[int]struct{}{1: {}},
			want:  "can not marshal map[int]struct {} into set<uuid>: can not marshal int into UUID. Accepted types: UUID, [16]byte, string, UnsetValue.",
		},
		{
			name:  "nested collection reports every level",
			info:  listSetUUID,
			value: []interface{}{id},
			want:  "can not marshal []interface {} into list<set<uuid>>: can not marshal gocql.UUID into set<uuid>: " + uuidElemErr,
		},
		{
			name:  "map value",
			info:  mapTextUUID,
			value: map[string]interface{}{"a": 3},
			want:  "can not marshal map[string]interface {} into map<varchar, uuid>: invalid map value: can not marshal int into UUID. Accepted types: UUID, [16]byte, string, UnsetValue.",
		},
		{
			name:  "map key",
			info:  mapUUIDInt,
			value: map[int]int{3: 1},
			want:  "can not marshal map[int]int into map<uuid, int>: invalid map key: can not marshal int into UUID. Accepted types: UUID, [16]byte, string, UnsetValue.",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Marshal(tt.info, tt.value)
			if err == nil {
				t.Fatal("expected an error, got nil")
			}
			if err.Error() != tt.want {
				t.Errorf("unexpected error\n got: %s\nwant: %s", err, tt.want)
			}
			if _, ok := err.(MarshalError); !ok {
				t.Errorf("expected error type MarshalError, got %T", err)
			}
		})
	}

	t.Run("element error that is a MarshalError stays a MarshalError", func(t *testing.T) {
		_, err := Marshal(setInt, []string{"a"})
		if err == nil {
			t.Fatal("expected an error, got nil")
		}
		if _, ok := err.(MarshalError); !ok {
			t.Errorf("expected error type MarshalError, got %T", err)
		}
	})
}

func TestMarshalCollectionErrorKeepsNonMarshalErrors(t *testing.T) {
	setUUID := CollectionType{typ: TypeSet, Elem: uuidType{}}
	mapUUIDInt := CollectionType{typ: TypeMap, Key: uuidType{}, Elem: intTypeInfo{}}
	mapIntUUID := CollectionType{typ: TypeMap, Key: intTypeInfo{}, Elem: uuidType{}}

	tests := []struct {
		name  string
		info  TypeInfo
		value interface{}
		want  string
	}{
		{
			name:  "list/set element",
			info:  setUUID,
			value: []interface{}{"zzzz"},
			want:  `can not marshal []interface {} into set<uuid>: invalid UUID "zzzz"`,
		},
		{
			name:  "map key",
			info:  mapUUIDInt,
			value: map[string]int{"not-a-uuid": 1},
			want:  `can not marshal map[string]int into map<uuid, int>: invalid map key: invalid UUID "not-a-uuid"`,
		},
		{
			name:  "map value",
			info:  mapIntUUID,
			value: map[int]string{1: "not-a-uuid"},
			want:  `can not marshal map[int]string into map<int, uuid>: invalid map value: invalid UUID "not-a-uuid"`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Marshal(tt.info, tt.value)
			if err == nil {
				t.Fatal("expected an error, got nil")
			}
			if err.Error() != tt.want {
				t.Errorf("unexpected error\n got: %s\nwant: %s", err, tt.want)
			}
			if _, ok := err.(MarshalError); ok {
				t.Errorf("a non-MarshalError cause must not be turned into a MarshalError")
			}
		})
	}

	t.Run("errors.Is sees the original error from a custom Marshaler", func(t *testing.T) {
		_, err := Marshal(setUUID, []interface{}{cassgo146FailingMarshaler{}})
		if err == nil {
			t.Fatal("expected an error, got nil")
		}
		if !errors.Is(err, errCassgo146Sentinel) {
			t.Errorf("expected errors.Is to find the sentinel, got %v (%T)", err, err)
		}
		want := "can not marshal []interface {} into set<uuid>: sentinel marshal failure"
		if err.Error() != want {
			t.Errorf("unexpected error\n got: %s\nwant: %s", err, want)
		}
	})
}

func TestMarshalCollectionSuccessUnchanged(t *testing.T) {
	id := UUID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	setUUID := CollectionType{typ: TypeSet, Elem: uuidType{}}

	fromSlice, err := Marshal(setUUID, []UUID{id})
	if err != nil {
		t.Fatal(err)
	}
	fromMap, err := Marshal(setUUID, map[UUID]struct{}{id: {}})
	if err != nil {
		t.Fatal(err)
	}
	if string(fromSlice) != string(fromMap) {
		t.Errorf("set from slice %x differs from set from map %x", fromSlice, fromMap)
	}
	want := append([]byte{0, 0, 0, 1, 0, 0, 0, 16}, id[:]...)
	if string(fromSlice) != string(want) {
		t.Errorf("got %x, want %x", fromSlice, want)
	}
}

// The type information a Session builds from a real schema must also produce a
// readable CQL type in the message.
func TestMarshalCollectionErrorWithRegisteredTypes(t *testing.T) {
	id := UUID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}

	tests := []struct {
		cql   string
		value interface{}
		want  string
	}{
		{"set<uuid>", id, "can not marshal gocql.UUID into set<uuid>: can not marshal uint8 into UUID. Accepted types: UUID, [16]byte, string, UnsetValue."},
		{"list<frozen<set<timeuuid>>>", []interface{}{3}, "can not marshal []interface {} into list<set<timeuuid>>: can not marshal int into collection. Accepted types: slice, array, map[]struct."},
		{"map<text, uuid>", map[string]int{"a": 1}, "can not marshal map[string]int into map<text, uuid>: invalid map value: can not marshal int into UUID. Accepted types: UUID, [16]byte, string, UnsetValue."},
	}
	for _, tt := range tests {
		t.Run(tt.cql, func(t *testing.T) {
			info, err := GlobalTypes.typeInfoFromString(protoVersion4, tt.cql)
			if err != nil {
				t.Fatal(err)
			}
			_, err = Marshal(info, tt.value)
			if err == nil {
				t.Fatal("expected an error, got nil")
			}
			if err.Error() != tt.want {
				t.Errorf("unexpected error\n got: %s\nwant: %s", err, tt.want)
			}
		})
	}
}

// cassgo146CustomType is a user-registered custom TypeInfo that does not
// implement fmt.Stringer.
type cassgo146CustomType struct{}

func (cassgo146CustomType) Type() Type                          { return TypeCustom }
func (cassgo146CustomType) Version() byte                       { return protoVersion4 }
func (cassgo146CustomType) Custom() string                      { return "org.example.MyType" }
func (cassgo146CustomType) Zero() interface{}                   { return nil }
func (cassgo146CustomType) Marshal(interface{}) ([]byte, error) { return nil, nil }
func (cassgo146CustomType) Unmarshal([]byte, interface{}) error { return nil }

// cassgo146CustomStringType is a user-registered custom TypeInfo that does
// implement fmt.Stringer.
type cassgo146CustomStringType struct{ cassgo146CustomType }

func (cassgo146CustomStringType) String() string { return "mytype" }

func TestCQLTypeString(t *testing.T) {
	typeFromCQL := func(cql string) TypeInfo {
		t.Helper()
		info, err := GlobalTypes.typeInfoFromString(protoVersion4, cql)
		if err != nil {
			t.Fatalf("typeInfoFromString(%q): %v", cql, err)
		}
		return info
	}

	tests := []struct {
		name string
		info TypeInfo
		want string
	}{
		{"ascii", varcharLikeTypeInfo{typ: TypeAscii}, "ascii"},
		{"bigint", bigIntLikeTypeInfo{typ: TypeBigInt}, "bigint"},
		{"blob", varcharLikeTypeInfo{typ: TypeBlob}, "blob"},
		{"boolean", booleanTypeInfo{}, "boolean"},
		{"counter", bigIntLikeTypeInfo{typ: TypeCounter}, "counter"},
		{"date", dateTypeInfo{}, "date"},
		{"decimal", decimalTypeInfo{}, "decimal"},
		{"double", doubleTypeInfo{}, "double"},
		{"duration", durationTypeInfo{}, "duration"},
		{"float", floatTypeInfo{}, "float"},
		{"inet", inetType{}, "inet"},
		{"int", intTypeInfo{}, "int"},
		{"smallint", smallIntTypeInfo{}, "smallint"},
		{"text", varcharLikeTypeInfo{typ: TypeText}, "text"},
		{"time", timeTypeInfo{}, "time"},
		{"timestamp", timestampTypeInfo{}, "timestamp"},
		{"timeuuid", timeUUIDType{}, "timeuuid"},
		{"tinyint", tinyIntTypeInfo{}, "tinyint"},
		{"uuid", uuidType{}, "uuid"},
		{"varchar", varcharLikeTypeInfo{typ: TypeVarchar}, "varchar"},
		{"varint", varintTypeInfo{}, "varint"},
		{"list", CollectionType{typ: TypeList, Elem: uuidType{}}, "list<uuid>"},
		{"set", CollectionType{typ: TypeSet, Elem: intTypeInfo{}}, "set<int>"},
		{"map", CollectionType{typ: TypeMap, Key: varcharLikeTypeInfo{typ: TypeText}, Elem: uuidType{}}, "map<text, uuid>"},
		{"nested collections", CollectionType{typ: TypeList, Elem: CollectionType{typ: TypeSet, Elem: timeUUIDType{}}}, "list<set<timeuuid>>"},
		{"vector", typeFromCQL("vector<float, 3>"), "vector<float, 3>"},
		{"tuple", typeFromCQL("tuple<int, text>"), "tuple<int, text>"},
		{"list of tuples", typeFromCQL("list<tuple<int, text>>"), "list<tuple<int, text>>"},
		{"map with vector values", typeFromCQL("map<text, vector<double, 2>>"), "map<text, vector<double, 2>>"},
		{"UDT", UDTTypeInfo{Keyspace: "ks", Name: "address"}, "address"},
		{"collection with an unexpected kind", CollectionType{typ: TypeInt}, "unknown"},
		{"custom type with String()", cassgo146CustomStringType{}, "mytype"},
		// Known limitation: a custom TypeInfo without String() falls back to %v,
		// which prints "{}". Only reachable with a user-registered custom type.
		{"custom type without String()", cassgo146CustomType{}, "{}"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := cqlTypeString(tt.info); got != tt.want {
				t.Errorf("cqlTypeString(%T) = %q, want %q", tt.info, got, tt.want)
			}
		})
	}
}

// Every registered simple type must be printed by its registered CQL name.
// If a simple type is added later but cqlTypeString is not updated, the new
// type falls through to the default branch and this test fails.
func TestCQLTypeStringRegisteredSimpleTypes(t *testing.T) {
	if len(GlobalTypes.simples) == 0 {
		t.Fatal("no registered simple types")
	}
	for typ, info := range GlobalTypes.simples {
		var names []string
		for name, registered := range GlobalTypes.byString {
			if registered == typ && name == strings.ToLower(name) && !strings.HasSuffix(name, "type") {
				names = append(names, name)
			}
		}
		if len(names) != 1 {
			t.Errorf("type %#x: expected exactly one registered CQL name, got %v", int(typ), names)
			continue
		}
		if got := cqlTypeString(info); got != names[0] {
			t.Errorf("cqlTypeString(%T) = %q, want registered name %q", info, got, names[0])
		}
	}
}
