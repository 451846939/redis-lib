package redisfuncs

import (
	"testing"
)

type _PG struct {
	Status    string `redis:"status"`
	UpdatedAt int64  `redis:"updated_at"`
	ClaimID   string `redis:"claim_id"`
}

func TestFieldTagAndBuilders(t *testing.T) {
	tagStatus := FieldTag[_PG](func(p *_PG) any { return &p.Status })
	if tagStatus != "status" {
		t.Fatalf("want status, got %s", tagStatus)
	}
	cond := EQ[_PG](func(p *_PG) any { return &p.Status }, "matching")
	if cond.Field != "status" || cond.Op != OpEQ || cond.Value != "matching" {
		t.Fatalf("bad cond: %#v", cond)
	}
	set := Set[_PG](func(p *_PG) any { return &p.UpdatedAt }, 123)
	if set.Field != "updated_at" || set.Value != "123" {
		t.Fatalf("bad set: %#v", set)
	}
}

type pg4sel struct {
	Status    string `redis:"status"`
	UpdatedAt int64  `redis:"updated_at"`
	ClaimID   string `redis:"claim_id"`
	PartyID   string `redis:"party_id"`
	Unused    string `redis:"-"`
}

func TestSelectors(t *testing.T) {
	tag := FieldTag[pg4sel](func(p *pg4sel) any { return &p.Status })
	if tag != "status" {
		t.Fatalf("want status, got %s", tag)
	}

	c1 := EQ[pg4sel](func(p *pg4sel) any { return &p.Status }, "matching")
	if c1.Field != "status" || c1.Op != OpEQ || c1.Value != "matching" {
		t.Fatalf("bad EQ: %#v", c1)
	}

	c2 := NEX[pg4sel](func(p *pg4sel) any { return &p.ClaimID })
	if c2.Field != "claim_id" || c2.Op != OpNEX {
		t.Fatalf("bad NEX: %#v", c2)
	}

	s1 := Set[pg4sel](func(p *pg4sel) any { return &p.PartyID }, "A")
	if s1.Field != "party_id" || s1.Value != "A" {
		t.Fatalf("bad Set: %#v", s1)
	}

	inc := Incr[pg4sel](func(p *pg4sel) any { return &p.UpdatedAt }, 3)
	if inc.Field != "updated_at" || inc.Delta != 3 {
		t.Fatalf("bad Incr: %#v", inc)
	}

	kv := SetFromStruct(pg4sel{Status: "matching", UpdatedAt: 123})
	if len(kv) != 2 {
		t.Fatalf("setfromstruct want 2, got %d", len(kv))
	}
}
