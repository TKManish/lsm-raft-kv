package replica

import (
	"testing"
	"time"
)

func TestReadsDoNotAddEntriesToTheLog(t *testing.T) {
	c := newTestCluster(t, 3)
	clerk := c.clerk()
	if err := clerk.Put([]byte("name"), []byte("manish")); err != nil {
		t.Fatal(err)
	}
	leader := c.leader()
	before := c.replica(leader).Node().Status().LastIndex
	for round := 0; round < 200; round++ {
		value, found, err := clerk.Get([]byte("name"))
		if err != nil || !found || string(value) != "manish" {
			t.Fatalf("round %d: got %q found=%v err=%v", round, value, found, err)
		}
	}
	after := c.replica(c.leader()).Node().Status().LastIndex
	if after != before {
		t.Fatalf("log grew from %d to %d entries during 200 reads", before, after)
	}
}

func TestReadSeesAWriteThatJustFinished(t *testing.T) {
	c := newTestCluster(t, 3)
	clerk := c.clerk()
	for round := 0; round < 100; round++ {
		want := []byte{byte('a' + round%26), byte('0' + round%10)}
		if err := clerk.Put([]byte("key"), want); err != nil {
			t.Fatal(err)
		}
		got, found, err := clerk.Get([]byte("key"))
		if err != nil || !found || string(got) != string(want) {
			t.Fatalf("round %d: wrote %q, read %q found=%v err=%v", round, want, got, found, err)
		}
	}
}

func TestIsolatedLeaderDoesNotServeAStaleRead(t *testing.T) {
	c := newTestCluster(t, 3)
	if err := c.clerk().Put([]byte("price"), []byte("old")); err != nil {
		t.Fatal(err)
	}
	stale := c.leader()
	c.network.Isolate(stale, c.size)

	var others []Server
	for id := 0; id < c.size; id++ {
		if id != stale {
			others = append(others, serverAt{cluster: c, id: id})
		}
	}
	majority := NewClerk(others, 900, 20*time.Second)
	if err := majority.Put([]byte("price"), []byte("new")); err != nil {
		t.Fatal(err)
	}

	result, err := c.replica(stale).Execute(Command{Kind: KindGet, Client: 901, Sequence: 1, Key: []byte("price")})
	if err == nil {
		t.Fatalf("the cut-off leader answered %q instead of refusing", result.Value)
	}

	c.network.Heal()
	value, found, err := c.clerk().Get([]byte("price"))
	if err != nil || !found || string(value) != "new" {
		t.Fatalf("after healing read %q found=%v err=%v, want new", value, found, err)
	}
}
