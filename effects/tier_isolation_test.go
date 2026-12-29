package effects

import "testing"

func TestTierRestartPublishesOnlyReachableEvidence(t *testing.T) {
	dir := t.TempDir()
	e := durableTestEngine(t, dir)
	durableSet(t, e, "k", "published")

	c := e.NewContext()
	if err := c.Emit(scalarSet("k", "pending")); err != nil {
		t.Fatal(err)
	}

	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	e = durableTestEngine(t, dir)
	if got := durableValue(t, e, "k"); got != "published" {
		t.Fatal(got)
	}

}
