package hooks

import (
	"slices"
	"testing"
)

func TestReset(t *testing.T) {
	var filter Filter[string]
	filter.Add(20, "c")
	filter.Add(10, "a")
	filter.Add(10, "b")

	var order []string

	filter.Run(func(s string) { order = append(order, s) })

	if !slices.Equal(order, []string{"a", "b", "c"}) {
		t.Fatal(order)
	}

	apply := func() string {
		return filter.Apply("initial", func(s, current string) string { return current + s })
	}
	if got := apply(); got != "initialabc" {
		t.Fatal(got)
	}

	filter.Reset()
	filter.Run(func(string) { t.Fatal("invoked a cleared handler") })

	if got := apply(); got != "initial" {
		t.Fatal(got)
	}

	filter.Add(5, "d")

	if got := apply(); got != "initiald" {
		t.Fatal(got)
	}
}
