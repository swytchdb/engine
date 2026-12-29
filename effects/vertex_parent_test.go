package effects

import "testing"

func TestBindExplorationEndsWithResidency(t *testing.T) {
	p := newHistory()

	tip := Tip{7, 1}
	if err := p.Put(tip, residentCutEffect(tip)); err != nil {
		t.Fatal(err)
	}

	v := p.vertex(tip)
	v.MarkExplored()
	p.detach(logicalAddress("k"), tip)

	if p.ResidentBytes() != 0 || p.EntryCount() != 0 {
		t.Fatal("reclamation retained vertex memory")
	}

	if err := p.Put(tip, residentCutEffect(tip)); err != nil {
		t.Fatal(err)
	}

	if p.vertex(tip).Explored() {
		t.Fatal("new residency inherited exploration")
	}
}

func (p *History) lookupHits() uint64 {
	hits, _, _ := p.Stats()

	return hits
}
