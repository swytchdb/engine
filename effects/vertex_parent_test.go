package effects

import "testing"

func TestBindExplorationEndsWithResidency(t *testing.T) {
	p := newVertexPool()

	tip := Tip{7, 1}
	if err := p.Put(tip, residentCutEffect(tip)); err != nil {
		t.Fatal(err)
	}

	v := p.GetVertex(tip)
	v.MarkExplored()
	p.DecrefChainNode(logicalAddress("k"), tip)
	p.DrainReclaim()

	if p.ResidentBytes() != 0 || p.EntryCount() != 0 {
		t.Fatal("reclamation retained vertex memory")
	}

	if err := p.Put(tip, residentCutEffect(tip)); err != nil {
		t.Fatal(err)
	}

	if p.GetVertex(tip).Explored() {
		t.Fatal("new residency inherited exploration")
	}
}

func (p *VertexPool) lookupHits() uint64 {
	hits, _, _ := p.Stats()

	return hits
}
