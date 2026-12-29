package effects

import "testing"

func TestBindExplorationEndsWithResidency(t *testing.T) {
	p := &Engine{}

	tip := Tip{7, 1}
	if err := p.putFixture(tip, residentCutEffect(tip)); err != nil {
		t.Fatal(err)
	}

	v := p.vertex(logicalAddress("k"), tip)
	v.MarkExplored()
	p.detach(logicalAddress("k"), tip)

	if p.vertexBytes.Load() != 0 || p.VertexCount() != 0 {
		t.Fatal("reclamation retained vertex memory")
	}

	if err := p.putFixture(tip, residentCutEffect(tip)); err != nil {
		t.Fatal(err)
	}

	if p.vertex(logicalAddress("k"), tip).Explored() {
		t.Fatal("new residency inherited exploration")
	}
}

func (p *Engine) lookupHits() uint64 {
	hits, _, _ := p.DAGStats()

	return hits
}
