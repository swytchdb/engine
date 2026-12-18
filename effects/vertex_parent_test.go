package effects

import "testing"

func TestBindExplorationEndsWithResidency(t *testing.T) {
	p := newVertexPool()

	tip := Tip{7, 1}
	if err := p.Put(tip, residentCutEffect(tip)); err != nil {
		t.Fatal(err)
	}

	v := p.getVertex(tip)
	v.explored.Store(true)
	p.decrefChainNode(logicalAddress("k"), tip)
	p.drainReclaim()

	if p.vertexBytes.Load() != 0 || p.EntryCount() != 0 {
		t.Fatal("reclamation retained vertex memory")
	}

	if err := p.Put(tip, residentCutEffect(tip)); err != nil {
		t.Fatal(err)
	}

	if p.getVertex(tip).explored.Load() {
		t.Fatal("new residency inherited exploration")
	}
}
