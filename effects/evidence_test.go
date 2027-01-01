/*
 * Copyright 2026 Swytch Labs BV
 *
 * This file is part of Swytch.
 *
 * Swytch is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of
 * the License, or (at your option) any later version.
 *
 * Swytch is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with Swytch. If not, see <https://www.gnu.org/licenses/>.
 *
 * Additional permissions under GNU AGPL version 3 section 7 apply to
 * this file. See the NOTICE.md file distributed with this source code
 * for the current set of additional permissions.
 */

package effects

import (
	"context"
	"sync"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func evidenceSnapshot(key string, refs ...Tip) *pb.Effect {
	return &pb.Effect{Key: []byte(key), IKey: []byte(logicalAddress(key)), Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{Evidence: &pb.BindEvidence{Deps: toPbRefs(refs)}}}}
}

func bindEvidenceSnapshot(key string, proof *pb.BindEvidence) *pb.Effect {
	return &pb.Effect{Key: []byte(key), Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{Evidence: proof}}}
}

// closureBind fixtures have one layer of data records per bind. Describe
// the stored package explicitly, including any non-candidate connectors.
func storedBindEvidence(t *testing.T, log *snapshotLog, candidates []Tip, connectors ...Tip) *pb.BindEvidence {
	t.Helper()

	proof := &pb.BindEvidence{Binds: toPbRefs(candidates), Deps: toPbRefs(connectors)}
	for _, group := range [][]Tip{candidates, connectors} {
		for _, tip := range group {
			bind, ok := log.engine.residentEffect(tip)
			if !ok || bind.GetTxnBind() == nil {
				t.Fatalf("missing fixture bind %v", tip)
			}

			proof.Deps = append(proof.Deps, bind.GetDeps()...)
		}
	}

	return proof
}

func TestSnapshotEvidenceReconstructsPriorityChainWithoutLabels(t *testing.T) {
	log := newSnapshotLog()
	source := newSnapshotEngine(log)

	t.Cleanup(func() { _ = source.Close() })

	c := closureBind(log, "C", 0, []string{"bc"}, nil)
	b := closureBind(log, "B", 1, []string{"winner", "bc"}, nil)
	a := closureBind(log, "A", 2, []string{"winner"}, nil)
	// Unrelated history is available at the sender but is not proof.
	unrelated := log.putEffect(scalarSet("bc", "not part of the proof"))

	aProof := storedBindEvidence(t, log, []Tip{a, b, c})
	snapshot := bindEvidenceSnapshot("winner", aProof)
	snapshot.Deps = toPbRefs([]Tip{a})
	owner := log.putEffect(snapshot)

	snapshot, _ = source.residentEffect(owner)

	data, err := source.MarshalEffect(snapshot)
	if err != nil {
		t.Fatal(err)
	}

	fresh := newTestEngine(nil)

	t.Cleanup(func() { _ = fresh.Close() })
	preSubscribe(fresh, "winner")

	if _, err := fresh.HandleRemote(BuildOffsetNotify(source.nodeID, owner, snapshot, data, nil)); err != nil {
		t.Fatal(err)
	}

	got, err := fresh.GetSnapshots(context.Background(), []string{"winner"})
	if err != nil || len(got) != 1 || string(got[0].GetScalar().GetRaw()) != "A" {
		t.Fatalf("fresh-node reconstruction=%v err=%v, want A", got, err)
	}

	if _, ok := fresh.subscription(logicalAddress("bc")); ok {
		t.Fatal("proof evaluation subscribed to another key")
	}

	if _, ok := fresh.residentEffect(unrelated); ok {
		t.Fatal("proof package included unrelated key history")
	}

	stored, _ := fresh.residentEffect(owner)

	verdicts, err := fresh.proofVerdicts(owner, stored)
	if err != nil || verdicts["A"].verdict != pb.Verdict_WON || verdicts["B"].verdict != pb.Verdict_LOST || verdicts["C"].verdict != pb.Verdict_WON {
		t.Fatalf("derived verdicts=%v err=%v", verdicts, err)
	}

	fresh.dropFixtureDAG(logicalAddress("winner"), fresh.index.LoadData("winner"))

	if fresh.VertexCount() != 0 {
		t.Fatal("reclaiming the final proof owner leaked evidence")
	}
}

func TestSnapshotEvidenceOwnership(t *testing.T) {
	p := &Engine{}

	proof, first, second := Tip{1, 1}, Tip{1, 2}, Tip{1, 3}
	if err := p.putFixture(proof, residentScalarSet("foreign", "proof")); err != nil {
		t.Fatal(err)
	}

	for _, tip := range []Tip{first, second, first} {
		if err := p.putFixture(tip, evidenceSnapshot("k", proof, proof)); err != nil {
			t.Fatal(err)
		}
	}

	held := p.fixtureVertex(first)
	p.detach(logicalAddress("foreign"), proof)

	if len(held.proof) != 1 || held.proof[proof] == nil || p.fixtureVertex(second).proof[proof] == nil {
		t.Fatal("each snapshot must retain its evidence")
	}

	p.detach(logicalAddress("k"), first)
	p.detach(logicalAddress("k"), second)

	if held.proof[proof] == nil {
		t.Fatal("reader lost proof")
	}

	if p.VertexCount() != 0 || p.vertexBytes.Load() != 0 {
		t.Fatal("snapshot reclamation leaked its proof or accounting")
	}
}

func TestSnapshotEvidenceMissingMemberRollsBack(t *testing.T) {
	p := &Engine{}

	proof, missing, owner := Tip{1, 1}, Tip{1, 2}, Tip{1, 3}
	if err := p.putFixture(proof, residentScalarSet("foreign", "proof")); err != nil {
		t.Fatal(err)
	}

	if err := p.putFixture(owner, evidenceSnapshot("k", proof, missing)); err == nil {
		t.Fatal("published snapshot with missing evidence")
	}

	p.detach(logicalAddress("foreign"), proof)

	if p.VertexCount() != 0 {
		t.Fatal("failed evidence installation retained partial ownership")
	}
}

func TestSnapshotEvidencePackage(t *testing.T) {
	source := &Engine{}
	proof, previous, owner := Tip{1, 1}, Tip{1, 2}, Tip{1, 3}
	// This unavailable ordinary dependency must never be fetched merely
	// because the proof package includes this vertex.
	payload := residentScalarSet("foreign", "proof")

	payload.Deps = toPbRefs([]Tip{{99, 99}})
	if err := source.putFixture(proof, payload); err != nil {
		t.Fatal(err)
	}

	prior := evidenceSnapshot("foreign", proof)

	snapshot := evidenceSnapshot("k", previous, proof)
	supplyRecords(t, source, Effects{previous: prior, proof: payload})

	data, err := source.MarshalEffect(snapshot)
	if err != nil {
		t.Fatal(err)
	}

	decoded := &pb.Effect{}
	if err := UnmarshalEffect(data, decoded); err != nil {
		t.Fatal(err)
	}

	if len(decoded.GetEvidencePackage()) != 2 {
		t.Fatalf("package has %d records, want shared proof once", len(decoded.GetEvidencePackage()))
	}

	e := newTestEngine(nil)

	t.Cleanup(func() { _ = e.Close() })
	preSubscribe(e, "k")

	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			if err := e.InstallCloudTips("k", []Tip{owner}, []CloudEffect{{Tip: owner, Eff: decoded}}); err != nil {
				t.Error(err)
			}
		})
	}

	wg.Wait()

	stored, _ := e.residentEffect(owner)
	if stored == nil || len(stored.GetEvidencePackage()) != 2 {
		t.Fatal("owner lost its proof package")
	}

	if _, complete, err := e.closeIngestedFrontier(logicalAddress("k"), []Tip{owner}); err != nil || !complete {
		t.Fatalf("closure tried to reconstruct the foreign proof: complete=%t err=%v", complete, err)
	}

	if _, subscribed := e.subscription(logicalAddress("foreign")); subscribed {
		t.Fatal("receiving proof subscribed to the foreign key")
	}

	if records := e.fixtureVertex(owner).proof; len(records) != 2 || records[proof] == nil || records[previous] == nil {
		t.Fatal("missing or duplicate proof")
	}

	e.detach(logicalAddress("k"), owner)

	if e.VertexCount() != 0 {
		t.Fatal("nested proof leaked after owner reclamation")
	}
}

func TestSnapshotEvidenceSupportingBindIsNotCandidate(t *testing.T) {
	log := newSnapshotLog()
	e := newSnapshotEngine(log)

	t.Cleanup(func() { _ = e.Close() })

	old := closureBind(log, "old", 1, []string{"k"}, nil)

	connector := closureBind(log, "connector", 0, []string{"k"}, map[string]Tip{"k": old})
	current := closureBind(log, "current", 2, []string{"k"}, map[string]Tip{"k": connector})

	proof := storedBindEvidence(t, log, []Tip{old, current}, connector)
	owner := log.putEffect(bindEvidenceSnapshot("k", proof))
	eff, _ := e.residentEffect(owner)

	data, err := e.MarshalEffect(eff)
	if err != nil {
		t.Fatal(err)
	}

	fresh := newSnapshotEngine(nil)

	t.Cleanup(func() { _ = fresh.Close() })

	wire := &pb.Effect{}
	if err := UnmarshalEffect(data, wire); err != nil {
		t.Fatal(err)
	}

	if err := fresh.putFixture(owner, wire); err != nil {
		t.Fatal(err)
	}

	stored, _ := fresh.residentEffect(owner)

	verdicts, err := fresh.proofVerdicts(owner, stored)
	if err != nil {
		t.Fatal(err)
	}

	if len(verdicts) != 2 || verdicts["old"].verdict != pb.Verdict_WON || verdicts["current"].verdict != pb.Verdict_WON {
		t.Fatalf("ordered proof binds must both win, connector must not be evaluated: %v", verdicts)
	}

	if fresh.fixtureVertex(owner).proof[connector] == nil {
		t.Fatal("proof omitted connecting ancestry")
	}
}

func TestSnapshotEvidenceMalformedPackageRollsBack(t *testing.T) {
	p := &Engine{}
	member, nested, owner := Tip{1, 1}, Tip{1, 2}, Tip{1, 3}

	data, err := MarshalEffect(scalarSet("foreign", "proof"))
	if err != nil {
		t.Fatal(err)
	}

	broken, err := MarshalEffect(evidenceSnapshot("foreign", member, Tip{99, 99}))
	if err != nil {
		t.Fatal(err)
	}

	eff := evidenceSnapshot("k", nested)

	eff.EvidencePackage = []*pb.EvidenceRecord{
		{Ref: toPbRef(member), EffectData: data},
		{Ref: toPbRef(nested), EffectData: broken},
	}
	if err := p.putFixture(owner, eff); err == nil {
		t.Fatal("installed incomplete nested evidence")
	}

	if p.VertexCount() != 0 || p.vertexBytes.Load() != 0 {
		t.Fatal("failed package retained partial ownership")
	}
}

func TestSnapshotEvidenceDurabilityKeepsProofOutOfFrontiers(t *testing.T) {
	member, owner := Tip{1, 1}, Tip{1, 2}

	dir := t.TempDir()
	e := durableTestEngine(t, dir)

	data, err := MarshalEffect(scalarSet("foreign", "proof"))
	if err != nil {
		t.Fatal(err)
	}

	eff := evidenceSnapshot("k", member)

	eff.EvidencePackage = []*pb.EvidenceRecord{{Ref: toPbRef(member), EffectData: data}}
	if err := e.putFixture(owner, eff); err != nil {
		t.Fatal(err)
	}

	e.updateIndex(logicalAddress("k"), nil, owner)
	Hooks.RunStoreEffects(e, logicalAddress("k"), EffectRecord{owner, eff})
	closeTestEngine(t, e)

	e = durableTestEngine(t, dir)
	if !publishedTips(t, e, "k").Contains(owner) {
		t.Fatal("proof owner not restored")
	}

	if e.index.Contains("foreign").Len() != 0 {
		t.Fatal("proof became foreign value frontier after restart")
	}

	loaded := make(vertices)
	if _, err := e.getEffectForWalk(logicalAddress("k"), owner, loaded); err != nil {
		t.Fatal(err)
	}

	if v := loaded[owner]; v == nil || v.proof[member] == nil {
		t.Fatal("proof ownership not restored")
	}

	e.dropFixtureDAG(logicalAddress("k"), nil)
	e.index.Delete("k", e.index.Contains("k"))

	if _, ok := e.residentEffect(member); ok {
		t.Fatal("restored proof leaked after owner reclaim")
	}
}
