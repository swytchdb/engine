import Std

/- Swytch — A Composition of Promises, draft 0.4
   Lean 4.19.0. No external packages.

   H ranges over legal reference histories. A question includes its view.
   An evidence item is a fact with its scope, including any needed provenance.
   This file proves implications of the proposed promises. It assumes no
   particular implementation of a database, transport or memory governor. -/

namespace Swytch

/- Start here if you are reading the specification alongside this file.
   H is the type of histories, E a fact, Q a question and V an answer.
   A field of type E → Prop describes a set: it tells you whether a
   particular fact belongs. 'Fits m s g' checks whether history g agrees
   with the facts kept at cut s. 'Justified' repeats the same question
   across every history still compatible with those facts.

   For concrete examples, search for "namespace Fork" (the private
   booking), "namespace View" (stable answers across different cuts),
   or "namespace Exposure" (documents written, directory missing).
   The final section of promises.md maps each public theorem to a claim. -/

structure Model (H E Q V : Type) where
  holds : H → E → Prop
  answer : H → Q → V

structure Cut (E Q : Type) where
  kept : E → Prop
  due : Q → Prop

section
variable {H E Q V : Type} (m : Model H E Q V) (h : H)

def Fits (s : Cut E Q) (g : H) : Prop :=
  ∀ e, s.kept e → m.holds g e

def Separates (s : Cut E Q) (q : Q) : Prop :=
  ∀ g, m.answer g q ≠ m.answer h q → ∃ e, s.kept e ∧ ¬m.holds g e

def Ready (s : Cut E Q) : Prop :=
  Fits m s h ∧ ∀ q, s.due q → Separates m h s q

def Justified (s : Cut E Q) (q : Q) (v : V) : Prop :=
  ∀ g, Fits m s g → m.answer g q = v

theorem separation_iff (s : Cut E Q) (q : Q) :
    Separates m h s q ↔ Justified m s q (m.answer h q) := by
  classical
  constructor
  · intro sep g fit
    apply Classical.byContradiction
    intro diff
    obtain ⟨e, kept, no⟩ := sep g diff
    exact no (fit e kept)
  · intro justified g diff
    apply Classical.byContradiction
    intro missing
    apply diff
    apply justified g
    intro e kept
    apply Classical.byContradiction
    intro no
    exact missing ⟨e, kept, no⟩

theorem incompatible (s : Cut E Q) (q : Q) (g : H)
    (a : Fits m s h) (b : Fits m s g) (d : m.answer g q ≠ m.answer h q) :
    ¬ ∃ v, Justified m s q v := by
  rintro ⟨v, reply⟩
  exact d ((reply g b).trans (reply h a).symm)

/- These clauses constrain the change. Admissions need support, new facts
   need justification, and a removed distinction needs a substitute only
   while the question is still owed. An unchanged fact needs no new proof. -/
structure Step (s t : Cut E Q) : Prop where
  publish : ∀ e, t.kept e → ¬s.kept e → m.holds h e
  admission : ∀ q, t.due q → ¬s.due q → Separates m h t q
  release : ∀ q, s.due q → t.due q → ∀ g, m.answer g q ≠ m.answer h q →
    ∀ e, s.kept e → ¬t.kept e → ¬m.holds g e →
    ∃ f, t.kept f ∧ ¬m.holds g f

theorem preserve {s t : Cut E Q} (before : Ready m h s)
    (step : Step m h s t) : Ready m h t := by
  classical
  constructor
  · intro e kept
    by_cases old : s.kept e
    · exact before.1 e old
    · exact step.publish e kept old
  · intro q owed
    by_cases old : s.due q
    · intro g diff
      obtain ⟨e, kept, no⟩ := before.2 q old g diff
      by_cases stays : t.kept e
      · exact ⟨e, stays, no⟩
      · exact step.release q old owed g diff e kept stays no
    · exact step.admission q owed old

inductive Prefix (s : Cut E Q) : Cut E Q → Prop where
  | start : Prefix s s
  | next {u t} : Prefix s u → Step m h u t → Prefix s t

theorem every_prefix {s t : Cut E Q} (initial : Ready m h s)
    (p : Prefix m h s t) : Ready m h t := by
  induction p with
  | start => exact initial
  | next _ step ih => exact preserve m h ih step

theorem unique_answer {s t : Cut E Q} (initial : Ready m h s)
    (p : Prefix m h s t) (q : Q) (owed : t.due q) :
    ∃ v, Justified m t q v ∧ ∀ u, Justified m t q u → u = v := by
  have ok := every_prefix m h initial p
  refine ⟨m.answer h q, (separation_iff m h t q).mp (ok.2 q owed), ?_⟩
  intro v justified
  exact (justified h ok.1).symm

theorem idle (s : Cut E Q) : Step m h s s := by
  constructor
  · exact fun _ yes no => (no yes).elim
  · exact fun _ yes no => (no yes).elim
  · exact fun _ _ _ _ _ _ yes no _ => (no yes).elim

theorem no_schedule (s : Cut E Q) :
    ∃ run : Nat → Cut E Q, run 0 = s ∧
      (∀ i, Step m h (run i) (run (i+1))) ∧ (∀ i, run i = s) :=
  ⟨fun _ => s, rfl, fun _ => idle m h s, fun _ => rfl⟩

end

section LocalDecision

variable {H O V : Type}

/- A consumer limited to a given observation cannot implement a decision
   which differs on two histories producing that same observation. -/
theorem cannot_decide (observe : H → O) (required : H → V) (a b : H)
    (same : observe a = observe b) (diff : required a ≠ required b) :
    ¬ ∃ f : O → V, ∀ h, f (observe h) = required h := by
  rintro ⟨f, correct⟩
  apply diff
  exact (correct a).symm.trans ((congrArg f same).trans (correct b))

-- The input 'needsTable' is a required-support answer supplied by
-- the model. The same record and subscriptions cannot distinguish the
-- two possibilities. This does not forbid extra retention or prove that
-- both histories occur in an implementation.
theorem receipt_alone (wire : O) :
    ¬ ∃ decide : (O × Bool × Bool) → Bool, ∀ needsTable : Bool,
      decide (wire, true, true) = needsTable := by
  exact cannot_decide (fun _ : Bool => (wire, true, true)) id false true rfl (by decide)

end LocalDecision

section Roots

variable {Vertex : Type}

def common (ancestor : Vertex → Vertex → Prop) (roots : Vertex → Prop) (s : Vertex) :=
  ∀ v, roots v → ancestor s v

theorem add_projection (ancestor : Vertex → Vertex → Prop)
    (roots : Vertex → Prop) (b s : Vertex) :
    common ancestor (fun v => roots v ∨ v = b) s ↔
      common ancestor roots s ∧ ancestor s b := by
  constructor
  · intro h
    exact ⟨fun v hv => h v (Or.inl hv), h b (Or.inr rfl)⟩
  · rintro ⟨old, anchor⟩ v (hv | rfl)
    · exact old v hv
    · exact anchor

end Roots


/- An indispensable fact is continuously protected from cut 0.
   A pin covers cuts strictly before unpin, and ownership covers
   cuts from adopt onwards. There is no third source of protection. -/
theorem handoff (adopt unpin : Nat) :
    (∀ t : Nat, t < unpin ∨ adopt ≤ t) ↔ adopt ≤ unpin := by
  constructor
  · intro protectedAt
    exact (protectedAt unpin).resolve_left (Nat.lt_irrefl _)
  · intro noGap t
    cases Nat.lt_or_ge t unpin with
    | inl pin => exact Or.inl pin
    | inr later => exact Or.inr (Nat.le_trans noGap later)

namespace Fork

/- A two-history countermodel. In both histories x ends at the same value.
   In one B lost. In the other B survived and a later write replaced x.
   The retained fact 'raw' abbreviates all necessary competition evidence.
   The countermodel concerns the losing history, before z has its verdict. -/
inductive Fact where
  | stateX | bindB | raw | loss
  deriving DecidableEq

inductive Question where
  | valueX | includesBOnZ
  deriving DecidableEq

open Fact Question

def fork : Model Bool Fact Question Bool where
  holds survives e := match e with
    | stateX | bindB => True
    | raw | loss => survives = false
  answer survives q := match q with
    | valueX => true
    | includesBOnZ => survives

def cut (r v : Bool) : Cut Fact Question where
  kept e := match e with
    | stateX | bindB => True
    | raw => r = true
    | loss => v = true
  due _ := True

theorem same_x : Justified fork (cut false false) valueX true :=
  fun _ _ => rfl

theorem unknown_z : ¬ ∃ v, Justified fork (cut false false) includesBOnZ v := by
  apply incompatible fork false _ _ true
  · intro e haveIt
    cases e <;> simp_all [fork, cut]
  · intro e haveIt
    cases e <;> simp_all [fork, cut]
  · decide

theorem ready_iff (r v : Bool) : Ready fork false (cut r v) ↔ r = true ∨ v = true := by
  constructor
  · intro ok
    obtain ⟨e, kept, no⟩ := ok.2 includesBOnZ trivial true (by decide)
    cases e <;> simp_all [cut, fork]
  · intro either
    constructor
    · intro e _
      cases e <;> simp [fork]
    · intro q _ g diff
      have survives : g ≠ false := by
        intro eq
        exact diff (by rw [eq])
      cases either with
      | inl yes => exact ⟨raw, yes, survives⟩
      | inr yes => exact ⟨loss, yes, survives⟩

theorem legal_iff (a b r v : Bool) (start : Ready fork false (cut a b)) :
    Step fork false (cut a b) (cut r v) ↔ r = true ∨ v = true := by
  constructor
  · intro step
    exact (ready_iff r v).mp (preserve fork false start step)
  · intro either
    have result := (ready_iff r v).mpr either
    exact ⟨fun e yes _ => result.1 e yes, fun q yes _ => result.2 q yes,
      fun q _ yes g diff _ _ _ _ => result.2 q yes g diff⟩

theorem stale_checks :
    Step fork false (cut true true) (cut false true) ∧
    Step fork false (cut true true) (cut true false) ∧
    ¬ Step fork false (cut true true) (cut false false) := by
  have start := (ready_iff true true).mpr (Or.inl rfl)
  simp [legal_iff true true _ _ start]

theorem delay_then_release :
    ¬ Step fork false (cut true false) (cut false false) ∧
    Step fork false (cut true false) (cut true true) ∧
    Step fork false (cut true true) (cut false true) := by
  have before := (ready_iff true false).mpr (Or.inl rfl)
  have both := (ready_iff true true).mpr (Or.inl rfl)
  simp [legal_iff true false _ _ before, legal_iff true true _ _ both]

end Fork

namespace Closure

-- Implementation performance property, separate from safe publication.
-- One vertex, one uninterrupted stay in memory. The list is the order
-- in which workers actually claim an exploration.
inductive Event where
  | broad
  | adopt (key : Nat) (bootstrap : Bool)
  deriving DecidableEq

structure State where
  claimed : Bool := false
  discoveries : Nat := 0
  adoptions : List Nat := []

def step (s : State) : Event → State
  | .broad => if s.claimed then s else
      {s with claimed := true, discoveries := s.discoveries + 1}
  | .adopt k _ => {s with adoptions := k :: s.adoptions}

def run (xs : List Event) := xs.foldl step ({} : State)

private theorem run_one_more (xs : List Event) (e : Event) :
    run (xs ++ [e]) = step (run xs) e := by simp [run, List.foldl_append]

private theorem stats (xs : List Event) (s : State) :
    (xs.foldl step s).claimed = (s.claimed || xs.contains .broad) ∧
    (xs.foldl step s).discoveries =
      s.discoveries + (if !s.claimed && xs.contains .broad then 1 else 0) := by
  induction xs generalizing s with
  | nil => simp
  | cons e xs ih =>
    rw [List.foldl_cons, (ih _).1, (ih _).2]
    cases e <;> cases h : s.claimed <;> simp [step, h]

theorem first_claim_wins (prior : List Event) :
    (run (prior ++ [.broad])).discoveries = (run prior).discoveries + 1 ↔
      Event.broad ∉ prior := by
  have hc : (run prior).claimed = prior.contains .broad := by
    simpa [run] using (stats prior {}).1
  by_cases h : Event.broad ∈ prior <;> simp [run_one_more, step, hc, h]

theorem discovery_count (xs : List Event) :
    (run xs).discoveries = if Event.broad ∈ xs then 1 else 0 := by
  simpa [run] using (stats xs {}).2

theorem once_iff_requested (xs : List Event) :
    (run xs).discoveries = 1 ↔ Event.broad ∈ xs := by
  simp [discovery_count]

theorem adoption_neutral (pre post : List Event) (k : Nat) (bootstrap : Bool) :
    (run (pre ++ .adopt k bootstrap :: post)).discoveries =
      (run (pre ++ post)).discoveries := by
  simp [discovery_count]

theorem adoption_recorded (xs : List Event) (k : Nat) (bootstrap : Bool) :
    (run (xs ++ [.adopt k bootstrap])).adoptions = k :: (run xs).adoptions := by
  rw [run_one_more]
  rfl

end Closure

namespace Progress

/- On a common natural-number scale, consider every need map that respects
   the promises. The map assigning each participant its own bound is legal.
   'owner' supplies a participant attaining the minimum. -/
theorem greatest_common {I : Type} (w : I → Nat) (owner : I)
    (least : ∀ i, w owner ≤ w i) (b : Nat) :
    (∀ need : I → Nat, (∀ i, w i ≤ need i) → ∀ i, b ≤ need i) ↔ b ≤ w owner := by
  constructor
  · intro valid
    exact valid w (fun _ => Nat.le_refl _) owner
  · intro limit need respects i
    exact Nat.le_trans (Nat.le_trans limit (least i)) (respects i)

end Progress


namespace Duty

/- A grant is one occurrence of a promise. Scope and discharge come from
   the service contract and the execution, independently of storage choices.
   Reissuing the same promise uses a fresh index. -/
structure Terms (I Q : Type) where
  issued : I → Nat
  covers : I → Q → Prop
  discharged : I → Nat → Prop

variable {I H E Q V : Type} (p : Terms I Q)

def Live (i : I) (t : Nat) : Prop :=
  p.issued i ≤ t ∧ ∀ u, p.issued i ≤ u → u ≤ t → ¬p.discharged i u

def Owed (t : Nat) (q : Q) : Prop := ∃ i, Live p i t ∧ p.covers i q

variable (s : Nat → Cut E Q)

/- Check once on admission and once at each transition. Dropping one
   grant never licenses removal of another grant for the same question. -/
structure Honored : Prop where
  onIssue : ∀ i q, Live p i (p.issued i) → p.covers i q → (s (p.issued i)).due q
  carry : ∀ i q t, Live p i t → p.covers i q → (s t).due q →
    ¬p.discharged i (t+1) → (s (t+1)).due q

theorem covered (law : Honored p s) (t : Nat) (q : Q) (need : Owed p t q) :
    (s t).due q := by
  obtain ⟨i, live, asks⟩ := need
  induction t with
  | zero =>
    have first : p.issued i = 0 := Nat.eq_zero_of_le_zero live.1
    rw [← first] at live ⊢
    exact law.onIssue i q live asks
  | succ t ih =>
    rcases Nat.lt_or_eq_of_le live.1 with earlier | now
    · have old : Live p i t := ⟨Nat.le_of_lt_succ earlier, fun u a b =>
        live.2 u a (Nat.le_succ_of_le b)⟩
      exact law.carry i q t old asks (ih old) (live.2 _ live.1 (Nat.le_refl _))
    · rw [← now] at live ⊢
      exact law.onIssue i q live asks

variable (m : Model H E Q V) (h : H)

theorem promised (law : Honored p s) (initial : Ready m h (s 0))
    (steps : ∀ t, Step m h (s t) (s (t+1))) (t : Nat) (q : Q)
    (need : Owed p t q) :
    ∃ v, Justified m (s t) q v ∧ ∀ u, Justified m (s t) q u → u = v := by
  have pref : Prefix m h (s 0) (s t) := by
    clear need
    induction t with
    | zero => exact .start
    | succ n ih => exact .next ih (steps n)
  exact unique_answer m h initial pref q (covered p s law t q need)

-- The internal step rule in isolation has a deliberately visible weakness.
def empty : Cut E Q := ⟨fun _ => False, fun _ => False⟩

theorem erase_all (before : Cut E Q) : Step m h before empty := by
  exact ⟨fun _ no => no.elim, fun _ no => no.elim, fun _ _ no => no.elim⟩

theorem cannot_erase (law : Honored p s) (t : Nat) (q : Q)
    (need : Owed p t q) : s t ≠ empty := by
  intro eq
  have due := covered p s law t q need
  rw [eq] at due
  exact due

/- Same two histories and physical release in both modes. A promised bit
   can be false or true. At cut 1 the cache contract allows a miss, while
   durable mode still owes the bit. This example has no other claims. -/
def bit : Model Bool Bool Unit Bool :=
  ⟨fun h e => h = e, fun h _ => h⟩

def policy (cache : Bool) : Terms Unit Unit :=
  ⟨fun _ => 0, fun _ _ => True, fun _ t => cache = true ∧ t = 1⟩

def evict (t : Nat) : Cut Bool Unit :=
  if t = 0 then ⟨fun e => e = true, fun _ => True⟩ else empty

theorem cache_or_store :
    Honored (policy true) evict ∧ ¬ Honored (policy false) evict ∧
    ¬ ∃ v, Justified bit (evict 1) () v := by
  refine ⟨⟨?_, ?_⟩, ?_, ?_⟩
  · intro _ _ _ _
    exact trivial
  · intro i q t _ _ due ongoing
    cases t with
    | zero => exact (ongoing ⟨rfl, rfl⟩).elim
    | succ t => simp [evict, empty] at due
  · intro law
    have live : Live (policy false) () 1 := by simp [Live, policy]
    exact covered _ _ law 1 () ⟨(), live, trivial⟩
  · apply incompatible bit false _ _ true
    · intro _ impossible
      exact impossible.elim
    · intro _ impossible
      exact impossible.elim
    · decide

end Duty

namespace Choice

variable {H E Q V A : Type} (m : Model H E Q V)

def Safe (s : Cut E Q) (allowed : H → A → Prop) (a : A) :=
  ∀ g, Fits m s g → allowed g a

-- Giving up alternatives is sound for safety if every offered action
-- remains permitted in every compatible history. Progress is separate.
theorem refine (s : Cut E Q) (allowed : H → A → Prop) (offer : A → Prop)
    (sound : ∀ g, Fits m s g → ∀ a, offer a → allowed g a) :
    ∀ a, offer a → Safe m s allowed a :=
  fun a ha g hg => sound g hg a ha

theorem fixed (s : Cut E Q) (q : Q) (v : V) :
    Safe m s (fun g a => m.answer g q = a) v ↔ Justified m s q v := Iff.rfl

-- Two distinguishable legal sets can share one safe action. The converse
-- inclusion is unnecessary. False names one ordering and true the other.
theorem strict_refinement :
    ∃ allow : Bool → Bool → Prop,
      Safe Duty.bit Duty.empty allow false ∧ allow true true ∧ ¬ allow false true :=
  ⟨fun h a => a = false ∨ h = true, fun _ _ => Or.inl rfl, Or.inr rfl, by simp⟩

-- If the adapter can safely choose from an established constraint,
-- preserving that answer also preserves a justified action. The choice
-- need not exhaust all the options permitted in any one history.
theorem using_constraint (s : Cut E Q) (h : H) (q : Q)
    (ready : Ready m h s) (due : s.due q)
    (allowed : H → A → Prop) (choose : V → A)
    (law : ∀ g, allowed g (choose (m.answer g q))) :
    ∃ v, Justified m s q v ∧ Safe m s allowed (choose v) := by
  have known := (separation_iff m h s q).mp (ready.2 q due)
  refine ⟨m.answer h q, known, ?_⟩
  intro g fits
  rw [← known g fits]
  exact law g

end Choice

namespace Evidence

variable {H E Q V : Type} (m : Model H E Q V) (h : H)

def Supports (s : Cut E Q) (q : Q) (w : E → Prop) : Prop :=
  (∀ e, w e → s.kept e) ∧ Justified m ⟨w, s.due⟩ q (m.answer h q)

theorem stop (s : Cut E Q) (q : Q) (w : E → Prop)
    (support : Supports m h s q w) : Justified m s q (m.answer h q) :=
  fun g fits => support.2 g (fun e he => fits e (support.1 e he))

def remove (s : Cut E Q) (drop : E → Prop) : Cut E Q :=
  ⟨fun e => s.kept e ∧ ¬drop e, s.due⟩

theorem release_iff (s : Cut E Q) (drop : E → Prop) (trueFacts : Fits m s h) :
    Ready m h (remove s drop) ↔
      ∀ q, s.due q → ∃ w, Supports m h (remove s drop) q w := by
  constructor
  · intro ok q due
    exact ⟨(remove s drop).kept, fun _ yes => yes,
      (separation_iff m h _ q).mp (ok.2 q due)⟩
  · intro enough
    refine ⟨fun e kept => trueFacts e kept.1, ?_⟩
    intro q due
    obtain ⟨w, proof⟩ := enough q due
    exact (separation_iff m h _ q).mpr (stop m h _ q w proof)

/- A minimum exists among successful finite walks whenever there is one.
   There is no promise that an online implementation can find it cheaply. -/
theorem least_walk {W : Type} (valid : W → Prop) (cost : W → Nat)
    (someWalk : ∃ w, valid w) : ∃ w, valid w ∧ ∀ v, valid v → cost w ≤ cost v := by
  classical
  obtain ⟨w, hw⟩ := someWalk
  generalize eq : cost w = n
  induction n using Nat.strongRecOn generalizing w with
  | ind n ih =>
    by_cases smaller : ∃ v, valid v ∧ cost v < n
    · obtain ⟨v, hv, lt⟩ := smaller
      exact ih (cost v) lt v hv rfl
    · refine ⟨w, hw, ?_⟩
      intro v hv
      rw [eq]
      exact Nat.le_of_not_gt (fun lt => smaller ⟨v, hv, lt⟩)

end Evidence

namespace History

/- Stable vertex identities and references describe logical ancestry.
   'edge u v' says u directly depends on v. It says nothing about whether
   a particular party can fetch v. Only finite dependency paths count. -/
variable {V : Type}

inductive Reach (edge : V → V → Prop) (root : V) : V → Prop where
  | here : Reach edge root root
  | next {u v} : Reach edge root u → edge u v → Reach edge root v

theorem identified (left right : V → V → Prop) (root : V)
    (agree : ∀ u, Reach left root u → ∀ v, left u v ↔ right u v) (v : V) :
    Reach left root v ↔ Reach right root v := by
  constructor
  · intro path
    induction path with
    | here => exact .here
    | next prev dep ih => exact .next ih ((agree _ prev _).mp dep)
  · intro path
    induction path with
    | here => exact .here
    | next _ dep ih => exact .next ih ((agree _ ih _).mpr dep)

end History

namespace Boundary

variable {H E Q V : Type} (m : Model H E Q V)

/- 'visible' contains precisely the facts obtainable without crossing
   the proposed cut, including any independently supported summaries.
   The actual history must be possible. No traversal algorithm is assumed. -/
theorem valid_iff (visible : Cut E Q) (q : Q) (h : H) (truth : Fits m visible h) :
    (∃ v, Justified m visible q v) ↔
      ∀ a b, Fits m visible a → Fits m visible b → m.answer a q = m.answer b q := by
  constructor
  · rintro ⟨v, justified⟩ a b first second
    exact (justified a first).trans (justified b second).symm
  · intro agree
    exact ⟨m.answer h q, fun a fits => agree a h fits truth⟩

end Boundary

namespace Coverage

/- Fix the question and its view. The relevant paths must account for all
   possible changes to the answer, even through a projection on another key.
   A path's contribution may be evidence about a decision. Different paths
   can share a summary. No additivity or disjointness is assumed. -/
theorem path_cover {H E Q V Vertex C : Type}
    (m : Model H E Q V) (h : H) (s : Cut E Q) (q : Q)
    (relevant : List Vertex → Prop) (contribution : H → List Vertex → C)
    (support : List Vertex → E → Prop)
    (complete : ∀ g, (∀ p, relevant p → contribution g p = contribution h p) →
      m.answer g q = m.answer h q)
    (available : ∀ p, relevant p → ∀ e, support p e → s.kept e)
    (determines : ∀ p, relevant p → ∀ g, (∀ e, support p e → m.holds g e) →
      contribution g p = contribution h p) :
    Justified m s q (m.answer h q) := by
  intro g fit
  apply complete g
  intro p rel
  exact determines p rel g (fun e used => fit e (available p rel e used))

/- The only snapshot is S. Paths are listed from oldest to newest. -/
inductive Vertex where
  | P | A | S | B | C | D
  deriving DecidableEq

open Vertex

def pathsTo : Vertex → List (List Vertex)
  | P => [[P]]
  | A => [[P, A]]
  | S => [[P, A, S]]
  | B => [[P, B]]
  | C => [[P, B, C]]
  | D => [[P, A, S, D], [P, B, C, D]]

def ancestor (u v : Vertex) := ∃ p ∈ pathsTo v, u ∈ p

theorem common_bypass :
    common ancestor (· = D) S ∧ ∃ p ∈ pathsTo D, S ∉ p := by
  constructor
  · intro v hv
    subst v
    exact ⟨[P, A, S, D], by decide, by decide⟩
  · exact ⟨[P, B, C, D], by decide, by decide⟩

/- Independent additive branches from a zero base. S summarizes the left
   contribution. C records the right contribution. D combines them. -/
def addition : Model (Nat × Nat) (Vertex × Nat) Unit Nat where
  holds h e := match e.1 with
    | S => h.1 = e.2
    | C => h.2 = e.2
    | _ => False
  answer h _ := h.1 + h.2

def observed (bypass : Bool) : Cut (Vertex × Nat) Unit where
  kept e := e = (S, 1) ∨ (bypass = true ∧ e = (C, 2))
  due _ := True

theorem observed_fits (bypass : Bool) (g : Nat × Nat) :
    Fits addition (observed bypass) g ↔ g.1 = 1 ∧ (bypass = true → g.2 = 2) := by
  constructor
  · intro fit
    exact ⟨fit _ (Or.inl rfl), fun yes => fit _ (Or.inr ⟨yes, rfl⟩)⟩
  · rintro ⟨left, right⟩ e (rfl | ⟨yes, rfl⟩)
    · exact left
    · exact right yes

theorem snapshot_alone : ¬ ∃ v, Justified addition (observed false) () v := by
  apply incompatible addition (1, 2) _ _ (1, 9)
  · simp [observed_fits]
  · simp [observed_fits]
  · decide

theorem both_paths : Justified addition (observed true) () 3 := by
  apply path_cover addition (1, 2) _ () (· ∈ pathsTo D)
    (fun h p => if S ∈ p then h.1 else h.2)
    (fun p e => e = if S ∈ p then (S, 1) else (C, 2))
  · intro g same
    have left : g.1 = 1 := same [P, A, S, D] (by decide)
    have right : g.2 = 2 := same [P, B, C, D] (by decide)
    simp [addition, left, right]
  · intro p _ e used
    subst e
    split
    · exact Or.inl rfl
    · exact Or.inr ⟨rfl, rfl⟩
  · intro p _ g fit
    specialize fit _ rfl
    split <;> rename_i test <;> simp [test, addition] at fit ⊢ <;> assumption

end Coverage

namespace Summary

/- Two writes to one bit. Distinct identities break a tie in A's favor.
   The priorities stand for the input to a fixed decision procedure.
   We assume a settled contest. We do not derive settlement here. -/
structure History where
  a : Bool
  b : Bool
  i : Nat
  j : Nat

def won (h : History) := decide (h.i ≤ h.j)
def value (h : History) := if won h then h.a else h.b

inductive Fact where
  | data (a b : Bool)
  | binds (i j : Nat)
  | verdict (aWon : Bool)
  | snapshot (bit : Bool)

inductive Question where
  | bit | winner

inductive Stage where
  | raw | decided | folded | both
  deriving DecidableEq

def model : Model History Fact Question Bool where
  holds g e := match e with
    | .data a b => g.a = a ∧ g.b = b
    | .binds i j => g.i = i ∧ g.j = j
    | .verdict v => won g = v
    | .snapshot x => value g = x
  answer g q := match q with
    | .bit => value g
    | .winner => won g

def cut (h : History) (stage : Stage) (live : Bool) : Cut Fact Question where
  kept e := match stage with
    | .raw => e = .data h.a h.b ∨ e = .binds h.i h.j
    | .decided => e = .data h.a h.b ∨ e = .verdict (won h)
    | .folded => e = .snapshot (value h)
    | .both => e = .snapshot (value h) ∨ e = .verdict (won h)
  due q := q = .bit ∨ live = true

-- Choosing both payloads equal to x allows either winner without changing x.
def exampleHistory (x w : Bool) : History := ⟨x, x, if w then 0 else 1, 0⟩

theorem verdict_alone (w : Bool) :
    ¬ ∃ x, Justified model ⟨fun e => e = .verdict w, fun _ => True⟩ .bit x := by
  apply incompatible model (exampleHistory false w) _ _ (exampleHistory true w)
  · rintro e rfl
    cases w <;> rfl
  · rintro e rfl
    cases w <;> rfl
  · cases w <;> decide

theorem ready_iff (h : History) (stage : Stage) (live : Bool) :
    Ready model h (cut h stage live) ↔ stage ≠ .folded ∨ live = false := by
  constructor
  · intro ready
    by_cases folded : stage = .folded
    · subst stage
      cases live with
      | false => exact Or.inr rfl
      | true =>
        have proof := (separation_iff model h _ .winner).mp
          (ready.2 .winner (Or.inr rfl))
        have bad := proof (exampleHistory (value h) (!won h)) (by
          rintro e rfl
          simp [model, value, exampleHistory])
        change won (exampleHistory (value h) (!won h)) = won h at bad
        cases hw : won h <;> rw [hw] at bad <;> contradiction
    · exact Or.inl folded
  · intro ok
    constructor
    · intro e kept
      cases stage <;> simp only [cut] at kept <;> rcases kept with (rfl | rfl) <;>
        simp [model]
    · intro q due
      apply (separation_iff model h _ _).mpr
      intro g fits
      cases stage with
      | raw =>
        obtain ⟨ha, hb⟩ := fits _ (Or.inl rfl)
        obtain ⟨hi, hj⟩ := fits _ (Or.inr rfl)
        cases q <;> simp [model, value, won, ha, hb, hi, hj]
      | decided =>
        obtain ⟨ha, hb⟩ := fits _ (Or.inl rfl)
        have hw : won g = won h := fits _ (Or.inr rfl)
        cases q <;> simp [model, value, hw, ha, hb]
      | folded =>
        have off := ok.resolve_left (by simp)
        have bit := due.resolve_right (by simp [off])
        subst q
        exact fits _ rfl
      | both =>
        cases q with
        | bit => exact fits _ (Or.inl rfl)
        | winner => exact fits _ (Or.inr rfl)

theorem replacement_iff (h : History) (s : Cut Fact Question)
    (start : Ready model h s) (stage : Stage) (live : Bool) :
    Step model h s (cut h stage live) ↔ stage ≠ .folded ∨ live = false := by
  rw [← ready_iff]
  constructor
  · exact preserve model h start
  · intro ok
    exact ⟨fun e yes _ => ok.1 e yes, fun q yes _ => ok.2 q yes,
      fun q _ yes g diff _ _ _ _ => ok.2 q yes g diff⟩

-- The final step assumes an external discharge of the winner question.
theorem chain (h : History) :
    Step model h (cut h .raw true) (cut h .decided true) ∧
    Step model h (cut h .decided true) (cut h .folded false) ∧
    ¬ Step model h (cut h .decided true) (cut h .folded true) ∧
    Step model h (cut h .decided true) (cut h .both true) := by
  have raw := (ready_iff h .raw true).mpr (by decide)
  have decided := (ready_iff h .decided true).mpr (by decide)
  simp [replacement_iff h _ raw, replacement_iff h _ decided]

end Summary

namespace Admission

/- Fix two incompatible attempts A (false) and B (true). The cuts are
   local to each participant. Its window includes every acceptance that
   could count, even one issued earlier and still in flight. These are
   hypotheses about effective support, independent of any wire format. -/
structure Pair (I : Type) where
  window : I → Bool → Nat → Prop
  accepted : I → Bool → Nat → Prop
  live : I → Bool → Nat → Nat → Prop

variable {I : Type}

def Backed (p : Pair I) (b : Bool) (voters : I → Prop) : Prop :=
  ∀ i, voters i → ∃ t, p.window i b t ∧ p.accepted i b t

def Honors (p : Pair I) (i : I) : Prop :=
  ∀ b s t, s ≤ t → p.accepted i b s → p.live i b s t → ¬ p.accepted i (!b) t

-- The exclusion must cover every later opportunity in either direction,
-- including across eviction or restart while the earlier support can count.
def Spans (p : Pair I) (i : I) : Prop :=
  ∀ b s t, s ≤ t → p.window i b s → p.window i (!b) t → p.live i b s t

theorem safe_exclusion (p : Pair I) (a b : I → Prop)
    (shared : ∃ i, a i ∧ b i ∧ Honors p i ∧ Spans p i) :
    ¬ (Backed p false a ∧ Backed p true b) := by
  obtain ⟨i, ia, ib, honors, spans⟩ := shared
  rintro ⟨ha, hb⟩
  obtain ⟨s, ws, hs⟩ := ha i ia
  obtain ⟨t, wt, ht⟩ := hb i ib
  rcases Nat.le_total s t with st | ts
  · exact honors false s t st hs (spans false s t st ws wt) ht
  · exact honors true t s ts ht (spans true t s ts wt ws) hs

-- Both rely on the same participant. Its exclusion lasts just one cut.
def expired : Pair Unit where
  window _ b t := t = b.toNat
  accepted _ b t := t = b.toNat
  live _ _ s t := s = t

theorem intersection_alone :
    Honors expired () ∧ ¬ Spans expired () ∧
      Backed expired false (fun _ => True) ∧ Backed expired true (fun _ => True) := by
  refine ⟨?_, ?_, fun _ _ => ⟨0, rfl, rfl⟩,
    fun _ _ => ⟨1, rfl, rfl⟩⟩
  · intro b s t _ hs same ht
    have eq : b.toNat = (!b).toNat := (hs.symm.trans same).trans ht
    cases b
    · exact Nat.zero_ne_one eq
    · exact Nat.zero_ne_one eq.symm
  · intro spans
    exact Nat.zero_ne_one (spans false 0 1 (by decide) rfl rfl)

-- Unsafe mode. A alone succeeded, or both partitions succeeded with
-- incompatible A and B. The application is owed a conflict only in the
-- second history. The winning value is identical in both.
theorem winner_alone {V : Type} (winner : V) :
    ¬ ∃ expose : V → Bool, ∀ conflict : Bool, expose winner = conflict :=
  cannot_decide (fun _ : Bool => winner) id false true rfl (by decide)

end Admission

namespace Watermark

/- One provider, one agreed history coordinate, one cut. A need is a
   standing claim of i on a particular dependency at position n. It may
   originate from a different key. An independent substitute must remain
   valid after the entire proposed release. -/
variable {I Q : Type} (w : I → Nat) (need : I → Q → Nat → Prop)
  (independent : I → Q → Nat → Prop)

def Sound : Prop :=
  ∀ i q n, need i q n → ¬independent i q n → w i ≤ n

theorem below (honest : Sound w need independent)
    (b : Nat) (lower : ∀ i, b ≤ w i) (i : I) (q : Q) (n : Nat)
    (claim : need i q n) (older : n < b) : independent i q n := by
  apply Classical.byContradiction
  intro missing
  exact Nat.not_le_of_lt older (Nat.le_trans (lower i) (honest i q n claim missing))

-- A second consumer can have an unresolved dependency even when every
-- question of the first consumer is covered by the same proposed bound.
def sibling (i : Bool) (_ : Unit) (n : Nat) := n = (if i then 0 else 1)

theorem local_only :
    (∀ i q n, i = false → sibling i q n → 1 ≤ n) ∧
    ¬Sound (fun _ => 1) sibling (fun _ _ _ => False) := by
  constructor
  · intro i q n localOnly claim
    simpa [sibling, localOnly] using Nat.le_of_eq (Eq.symm claim)
  · intro good
    exact Nat.not_succ_le_zero 0 (good true () 0 rfl id)

/- Connect the bound to the evidence theorem. The chosen supports may
   differ between questions. A summary can replace a fact for q without
   implying that fact. It need only exclude the alternatives for q which
   the fact excluded. New summaries have already been published. -/
theorem release {H E V : Type} (m : Model H E Q V) (h : H) (s : Cut E Q)
    (pos : E → Nat) (drop : E → Prop) (b : Nat) (lower : ∀ i, b ≤ w i)
    (old : ∀ e, drop e → pos e < b) (honest : Sound w need independent)
    (truth : Fits m s h) (useFor : Q → E → Prop)
    (supports : ∀ q, s.due q → Evidence.Supports m h s q (useFor q))
    (scope : ∀ q, s.due q → ∀ e, useFor q e → ∃ i, need i q (pos e))
    (substitute : ∀ i q e, useFor q e → need i q (pos e) → independent i q (pos e) →
      ∀ g, m.answer g q ≠ m.answer h q → ¬m.holds g e →
      ∃ f, s.kept f ∧ ¬drop f ∧ ¬m.holds g f) :
    Ready m h (Evidence.remove s drop) := by
  classical
  refine ⟨fun e kept => truth e kept.1, ?_⟩
  intro q due g diff
  have proof := supports q due
  obtain ⟨e, used, excludes⟩ :=
    (separation_iff m h _ q).mpr proof.2 g diff
  by_cases gone : drop e
  · obtain ⟨i, claim⟩ := scope q due e used
    have alternate := below w need independent honest b lower i q (pos e) claim (old e gone)
    obtain ⟨f, kept, stays, no⟩ := substitute i q e used claim alternate g diff excludes
    exact ⟨f, ⟨kept, stays⟩, no⟩
  · exact ⟨e, ⟨proof.1 e used, gone⟩, excludes⟩

end Watermark

namespace Publication

/- This timing model assumes direct observation between any two cuts.
   A reader is entitled to see a bind in the index at or after expose.
   If a bind is protected by a horizon from register until decide, no
   earlier reader can see it unprotected iff registration was timely.
   Serialization that prevents such a read is an alternative premise. -/
theorem horizon (expose register decideAt : Nat) (pending : expose < decideAt) :
    (∀ t, expose ≤ t → t < decideAt → register ≤ t) ↔ register ≤ expose := by
  constructor
  · exact fun usable => usable expose (Nat.le_refl _) pending
  · exact fun early _ known _ => Nat.le_trans early known

-- Equally ranked inputs. A left-biased choice changes with encounter order.
theorem first_wins :
    ∀ choose : Bool → Bool → Bool, (∀ a b, choose a b = a) →
      choose true false ≠ choose false true := by
  intro choose first
  simp [first]

-- An initiated close can end either way. No Boolean result determined
-- by the started flag alone can report both terminal outcomes correctly.
theorem started_alone :
    ¬ ∃ report : Bool → Bool, ∀ ok : Bool, report true = ok :=
  cannot_decide (fun _ : Bool => true) id false true rfl (by decide)

end Publication

namespace View

/- A teaching example. The three cuts are three positions in an imagined
   execution. A becomes visible at 1, B at 2. This example makes no claim
   that Swytch can produce the observations below. -/
def visible (t : Fin 3) : Bool × Bool :=
  (decide (1 ≤ t.val), decide (2 ≤ t.val))

-- Every pair except (false, true) occurs. Whenever B is visible, A is too.
theorem common_cut_iff (a b : Bool) :
    (∃ t, visible t = (a, b)) ↔ (b = true → a = true) := by
  rw [Fin.exists_fin_succ, Fin.exists_fin_two]
  cases a <;> cases b <;> decide

-- On first inspection, return the current answer. On a repeat, reuse it.
def inspect (saved : Option Bool) (current : Bool) := saved.getD current

theorem repeats_without_common_cut :
    let a := inspect none (visible 0).1
    let b := inspect none (visible 2).2
    (a, b) = (false, true) ∧
    (∀ t, inspect (some a) (visible t).1 = a ∧ inspect (some b) (visible t).2 = b) ∧
    ¬ ∃ t, visible t = (a, b) := by
  refine ⟨rfl, fun _ => ⟨rfl, rfl⟩, ?_⟩
  rw [common_cut_iff]
  decide

end View

namespace Exposure

/- One conflict, two transaction documents. The client starts at the
   directory, follows the per-key indexes, then reads both documents.
   A true bit means the corresponding records are correct and readable.
   We model only this lookup path, with no concurrent changes. -/
structure State where
  docA : Bool
  docB : Bool
  indexes : Bool
  directory : Bool

def discoverable (s : State) : Prop :=
  s.directory ∧ s.indexes ∧ s.docA ∧ s.docB

-- A complete pass checks each stage. Assume each missing write succeeds.
def complete (s : State) : State :=
  let docs := if s.docA && s.docB then s else {s with docA := true, docB := true}
  let keys := if docs.indexes then docs else {docs with indexes := true}
  if keys.directory then keys else {keys with directory := true}

-- Publication stopped just after writing the documents.
def interrupted : State := ⟨true, true, false, false⟩

-- A retry that checks only the documents can skip every remaining write.
def shortcut : Nat → State
  | 0 => interrupted
  | n+1 =>
    let s := shortcut n
    if s.docA && s.docB then s else complete s

theorem shortcut_stalls (n : Nat) :
    shortcut n = interrupted ∧ ¬ discoverable (shortcut n) := by
  have same : shortcut n = interrupted := by
    induction n with
    | zero => rfl
    | succ n ih => rw [shortcut, ih]; rfl
  rw [same]
  exact ⟨rfl, fun found => Bool.false_ne_true found.1⟩

-- Any of the sixteen starting states works, including the interrupted one.
-- This proves what a successful pass achieves, not that one will run.
theorem complete_pass (s : State) :
    discoverable (complete s) ∧ complete (complete s) = complete s := by
  obtain ⟨a, b, k, d⟩ := s
  cases a <;> cases b <;> cases k <;> cases d <;> exact ⟨⟨rfl, rfl, rfl, rfl⟩, rfl⟩

end Exposure

namespace Reply

inductive Node where
  | A | B | C | D | E
  deriving DecidableEq

open Node

def members := [A, B, C, D, E]
def subscribers := [A, D, E]
def reachable (n : Node) := [A, B, C].contains n

-- A strict majority means twice the count exceeds the size of the group.
-- Three of five members are reachable. Only A serves this key among them.
theorem majority_gap :
    2 * (members.filter reachable).length > members.length ∧
    subscribers.filter reachable = [A] ∧
    ¬ (2 * (subscribers.filter reachable).length > subscribers.length) := by
  decide

-- Assume both completions are legal, with identical messages and no
-- reply at the point of observation. Whether the engine admits this pair
-- requires a separate argument. A later message could settle the question.
theorem missing_reply {H M : Type} (observe : H → List M × Option Bool)
    (committed : H → Bool) (a b : H) (messages : List M)
    (first : observe a = (messages, none)) (second : observe b = (messages, none))
    (commit : committed a = true) (abort : committed b = false) :
    ¬ ∃ f : List M × Option Bool → Bool, ∀ h, f (observe h) = committed h :=
  cannot_decide observe committed a b (first.trans second.symm) (by simp [commit, abort])

end Reply

end Swytch
