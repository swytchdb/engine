"""Finite checks of README B3/E2/E4; not an Engine or protocol test.

Enumerate every simple competition graph on 0..5 priority-ranked vertices,
every fixed LOST-seed set, and every Boolean outcome assignment. Independently
check the recurrence's unique solution, its greedy characterization, and the
sufficiency of a queried vertex's higher-priority predecessor closure.

Vertex 0 has highest priority. Enumeration covers every strict priority order
up to renaming. No source files are modified and no third-party modules used.
"""

from itertools import combinations


def solutions(pred, seeded):
    """Solve equations by exhaustive assignments, without recursive evaluation."""
    found = []
    for bits in range(1 << len(pred)):
        if all(
            bool(bits & (1 << v))
            == (v in seeded or any(not bits & (1 << p) for p in incoming))
            for v, incoming in enumerate(pred)
        ):
            found.append(bits)
    return found


def greedy(pred, seeded, included=None):
    included = set(range(len(pred))) if included is None else included
    winners = set()
    for v in sorted(included):
        if v not in seeded and not (pred[v] & winners):
            winners.add(v)
    return included - winners


def predecessor_closure(pred, query):
    closure = {query}
    work = [query]
    while work:
        for v in pred[work.pop()]:
            if v not in closure:
                closure.add(v)
                work.append(v)
    return closure


def main():
    graphs = cases = queries = 0
    for n in range(6):
        pairs = list(combinations(range(n), 2))
        for edges in range(1 << len(pairs)):
            pred = [set() for _ in range(n)]
            for i, (better, worse) in enumerate(pairs):
                if edges & (1 << i):
                    pred[worse].add(better)
            graphs += 1
            for seeds in range(1 << n):
                seeded = {v for v in range(n) if seeds & (1 << v)}
                outcomes = solutions(pred, seeded)
                assert len(outcomes) == 1, (pred, seeded, outcomes)
                lost = {v for v in range(n) if outcomes[0] & (1 << v)}
                assert lost == greedy(pred, seeded)
                for query in range(n):
                    cone = predecessor_closure(pred, query)
                    assert (query in lost) == (query in greedy(pred, seeded, cone))
                    queries += 1
                cases += 1

    # C=0, B=1, A=2; C defeats B, so A survives.
    chain = [set(), {0}, {1}]
    assert greedy(chain, set()) == {1}
    assert greedy(chain, set(), {1, 2}) == {2}
    # A bare unseeded loss can reverse when better evidence arrives.
    assert 2 in greedy(chain, set(), {1, 2})
    assert 2 not in greedy(chain, set())
    # A retained LOST seed has different semantics: it stays lost.
    assert greedy(chain, {2}) == {1, 2}
    print(f"PASS: {graphs} graphs; {cases} graph/seed cases; {queries} query cones")
    print("PASS: direct-neighbor truncation counterexample and seeded/unseeded distinction")
    print("Scope: finite abstract arbitration equations only; no distributed correctness claim")


if __name__ == "__main__":
    main()
