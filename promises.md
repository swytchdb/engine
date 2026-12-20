# Swytch Protocol

## A Composition of Promises

*Draft 0.5*

I have one seat left on a flight. You book it. I give you a boarding pass.

What did I just promise you? Presumably, you may board the flight and sit at the seat indicated without anyone else
attempting to sit at that seat with an identical boarding pass. Presumably, if you ask me what seat I just booked for
you, it would be the same seat on your pass. Presumably, you might also expect me to remember that I told you what
your seat was.

Those sound like the same thing. Let's see how far we get treating them that way.

Swytch is a database. You can run a copy of the database software on one machine and another copy somewhere else. We'll
call each running participant a **node**. An application can send work to either one. Nodes exchange **effects** between
them. An **effect** explains an operation on data and groups transactions together, which we'll dive into later.

However, if we rewind to just before you attempt to book 12A on our imaginary flight and pull the network cable between
our desks. Alice walks up to one desk. Bob walks up to the other. Both desks have a perfectly good reason to believe
12A is empty.

Whether either desk may now issue a boarding pass is why this document exists. It explains the promises Swytch makes to
the wider world and what promises each Swytch component makes internally. These promises collectively describe what an
application using Swytch can expect and rely on. If the implementation fails to fulfill those promises, that is a bug to
be fixed. There are companion Lean and TLA+ scripts that formalize the promises, their composition, and their limits.

### How to read this document

This document exists to onboard developers, AI agents, and researchers through the Swytch engine. It contains an
expectation that you know a minimum about distributed systems, software, and how to build systems. For anything Swytch-
specific, we will define the concept and jargon.

Throughout this document, we'll follow our previous booking example, from a function call in an application, to a
database record, replication, reading, a network failure, and finally, a restart of the **node**. Whenever a formula
appears, we'll explain what it means in plain English. If there is any ambiguity between the formula and the English
explanation, the formula is the source of truth, not the ambiguous explanation. Please open a GitHub issue for
clarification so this document may be made more clear.

| If you're trying to work out…                    | Start here |
|--------------------------------------------------|------------|
| What Swytch records and why                      | §§1–2      |
| What each component has to remember              | §§3–5      |
| What a reader can use and how it gets an answer  | §§6–7      |
| When we can forget something                     | §8         |
| What another node or a successful reply promises | §9         |
| What has to survive a restart                    | §10        |
| Where to look for an implementation mistake      | §§11–12    |

Sections 1–11 state the promises. Section 12 separates the proofs we can check from the behavior we still have to verify
in the engine.

### 1. Who promised whom?

The first thing to establish is why we're calling this a "collection of promises" instead of a specification.
Suppose you write the following.

```go
send(node, Keep{ID: 42})
```

Which of party has promised to keep record 42? Neither of them.

You've asked the system to do something. The system might be out of disk space. The system might decide that recording
your request is good enough. The system might never even receive it.

In Swytch, there is a concept of a **pin**. A **pin** can be thought of as pinning an object to a board. Nobody will
take it down while it is there. Swytch uses this to prevent **effects** or **keys** from being **evicted** or
**reclaimed** while setting up ownership and establishing historical validity. We use **pins** during transitions
between lifetimes, it's how we can establish a promise and whether we should make it at all.

#### The two sides of an interface

In [Promise Theory][pt] the party capable of making a decision about its own behavior is an **agent**. A process, a
storage component inside that process, and the whole service can each be an agent. The boundary depends on whose
behavior we're explaining.

For example, call the store $S$ and the reader $R$. Give their agreement a name, $b$, meaning “record 42 is available.”
Let $c$ mean “the reader holds a valid pin.”

$$
S \xrightarrow{+b\mid c} R
\qquad
R \xrightarrow{-b} S
$$

To read the formula above, start at the first arrow from the store to the reader:
$S$ (the store) offers $R$ (the reader) $b$ (the availability of record 42) provided that $c$ (the reader holds a valid
pin).
The vertical bar means *provided that*.
Read the second arrow from the reader back to the store: $R$ (the reader) agrees to use what $S$ (the sender)
offers, $b$ (the availability of the record).
The minus sign means **use**. If the reader promises to refrain from an action, that is a different promise.

So altogether: "The store promises to keep the record available to the reader while the reader holds a valid pin. The
reader promises to rely on that availability".

Notice who controls the lifetime, not the store, but the reader.
The store can promise to honor the pin while the reader uses it, and the reader can release it once it has completed.

An offered promise gives us something we can test and rely on.
A proof tells us what follows **if the promises are kept**.

### 2. Making a key/value store

The engine is internally a key/value store, much like a `map` in a programming language. So, if our airline wants to
look up a seat by number and a booking by customer, it needs to keep two entries.

Assuming there is only one flight:

```text
seat/12A        = empty
booking/alice   = none
```

Going back to our two desks, the program at Alice's desk does roughly this.

```text
begin
    GET seat/12A
    assert: seat/12A == empty
    SET: seat/12A = alice
    SET: booking/alice = 12A
commit
```

A **transaction** groups this work. The caller asks the database to accept the changes together. If the attempt is
rejected, neither change may contribute to a read of committed bookings. We'll come back to what the caller can conclude
if it never receives an answer.

#### Reducing to effects

Swytch doesn't understand these semantics in our example. Instead, Swytch uses a composition of **effects** that
describe not just the operations above, but also the causal relationship. Through this, we can provide various levels
of consistency, from Causal Consistency up to Strict Serializability. When using transactions throughout this document,
we'll be using Strict Serializability by default and cover how to reduce consistency levels deliberately later in this
document. For now, know that the engine _can_ promise a total global order for readers and writers that request it.

In our example above, we'd need to "compile" the operations above to **effects**. They'd look something like:

| action                   | effects                            | description                                                                                |
|--------------------------|------------------------------------|--------------------------------------------------------------------------------------------|
| `begin`                  | none                               | establish a unique transaction id relative to competing transactions and form an **MVCC** view |
| GET seat/12A             | generated snapshot and NOOP effect | a snapshot of the current view with an effect indicating a read observation.               |
| assert: seat/12A = empty | none                               | verify no value is currently in the key                                                    |
| SET: seat/12A = alice    | an LWW effect                      | replace the current (empty) value at that key                                              |
| SET booking/alice = 12A  | an LWW effect                      | replace the current (unknown) value at that key -- a **blind write**                       |
| `commit`                   | a **bind** effect                  | allows us graft the branch of history we just created                                      | 

Swytch calls a record of an operation an **effect**. The `begin` statement establishes a transaction. Swytch uses an **STN** (Simple Temporal Network) implementation to provide a stable **MVCC** view. **MVCC** means "Multiversion Concurrency Control". The way that this is done is by monitoring clocks between nodes during heartbeats and allowing a transaction to determine if an effect is "before" or "after" the start of a transaction. This allows the database to continue serving other traffic while your transaction appears frozen in time. This becomes tremendously important later and falls out of the math in our [LCC paper](https://arxiv.org/abs/2605.09114) where to support Strict Serializability, you need more than one graph to support it. 

The `GET` statement turns into a snapshot read of the key. It does this through **reconstruction** of the prior effects
as of the starting time of the transaction, using the **MVCC** view. We also emit a **NOOP** effect that does not
contribute to the data, but establishes that our transaction read a value as of that specific moment. Another competing
transaction or a causally consistent write will be concurrent with that effect, allowing us to detect **write skew** which we'll get to later.

Our `SET` statements emit **LWW** (Last Writer Wins) effects, saying we want to overwrite whatever value is present with a new value. 

Finally, the fourth record connects the pieces of the transaction. Swytch calls it a **bind**. We'll call Alice's bind $A$.

| Record                 | What it tells us                                                        |
|------------------------|-------------------------------------------------------------------------|
| Alice's seat effect    | This attempt assigns 12A to Alice.                                      |
| Alice's booking effect | This attempt adds 12A to Alice's booking.                               |
| Bind $A$               | These changes belong to the same attempt. They must be judged together. |

The part of $A$ that tells us how it participates in `seat/12A` is its **projection** on that key, which both keys will
have. If Bob submits a competing **bind** for the same seat, we must reject one, which we'll get to later, but **binds**
allow us to determine competition and decide which branch of history is authoritative.

#### What does one record tell you about the past?

Once we have these effects, we can construct a **graph** from them, with the arrows pointing into the past:

```mermaid
flowchart TD
    A["bind"] ---> X[booking/alice = 12A]
    A ---> U[seat/12A = alice]
    U ---> P[seat/12A = empty]
```

Each effect on the **graph** is a **vertex** and each **edge** or arrow is a **dependency** often referred to as a **dep**. Following a **dep** gives you a path back in time and since time flows in one direction, it is **acyclic**. Since these are paths, and they can't go forward in time to create loops, this is called a **DAG** (directed acyclic graph).

Swytch does not *need* clocks to provide the "happens before" relationship since we can look directly at the **dependencies** of the graph itself. We only use clocks to provide a consistent read view (**MVCC**), not to certify transactions.

Lets see what the **DAG** might look like if Bob attempts to purchase a reserve seat 12A as well:

```mermaid
flowchart TD
    A["Alice's bind"] --> X["booking/alice = 12A"]
    A --> U[seat/12A = alice]
    B["Bob's bind"] --> V[seat/12A = bob]
    B --> Y[booking/bob = 12A]
    U --> P[seat/12A = empty]
    V --> P
```

When one change depends on another we know something about their order. We call that **causality**. When neither attempt
depends on the other, we call them **concurrent**. In the graph above, neither Alice's bind nor Bob's bind depend on each other. Swytch must resolve this and choose exactly one winner from the competition between them.

#### The power of an effect

Swytch communicates state by sending **effects** between nodes and a node doesn't need to send _every_ effect it knows about to replicate state. The receiving node merely walks the **DAG** to determine **closure** (whether the graph "closes over" known history) and **reconstruction** to determine a value. If it is missing effects, any node that has that effect can send it.

#### How Swytch walks a graph

Suppose the seat has changed a thousand times. We keep an **index**, a lookup from the key to identifiers from which we
can start reading its history. Each starting identifier is a **tip**. The set of tips for that key is its **frontier**.

**Reconstruction** is the work of establishing the value to return from those starting points. When two incompatible
attempts compete, **fork choice** is the rule for deciding which branch wins from the evidence that applies. With the
same evidence, the same rules and the same status of the competition, it must give the same answer.

A **verdict** effect can supply a shortcut about **fork choice** so that later reads do not have to arbitrate the same **fork choice** repeatedly. Verdicts may be **open** if further competition could still change it.
It is **settled** when the rules exclude that possibility. A **state snapshot** records the value we've worked out for a part of the history. **Verdicts** and **snapshots** allow us to "forget" the original effects that created them in some cases. These cases are central to how Swytch remains fast and efficient over long periods of time.

#### Failures on the network

A **partition** is a communication failure that leaves groups of **nodes** unable to reach one another. Swytch operates in **safe mode** by default. This mode is designed to keep the announcement of a **bind** from leaving the node if there is a **partition** (the specific rules are discussed later). Swytch also offers an **unsafe mode** which allows both sides of the partition to become separate databases during a **partition**, while each side promises to retain the history required to rejoin later.

It's important to note that a node crash or stopped node is _indistinguishable_ from a partition. This is why Swytch _requires_ operators to remove crashed nodes from the membership table and won't do it for them.

Swytch promises to locate conflicting transactions and report them to the application instead of deleting one side of history. This is distinctly different from most distributed databases such as RAFT or Multi-PAXOS which can lose data that was not committed during a failover. When Swytch returns an ambiguous commit, the transaction successfully entered global history — we just don't know if it won the competition between other nodes.

In §9 we'll return to what Swytch owes the application. For now, keep in mind that partitions are _normal_ in Swytch and generally expected.

### 3. What have we promised to remember?

Applications generally expect a database to retain everything given to it and they expect a cache to evict under memory pressure; while still answering the in-progress request. The engine itself **makes no guarantee** that anything will be retained once it is no longer needed to satisfy an existing promise – in fact, we prove in our Lean proofs that keeping no data whatsoever still satisfies our information-preservation theorem. What makes Swytch useful is that we aim to keep as much data as possible.

When Swytch is run without a data directory, it **evicts** data from RAM (Random Access Memory) per its memory limits, and when it has a data directory, it **evicts** it to disk. This, however, is an implementation detail and a promise by a specific subsystem, not a promise that Swytch makes itself. In fact, we may change Swytch's storage architecture at any time to improve performance or efficiency.

While this all sounds like a giant paradox, it really isn't. Consider:

- A cache may forget a value.
- A database is generally expected to remember a value.
- Neither may forget information necessary to fulfill an outstanding promise.

The engine can serve both.

That being said, Swytch stores **history** as an account of what happened, including decisions the database itself made. We'll annotate history as $H$ for the set of histories allowed by the promises we're studying, and we'll use $h$ to stand for the history that actually happened.

We'll call a question about that history $q$ and the answer annotated as $a(h,q)$; essentially a function taking a history and question as its arguments. You, dear reader, may only have a few facts about that history, and we'll call those facts its **evidence** and collect them into a set named $P$.

Let $C(P)$ be the set of histories compatible with our evidence $P$. We can answer a question $q$ with certainty when every compatible history gives us the same answer $v$.

$$
\forall g\in C(P),\qquad a(g,q)=v.
$$
> Read $\forall$ as “for every” and $\in$ as “in.” The formula says that for every history $g$ still in the running, the answer to question $q$ is $v$.

This assumes our evidence is truthful, such that $h \in C(P)$. Otherwise, we could confidently establish an answer about history that never happened.

Understanding this is central to Swytch: **we don't need to remember everything that happened. We need to preserve enough information to answer every question we still owe an answer to** and nothing more.

#### How much of the evidence can I throw away?

Going back to our booking example, lets say two travel agents have approved a booking and Swytch needs to arbitrate that. Swytch would have two pieces of evidence: the current seat assignment and a reliable record of the conflicting
successes. Whether one or both travel agents approved the booking, the current seat assignment could be Alice. The seat assignment alone cannot tell us whether a conflict occurred. I can answer the conflict question _without the seat assignment_. I can't answer it with the seat assignment alone.

We'll call that property **separation**. Evidence separates the actual answer from all the wrong ones. Here's a programmer's
version of the check.

```text
for each possible history g:
    if answer(g, q) differs from answer(actual, q):
        find a fact we kept that is false in g
        if there is no such fact, fail
```

Now read the same test as a formula. Write $g\models e$ when history $g$ agrees with fact $e$. A slash through the
symbol means it disagrees. The symbol $\exists$ means “there is at least one.”

$$
a(g,q)\ne a(h,q)
\quad\Longrightarrow\quad
\exists e\in P,\ g\not\models e.
\tag{1}
$$

The arrow means “if the left side holds, the right side must hold.” Run this check for every $g$ in $H$. A different
fact can rule out each wrong answer. We've proved the two rules equivalent by showing how to get from each one to the other.

- If every compatible history gives the same answer, every history giving a different answer must disagree with at least one retained fact.
- Conversely, if every history giving a different answer disagrees with a retained fact, no compatible history can give a different answer.

The engine doesn't enumerate possible universes on every read. We use this argument to check a much cheaper rule, such
as “keep the verdict until the booking no longer needs it.” To disprove that rule we only need two permitted histories
it would leave indistinguishable.

In other words, to demonstrate that a **reclamation** rule is insufficient, you don't need an elaborate simulation of the whole database. You need two permitted histories, indistinguishable after **reclamation**, for which an outstanding question has different answers and further, you would need to demonstrate how the history came to exist in the first place through other promises.

#### When did I promise to remember that?

Up to this point, we've been establishing the vocabulary and mathematics needed to understand Swytch. We now have the tools to describe what the engine actually promises.

The following sections examine the individual components of the engine, what each promises to other components, and what promises emerge from their composition.

---

If a client starts a transactions, the engine promises that you can read any key as of when you started the transaction. If the operator of that client gets up and makes a cup of tea or coffee, they've yet to read a single key. Which of the keys can the engine stop protecting while the operator is away?

This is exactly how we can end up having to preserve answers to questions nobody has asked. The operator may choose any one of them when they return.

We'll call these questions being protected as $Q$. Each includes the caller and the versions of the data they're entitled to see.

$$
\operatorname{Ready}_h(P,Q)\iff
h\in C(P)\ \land\
\forall q\in Q,\ \operatorname{Separates}_h(P,q).
\tag{2}
$$

> Read $\iff$ as “exactly when” and $\land$ as “and.” We're ready exactly when our evidence is true of the actual history **and** we can rule out the wrong answers for every question we've included.

We could trivially satisfy this by removing both the evidence and the questions. However, we don't get to choose which questions we owe answers to.

In our example, starting the transaction established questions we owe answers to, without the caller having to ask any of them. When the transaction ends, we may no longer owe those answers. Reclamation cannot make that determination merely because it would like the memory back.

To determine what Swytch must remember, we must first establish what each of its components promises, to whom, and under what conditions those promises cease to apply.

#### Where the promises enter the proof

Count observable steps starting at zero. We'll call the state after a step a **cut**. It's a way to pause the example
and ask what's true without a global clock.

At cut $t$, list each promise that has taken effect and hasn't reached its agreed end. Combine the questions they cover
into one set, $O_t$. The subscript just means “at step $t$.” We owe the caller

$$
O_t\subseteq Q_t.
$$

The symbol means every question on the left must also appear on the right. If two promises cover the same question, the expiration of one leaves the second in force.

A cache can promise that it may discard an entry and return a miss under memory pressure. A database that promised to
recover the entry from disk still owes it after releasing the memory. The two machines could free exactly the same
bytes. Only one may forget the answer.

#### What if either answer is right?

Going back to our booking example, suppose two requests arrive together. One wants to reserve seat 12A and the other wants to reserve seat 12B. Since the seats are independent, the rules allow either request to go first. Forcing an implementation to offer precisely the same choices would be a stronger promise than allowing either order.

However, additional evidence could change this. Suppose the first customer received a receipt numbered 100 and if we promised consecutive receipt numbers in processing order, are we still free to put the other customer first and give them receipt 101? No. Earlier replies limit what we may do next through **causality** in the graph.

--- ROB IS HERE ---

#### Try this with a list of permitted actions

Suppose we still have two possible histories. In one, our rules allow either desk to issue the next receipt. In the
other, only the east desk can issue it.

| Possible history | Permitted actions |
|------------------|-------------------|
| First            | East, West        |
| Second           | East              |

Which desk can I safely choose with the information I have? East. It appears on **every** list. The set of items common
to all the lists is called their *intersection*.

Write $L(g,r)$ for the list of legal actions in history $g$ on request $r$. We write $d$ for the action we choose. The
big intersection sign below means to keep only entries present in every list.

$$
d\in\bigcap_{g\in C(P)} L(g,r).
$$

**Proof.** If the action is missing from one list, the actual history could be the one that forbids it. If the action is
on every list, it's on the actual one.

For an already established result, each list contains exactly one answer. We've recovered the agreement test from the
previous pages.

A database that has to keep serving requests must also preserve the ability to make a legal choice. One way to do that
is to keep the constraints that let it choose. A service that simply refuses every request might avoid a wrong answer
and still fail to do what we paid it for.

### 4. How do the promises compose?

Suppose we kept the two original decisions. We owe the application the answer to “Did both desks approve a booking?” A
reliable conflict record identifying both winning decisions can also answer it.

| Step                         | Evidence available                     | Can we still answer? |
|------------------------------|----------------------------------------|----------------------|
| Start                        | Both decisions                         | Yes                  |
| Publish the conflict         | Both decisions and the conflict record | Yes                  |
| Release the original records | The conflict record                    | Yes                  |

Reverse the last two operations. Pause between them. What can we tell the application?

This is why we care about every step another component can observe.

A fact needs its scope. “Alice had 12A at step 4” stays true if Bob books it at step 9. Attach the step before you use
“Alice has 12A” in the proof. A later question about the current seat is a new question.

#### Four responsibilities

1. **Publication.** The component making a new fact available stands behind its truth. Our conflict record must refer to
   the right two attempts.
2. **Admission.** Before promising a new answer, establish that the information will support it. If we also promise to
   reproduce the original decision records, the last row of the table becomes a problem.
3. **Release.** For every question we continue to protect, preserve a way to rule out each wrong answer. A different
   record may do that job.
4. **Lifetime.** The component that made the promise includes the question when the promise takes effect and keeps it
   covered until the agreed end.

**Theorem 1.** Start ready under (2). Keep these four promises. At every later observable step, each determined answer
still owed has exactly one justified value.

**Proof.** Take one step. The surviving facts are still true, and publication covers the new ones. Pick a question
protected after the step. If it's new, admission covers it. Otherwise pick a history with a wrong answer. Before the
step, some fact excluded it. Either that fact survived or release supplied another one. That gives us (1) again.

So a step starting ready ends ready. Repeat the argument for any finite number of steps. Lifetime puts every question we
actually owe among the ones we protected. The actual history still fits. Every justified answer has to agree with it, so
there can be only one.

Try deleting clause four. The implementation that forgets everything is back.

### 5. What did I agree to keep?

Suppose you send me Alice's bind because I asked about her booking. I can see that the same transaction touched seat
12A. I happen to serve both keys.

Does that make me responsible for retaining the seat's part of the transaction?

We need three different questions.

| Question               | Where to find the answer                                                 |
|------------------------|--------------------------------------------------------------------------|
| Do I currently own it? | Check the engine's record of which key has taken responsibility.         |
| Must I keep it?        | Check which promised answers would otherwise lose their support.         |
| May I take ownership?  | Check whether I can meet the duties I would acquire, including recovery. |

To **own** a projection is to accept responsibility for it on behalf of that key. Merely having a copy in RAM is called
**residency**. You can have a copy without accepting that responsibility.

#### Same message, two receivers

One receiver still needs the old seat effects to reconstruct 12A. The other can start from a state snapshot. Every other
reason to keep the seat's old history has expired there. Alice's booking still needs the bind on both receivers.

Give both receivers the same bind and the same list of keys they serve. A function of those two inputs alone has to
return the same answer twice. The required support differs. That is precisely the argument from the boarding passes.

The example assumes both circumstances are permitted. It proves nothing about whether unnecessary retention is expensive
or forbidden.

Here's the practical distinction. Keeping an extra copy of Alice's bind may be harmless. Recording the seat as an owner
may tell the component saving the database to follow the seat's old references during shutdown. One of those references
could legitimately lead to a record we've already released.

The component receiving bytes can check that it decoded a valid record. It lacks enough information to make that
decision for every key named in it.

#### Keeping a key nobody has read

You write a key. The database tells you it succeeded. Nobody reads it. Memory gets tight. Can we throw away the only
record that would tell the first reader what you wrote?

Something has to take responsibility before the key becomes readable. Otherwise the first reader would have had to
protect the very data it expects to find.

**Acquisition** gets a record and checks that it's usable. The engine keeps records in a shared collection called the
**vertex pool**. A temporary pin in that pool protects a record while the receiving code works out what to do with it.

**Closure** starts with the proposed tips of a key, follows the dependencies needed to serve them, and secures the
required support. When a sufficient snapshot covers a dependency, the search can stop there. We develop the exact test
in §7.

The **publisher** makes those tips visible in the index. It promises that the required support is in place when a reader
can first find them. Any path that publishes directly inherits that responsibility.

#### How long is long enough?

Suppose a pin is the only protection before ownership starts. The pin ends at step 8. At step 8 it no longer protects
the record.

| Ownership starts | First unprotected step              |
|------------------|-------------------------------------|
| 7                | None. The protections overlap.      |
| 8                | None. The handoff is immediate.     |
| 9                | Step 8. The record could disappear. |

Let $o$ be the first step covered by ownership and $u$ the first step without the pin. Continuous protection requires
exactly

$$
o\le u.
$$

**Proof.** Inspect step $u$. Someone must already own the record. That's why $o$ can be no later than $u$. Conversely,
if $o\le u$, the pin covers every earlier step and ownership covers $u$ and everything after it for the required
lifetime.

How often the engine explores a record is a separate performance question. An implementation may do extra work. If it
skips work, it still owes the reader all the dependencies needed at publication.

### 6. What did I just read?

Suppose I move €10 from Alice's account to Bob's. We start with €50 each. The transfer succeeds. Its two assignments are
linked by one bind.

| Where we look           | Alice | Bob | Total |
|-------------------------|------:|----:|------:|
| Before the transfer     |   €50 | €50 |  €100 |
| After the transfer      |   €40 | €60 |  €100 |
| Alice before, Bob after |   €50 | €60 |  €110 |

The last row is easy to produce with two independent requests. Read Alice, let the transfer finish, read Bob.

Now put the two reads in one operation. Can it return €110? To answer that, tell me where the reads are supposed to come
from.

A **view** specifies which history a reader is entitled to use. It includes a rule for choosing a point in that history,
which transactions the reader can use, and what it does with its own writes.

| Rule                       | What the reader can rely on                                                                         |
|----------------------------|-----------------------------------------------------------------------------------------------------|
| One view for a transaction | A key read for the first time late in the transaction still belongs to the agreed transaction view. |
| One view for a statement   | A statement, such as a single SQL query, uses one view. The next statement can start later.         |
| First access to each key   | Each key can repeat its first answer. Different keys can have different starting points.            |

In the first two cases, taking both balances from one view of the transfer rules out the third row. In the last case,
keeping each answer stable is insufficient to rule it out.

We can discover the contents of a view gradually. If we promised the state at the beginning of a transaction, fetching
Bob's older balance ten seconds later is fine. Choosing Bob's current balance merely because this is the first time we
needed it would change the promise.

The **adapter** is the code translating an application command into engine operations. It knows where a statement or
transaction begins. The engine has to honor the view it is given. In the MySQL adapter reviewed in §12, both Repeatable
Read and Serializable use one transaction view. For the transfer above, €110 is wrong in either one.

#### What does the horizon do?

A bind can be in memory and listed in a key's index while a reader is still supposed to ignore it. Swytch keeps track of
binds temporarily hidden from ordinary reads. This mechanism is called the **horizon**.

When the horizon releases a bind, the bind is visible and usable. A fresh reader can use it subject to the reader’s
view. What value does the reader get?

Run reconstruction.

Take Bob's booking. While his bind is hidden, the ordinary reader leaves it out. Once it becomes visible, reconstruction
can use it and follow its dependencies. If the evidence establishes that Bob lost the seat to Alice, his booking still
contributes nothing to the result.

The horizon answered “May I use this bind?” Reconstruction answered “What does this key contain?”

If a timer releases a bind, or the horizon releases several binds together, the meaning is the same. No timer determined
who got a seat. A visibility change supplies no proof that an attempt won, that the competition has closed or that a
client received a reply.

#### Can a collection of stable answers describe an impossible view?

Consider two binds, A and B. In this example A becomes visible before B.

| Step | A       | B       |
|------|---------|---------|
| 0    | Hidden  | Hidden  |
| 1    | Visible | Hidden  |
| 2    | Visible | Visible |

Inspect A at step 0. Remember “hidden.” Inspect B at step 2. Remember “visible.” Answer every subsequent question about
either bind from memory.

Every repeated inspection is consistent. Now point to the row containing the pair you remembered.

There isn't one.

The short proof is that every row in which B is visible also has A visible. Our pair violates that implication. The
companion proof checks all four possible pairs.

This example tells us what remembering the first answer per bind can establish on its own. Whether the engine has other
constraints that rule out the example is an implementation question. And even a pair that never occurred together
needn't change a returned value. We still have to run reconstruction.

#### I'm about to tell you to ignore that

I add Bob's bind to the seat index. Then I add it to the list of binds you must ignore.

What happens if you look in between?

Suppose a reader sees the index at step 4, registration happens at step 5 and the bind should be hidden until step 8. At
step 4, looking in the list tells the reader nothing is hidden. Every lookup worked perfectly.

For a reader that depends on this list, call the first observable publication step $p$, the registration step $r$ and
the intended visibility step $d$. Assume $p<d$, so there actually is an interval to protect.

We want the registration to have happened at every observable step $t$ in that interval.

$$
p\le t<d\quad\Longrightarrow\quad r\le t.
$$

Substitute the earliest possible step, $t=p$. We get $r\le p$. Conversely, if registration has already happened by $p$,
it's in place at every later step until release. That's the whole ordering argument.

A synchronization rule that prevents readers from observing the interval can also work. A lock that only the writer
takes doesn't provide that rule.

#### A test with two different results

Pause the writer just after publication. Run a read whose rules exclude the bind. Resume the writer and force the
attempt to abort, meaning the attempt was rejected.

If the reader treats the bind as usable during the protected interval, we've demonstrated an ordering failure. If it
returns the aborted booking, we've also demonstrated a wrong result at the application boundary. We need to check each
claim separately.

A later timer making the bind visible by design is a different execution. Start the reader after the timer and the
expected value comes from reconstruction. A test that assumes the reader must still wait for a verdict has quietly given
the horizon a new job.

#### What did the read put back?

Alice and Bob are the last two engineers on call. Either may go off duty provided someone else remains on duty.

1. Alice reads both names. Bob's available, so she takes herself off duty.
2. Bob reads the same starting state. Alice's available, so he takes himself off duty.
3. They write different keys. If both changes stand, nobody's on duty.

Each could reread the other engineer's status and see exactly what they saw the first time. We still have a problem.
There is no order in which you can run those two operations one at a time and get both answers. Whoever went second
would have had to stay on duty.

We call that failure **write skew**. A promise that the results fit some one-at-a-time order is **serializability**. If
the order must also put a transaction that completed before another began ahead of it, we call that **strict
serializability**.

#### The part the adapter knows

A **read observation** records something the transaction relied on so the engine can check it against competing work.
Choosing a historical view tells us where to read. Recording an observation tells the engine what the read meant to the
decision.

The adapter can ask the engine to check “Bob was on duty.” That's a **predicate**, a function of the state that returns
true or false. **Certification** is the engine's check of an attempt against the dependencies and rules it's been given.
The engine can't recover an omitted business rule from Alice's assignment.

Here's the smallest useful math for narrowing that check. Let $s$ be the state, $p$ the predicate and $w$ a competing
change. Apply the change to get $w(s)$. Ask the question again.

$$
p(w(s))=p(s).
$$

If that holds in every state that matters, the change leaves **this question** alone. Adding a person to a sorted list
can leave Bob's membership alone and still change his position. Checking membership wouldn't protect a decision that
depended on rank.

We still have to check the writes themselves, the other transaction's dependencies and the replies. Swytch must
interpret the declared predicate consistently when admitting an attempt, comparing competitors and reconstructing the
result.

#### I only incremented a counter

Give two clients a counter initially set to zero. Both ask to add one. Both clients are told the new value is one.
Later, the counter is two.

Did we do the right thing?

For an operation that simply asks us to add one, the final value can be enough. Swytch's `ADD` lets the caller ask for
that kind of operation. With `INCR` we've also promised to tell the caller the value following its increment.

| Possible order | First client’s answer | Second client’s answer |
|----------------|----------------------:|-----------------------:|
| Alice then Bob |          Alice gets 1 |             Bob gets 2 |
| Bob then Alice |            Bob gets 1 |           Alice gets 2 |

There is no third order. One client must get two. Network delays could deliver that answer first.

For a counter starting at zero, with $n$ definitive successes, no other changes and this one-at-a-time contract, the
replies must contain each number from 1 through $n$ exactly once. Start at zero. Each step adds one, so the operation in
position $i$ has to return $i$. That's an easy test to write. A test that checks only the last value misses the bug
entirely.

#### What can I retry?

There are three separate facts here.

- **Decision.** What did certification establish, and can further competition change it?
- **Publication.** Which other parties have access to the evidence of that decision?
- **Reply.** What can my caller safely conclude?

If the engine definitely rejected the attempt, retrying means making a fresh decision from a new view. Discard the
abandoned reply and pending work. Other nodes may already hold records from that attempt. They can still need them to
explain the outcome of another transaction.

If we lose the reply after an increment, it could already have happened. The caller has an **ambiguous outcome**.
Automatically repeating the increment could add two. A failure to communicate the outcome can't turn an established
decision into its opposite.

### 7. Which history answers the question?

**Data and binds are the source of truth.** The data records tell us what each attempt would change. The binds link
those changes and the dependencies we need to judge them. We can replace parts of that history once we know what
information the replacement preserves.

Try it with a single bit. Alice wants to write $a$, Bob wants to write $b$. Assume the competition is settled. Give
their binds numbers $i$ and $j$. For this example only, the smaller number wins and Alice wins a tie.

```text
aliceWon = (i <= j)
value    = aliceWon ? a : b
```

All a verdict needs to record in this example is `aliceWon`. A snapshot can record `value`.

| What we've kept                   | Can we return the bit? | Can we name the winner? |
|-----------------------------------|------------------------|-------------------------|
| Both writes and both bind numbers | Yes                    | Yes                     |
| Both writes and the verdict       | Yes                    | Yes                     |
| The snapshot and the verdict      | Yes                    | Yes                     |
| Just the snapshot                 | Yes                    | No, in general          |
| Just the verdict                  | No, in general         | Yes                     |

**Check the last two rows.** Give Alice and Bob the same bit. Swap the winner. The snapshot doesn't change. Now hold the
winner fixed and change the bit that person wrote. The verdict doesn't change.

Verdicts let us release binds. Snapshots let us release data and verdicts. The table shows exactly why each substitution
depends on what somebody might still ask us.

#### What about a transaction that hasn't finished?

A snapshot can replace only the history represented by its value, including any attempts it explicitly resolves. A
hidden bind unrelated to that decision could become usable later. We must leave a way to account for it.

A record can carry just a verdict and refer back to the data. A record carrying both a verdict and a value has to
satisfy both promises. Choosing which old tips that record may replace is a third decision. Merely writing down the tips
you started with doesn't establish that you used them all.

#### Why isn't a common ancestor enough?

Start a counter at zero. One branch adds one and takes a snapshot $S$. An independent branch adds two. At $D$ we combine
the branches. This time the drawing shows the order of work, from older to newer.

```mermaid
flowchart TD
    P["Start at 0"] --> A["Add 1"]
    A --> S["Snapshot S = 1"]
    P --> B["Independent branch"]
    B --> C["C adds 2"]
    S --> D["Combine at D"]
    C --> D
```

Our only tip is $D$. Starting there we can walk back to $S$. That makes $S$ an **ancestor** of $D$. A **common
ancestor** is one we can reach going back from every starting tip. A **lowest common ancestor**, or LCA, is a common
ancestor with no later common ancestor along the paths we're considering.

If we restrict the candidates to state snapshots, $S$ is the only one. It's the lowest common state snapshot.

So what's the answer at $D$?

You probably said three. How did you know to add two?

You looked at $C$. Nothing in $S$ told you about it. Change the two to nine. The snapshot still says one. The answer is
now ten.

That's the distinction between **ancestry** and **coverage**. Ancestry tells me a path exists. Coverage tells me I've
accounted for everything that could affect the answer. I can stop on the left at $S$ and still need to do work on the
right.

The example uses addition so we can do it in our heads. In the booking example a second path could instead tell us that
a transaction lost. We need what that path establishes even if it contributes no data to the seat itself.

#### A boundary we can justify

Pick a place to stop following references. Call it a **boundary**. Collect the facts you can use without crossing it,
including any summaries that keep their meaning without the older records. Call those facts $P_B$.

Can two histories that fit those facts give different answers? If so, we stopped too early. If the true history fits and
all the answers agree, we can stop.

$$
\forall g_1,g_2\in C(P_B),\qquad a(g_1,q)=a(g_2,q).
$$

This is the seat-assignment test from §3, applied to the evidence on our side of a boundary. The two subscripts just
distinguish two candidate histories.

One way to prove coverage is to list the paths that matter. Show that agreement on what each contributes forces
agreement on the answer. Then show what evidence establishes each contribution. Every remaining history agrees on those
contributions, so they all give the same answer. Paths may overlap. One summary might cover several.

#### What if we start somewhere else?

Suppose a snapshot on the seat is enough to return “Alice.” Now a reader of Bob's booking follows his bind to the seat.
We also need to ask whether Bob lost.

Call the old starting tips $F$. Call the newly discovered starting point $u$. Let $L(F)$ be the set of state snapshots
we can reach walking back from **every** tip in $F$. Let $L(\{u\})$ be the candidates for $u$ alone.

$$
L(F\cup\{u\})=L(F)\cap L(\{u\}).
\tag{3}
$$

The union sign $\cup$ adds a starting point. The intersection sign $\cap$ keeps only candidates that pass both tests.
That's the proof. Adding a requirement can eliminate candidates, and it can't invent one that failed an earlier
requirement.

Count a starting point itself as reachable. In a straight line from an older snapshot $E$ through Bob's change $u$ to a
seat snapshot $S$, the candidates from $S$ are $\{E,S\}$. From $u$ we get just $\{E\}$. Only $E$ remains common.

The starting points for the seat's value haven't changed. The investigation of Bob's attempt has widened. When we decide
what to throw away, we need to account for both investigations and any other promises that still depend on this history.

### 8. When can I throw it away?

A reader of seat 12A can stop as soon as it knows who has the seat. A certifier can stop as soon as it has enough
information to decide the attempt. Either might finish first.

**Reclamation** is the part of the engine that releases history. It has to account for every question we still owe
somebody, including the ones they'll ask tomorrow.

Suppose we want to release a million records. Publish any replacement evidence first. Take the truthful evidence now
available, $P$. Cross out every fact that will cease to be usable, even if its bytes will still be lying around. Call
the crossed-out facts $D$. Write $P\setminus D$ for the survivors.

Pick a question $q$. Try to put together enough of the survivors to answer it. Call the collection you picked $E_q$.
Write $E_q\vdash_h q$ if those facts alone rule out every wrong answer to $q$ in our actual history $h$. Read the
symbol $\vdash$ as “is enough to establish the answer to.”

**Theorem 2.** With the same obligations before and after the release, we can still justify every answer exactly when
that exercise succeeds for each question.

$$
\operatorname{Ready}_h(P\setminus D,Q)
\iff
\forall q\in Q,\ \exists E_q\subseteq P\setminus D,\ E_q\vdash_h q.
$$

**Proof.** If the survivors suffice, choose all of them for each question. That proves the forward direction. Going the
other way, take any history agreeing with all the survivors. It agrees with the smaller collection you picked for each
question. So it gives the right answer to each one. The actual history still fits because we only removed facts.

We can often stop a walk after one vertex. Finding the cheapest possible walk could easily cost more than walking
another ten. No optimal search algorithm is assumed here.

#### When will reclamation run?

**Reclamation makes no promise to run. Ever.**

Call the consumer $U$ and reclamation $R$. Let $d$ mean “I depend on the answer until my view ends.” Let $k$ mean “I
preserve support for that answer.” Here are the two agreements from §1 at work.

$$
U\xrightarrow{+d} R\quad R\xrightarrow{-d} U
\qquad R\xrightarrow{+k\mid d} U\quad U\xrightarrow{-k} R
$$

The consumer establishes the dependency before relying on it. Reclamation accepts it and protects the answer while it's
active. The consumer may rely on that protection for exactly that lifetime. An existing reference in the graph can
express the dependency.

Every consumer respects the boundary even when the old records are still in RAM. We have to be correct if reclamation
runs at the first opportunity and if it never runs.

#### What happened to Bob's booking?

This time Alice wins and Bob gets a definite abort. Bob's desk has learned the outcome on `seat/12A`. The verdict for
`booking/bob` is still on the way.

Read Bob's booking. We find his bind, follow its seat projection, discover that Alice beat him and return `none`. Now
**compact** the seat. That means we summarize its history in a snapshot. The snapshot says “Alice.”

What should the next read of `booking/bob` return?

Still `none`. All we did was compact another key.

Here's why keeping the seat snapshot and Bob's bind can be insufficient.

| Possible past                                                | Seat now | Should Bob's booking include 12A? |
|--------------------------------------------------------------|----------|-----------------------------------|
| Bob lost the competition                                     | Alice    | No                                |
| Bob won, then a later write changed only the seat assignment | Alice    | Yes                               |

The second row is a database example. We're allowing a separate update to one key. An airline application could impose
additional rules.

Suppose the only ways to tell these rows apart are the original evidence of Bob's loss and an applicable verdict
available to the booking reader. Call those two conditions $r$ and $v$. The release test reduces to

$$
r\lor v.
$$

Read $\lor$ as “or, including both.” Either source rules out the wrong row. With neither, both rows fit. Until the
verdict is usable, we need the original evidence, including enough of the competition to judge the bind. Once the
verdict is usable, this particular dependency on that evidence ends.

Dependencies need never meet at a snapshot. When they do, we can release what the snapshot replaces once every other use
is covered. The same test applies to releasing the snapshot itself.

#### Now give me two workers

Both sources exist. I check the verdict and decide to release the original evidence. You check the original evidence and
decide to release the verdict. Both checks pass. Both releases finish. What's left?

Each of us proved a different proposed change safe. Neither checked the combined change. That proves a limitation of the
checks. It takes an actual execution to demonstrate a race in an engine.

### 9. What can I promise you about another node?

I can promise to send you a record. You can promise to keep it. I can't make the second promise for you.

A **member** is a node that belongs to a particular group. A **subscriber** to a key is a participant that has taken
responsibility for serving it. Swytch can keep different keys on different nodes. That's **partial replication**. A node
might serve Bob's booking without serving the seat.

When a node starts serving a key, it has to get an initial history and account for changes arriving while it does so. We
call this **bootstrap**. Imagine asking for the latest tips on Monday and starting to receive updates on Wednesday. Who
has Tuesday?

The subscriber has to establish its local responsibility before advertising it. It also has to cover the interval
between collecting a starting history and receiving ongoing changes. Checking the frontier again after announcing the
subscription is one way to find changes that arrived in between.

#### I thought you had a copy

Routing helps the sender choose whom to ask. One useful shortcut is a **Bloom filter**, a compact membership test. It
can say “possibly present” for a key the peer never held. Even a perfectly accurate list from Monday could be out of
date by Wednesday.

| What I learned                        | What I can use it for                                            |
|---------------------------------------|------------------------------------------------------------------|
| The filter suggests you serve the key | You're worth asking.                                             |
| You replied `NotSubscribed`           | You explicitly declined this key for that request.               |
| I lost contact with you               | I lack your response. You could already have acted.              |
| You processed through record 42       | I can rely on the processing you acknowledged, within its scope. |

The last row is called a **processing witness**. Try applying it to our booking.

“I've processed every seat update you've sent me.”

“Great. Can I throw away yesterday's seat history?”

“Well, I started a transaction yesterday. So far I've read only the booking.”

Both statements can be true. One tells you how far I've processed changes. The other tells you how far back I can still
read.

#### How far back can you still need me?

A **watermark** tells a provider how far a participant has released its reliance on a particular history. To use one we
have to know what it counts, which requests it covers and how long the participant stands behind it.

Suppose three nodes number positions in the same history the same way. Each tells me the first position it might still
need from me. The answers are 14, 8 and 11. Can I release position 7? What about 8?

For the uses covered by those promises, everybody is finished with 7. The second node reserved the right to need 8.

Write $w_i$ for node $i$'s bound and $M$ for the finite, nonempty group we have to consider. The greatest common bound
is

$$
w=\min_{i\in M}w_i.
$$

The minimum picks the smallest number on the list. Every position below it is below everybody's bound. Try a larger
number and you would authorize releasing position 8, which the second promise doesn't cover. That's both halves of the
proof.

We can use the minimum only for comparable positions. A time limit on historical reads and a count of messages processed
aren't numbers we can put on the same list.

#### How long is a promise good for?

“I have no older read running right now” says nothing about a new request I may legally make tomorrow. Permanent release
needs a promise that covers future permitted requests, or another way of answering them. Losing contact with me gives
you no new bound. Removing me from a group has to discharge or transfer any duties you're still counting on me to
fulfill.

A transaction can start before it subscribes to the first key it reads. A time bound protecting that transaction can
therefore matter even on a node that doesn't currently serve the key.

Now end every transaction in the system. Leave Bob's verdict in transit. A reader starting **now** can still need old
evidence from the seat to answer the booking question. The age of the reader won't tell you that.

#### Can the seat owner rely on a booking node's watermark?

Yes, to the extent the booking node makes that promise. The seat owner doesn't need to know how the other node organized
its memory. It does need to know which uses of the seat history the other node accounted for.

Take one proposed release. Include replacements that will survive the whole release. Pick sufficient evidence for each
continuing question. Use these two abbreviations.

| Symbol     | Read it as                                                                                                        |
|------------|-------------------------------------------------------------------------------------------------------------------|
| $N_i(q,n)$ | Node $i$'s chosen way to answer question $q$ uses evidence at position $n$.                                       |
| $I_i(q,n)$ | For this use, the surviving evidence still excludes every history with a wrong answer that the old fact excluded. |

Here's the promise made by the node issuing the bound, for each use in scope.

$$
N_i(q,n)\land\neg I_i(q,n)\quad\Longrightarrow\quad w_i\le n.
$$

Read $\neg$ as “it is false that.” If I'm using position 6 and I have no substitute, the most I can offer you is 6.
Offering 7 would tell you it was safe to delete the very thing I still need.

**Why the provider can rely on this.** Suppose we've accounted for every use, local and remote. Remove only positions
strictly below a bound $b$ that every participant covers. Pick a question and a history giving the wrong answer. Some
chosen fact ruled that history out.

If the fact survives, we're done. Otherwise it was at a position $n<b\le w_i$. The participant's promise says a
substitute must exist. That substitute rules out the same wrong history. Apply (1) to every wrong history. All the
answers remain justified.

**How to break the proof.** Give the seat owner a local need at position 1 and the booking node a need at position 0. No
substitute exists. A bound of 1 passes the local test and destroys the remote answer.

In the booking example, a watermark that covers only old readers can be entirely accurate while the booking still needs
the seat. The useful engineering question is where that remote reliance is represented in the existing watermarks or
other surviving evidence. Test it with a node serving just the booking. Subscribing both nodes to everything removes the
distinction we're trying to measure.

#### Can I issue the boarding pass?

Start at Alice's desk in **SafeMode**. The first decision belongs to the node trying to commit the transaction. It may
emit the bind only if a majority of the subscribers to the affected keys are available. Emitting a bind makes the
attempt available for others to judge. Alice is still waiting for an answer.

Take a transaction with one affected key and five nodes in a region. A region here is the group whose network
connectivity we're checking. A can reach B and C. D and E are cut off.

| Group              | Who belongs?  | Available to A | Majority?   |
|--------------------|---------------|----------------|-------------|
| Region             | A, B, C, D, E | A, B, C        | Yes, 3 of 5 |
| Subscribers to 12A | A, D, E       | A              | No, 1 of 3  |

A majority means strictly more than half. Double the number available and compare it with the size of the group. Six
exceeds five. Two falls short of three. A regional majority alone can't authorize this bind.

#### The cable comes out a moment later

Change the example. All three subscribers are available. A emits its bind. During the wait for responses while the bind
is on the horizon, D becomes unreachable from A.

D may have sent its response. E may even have seen it. A can't infer what E saw by checking its own inbox. An attempt
that began in SafeMode can enter UnsafeMode during this interval. If that happens, A returns **ambiguous commit** to its
client. We don't know the outcome. Alice's desk cannot safely issue a pass or automatically make another booking.

Why can't A simply return “aborted”? Imagine two permitted ways for the operation to finish. In one it commits. In the
other it aborts. Suppose A has exactly the same messages in both. Any function of those messages returns the same answer
twice. Either definite answer would be wrong once.

That's a conditional proof. Sometimes the other evidence rules out one possibility. The mere absence of a particular
packet doesn't prove both possibilities exist.

Starting a transaction in SafeMode, receiving an unambiguous SafeMode success and reconciling two UnsafeMode successes
are three different events. The distinction determines whether the desk can print a boarding pass.

#### What did you agree to when you acknowledged my bind?

Suppose you send me an acknowledgement, often abbreviated **ACK**. If all you meant was “I received it,” I know you got
that copy. What lets me count on you to refrain from originating a competing booking?

Only a promise about what **you** will do next.

Suppose I still have your ACK for Alice. You have her bind but your horizon is hiding it from ordinary reads. A local
customer asks you for 12A. Even if a read returns “empty,” admitting that customer's transaction has to account for the
response you already sent. Hiding a bind from a reader can't release you from a promise to another node.

Call two attempts incompatible if the transaction rules prohibit accepting both. Two customers booking the same empty
seat qualify. Cancelling an accepted booking and then booking the newly available seat is perfectly legal. The key name
alone doesn't tell us which situation we're in.

A negative acknowledgement, or **NACK**, can draw attention to a competitor. The certifier still has to evaluate that
competition. A response identifying Bob doesn't award him the seat.

#### A sufficient proof that two attempts can't both get support

List the participants whose support counts for Alice. Do the same for Bob. Suppose both lists include Dana. Three things
have to be true for this argument to work.

1. Both attempts need Dana's support.
2. Once Dana supports either attempt, Dana refuses incompatible support while that promise is active.
3. The promise lasts through every opportunity to give support that could count for the competing attempt. Include
   support issued earlier and still in transit.

**Proof.** Assume both got the support they needed. Look at Dana's own sequence of decisions. If Alice came first, Dana
couldn't support Bob. Reverse the order and Dana couldn't support Alice. The rule also has to exclude authorizing both
in a single step. We've exhausted the cases.

Now let Dana's promise expire after step zero. Dana supports Alice at step zero and Bob at step one. The lists still
overlap. Dana kept the shorter promise. Both attempts got support.

If Dana can restart under the same identity while others can still rely on the promise, Dana has to recover enough
information to honor it. A summary is fine if it answers the future admission question. A copy of today's seating chart
might tell us nothing about it.

This proof only rules out two incompatible sets of support under its assumptions. An ACK restricting what Dana
originates doesn't automatically restrict every response Dana can send. Nor does excluding two successes prove that an
unsuccessful competitor can never overturn a settled one.

#### You told me it committed

Alice got a definite SafeMode success. Tomorrow a subscriber reconnects with an older competing bind. Can that make
Alice's transaction lose?

**No.** SafeMode success commits Swytch to honoring the decision. Alice can cancel her booking tomorrow. That would be a
later change to the seat. Declaring tomorrow that yesterday's successful booking actually failed would break the
promise. This distinction also applies to a competing bind already in flight when Alice got her answer.

An **outstanding subscriber** is one whose contribution to resolving the competition hasn't been accounted for yet. An
open win alone can't justify a final success. The implementation owes us an argument that covers every way a late
competitor could defeat the decision, including one that never received a successful client reply.

#### What can the caller conclude?

| Operation or reply              | SafeMode                                                             | UnsafeMode                                                                                       |
|---------------------------------|----------------------------------------------------------------------|--------------------------------------------------------------------------------------------------|
| Definite transaction success    | The decision stands. Later legal writes can change the value.        | Competing branches can each succeed. Reconciliation may defeat one. Swytch exposes the conflict. |
| Standalone write without a bind | In rc8 the local write can succeed even if a replication wait fails. | In rc8 the node can publish locally and send updates without waiting for replies.                |
| Read without writes             | Apply the agreed view and any checks on recorded observations.       | Apply the agreed view and checks. Visible competition can still be open.                         |
| Ambiguous commit                | The caller cannot tell commit from abort.                            | The caller cannot tell commit from abort.                                                        |

The standalone row describes the implementation inspected in §12. There is no bind to authorize in that operation. A
local success alone doesn't tell us which other machines received the update. A Redis command implemented using a
transaction belongs in the transactional row, however short the command is.

**UnsafeMode is a choice the developer makes.** During a partition both desks can issue a pass. When the branches meet,
Swytch uses fork choice to pick a branch and closes the competition when its rules allow. The database can tell the
application about the competing wins. It has no way to decide whether to refund Bob, upgrade him or put him on another
flight.

#### How do I find Bob?

Return to the two histories in §2. In both of them the seat assignment now says “Alice.” We need information that
survived choosing Alice.

The engine exposes conflicting transactions through ordinary records. Here's how to look for them if you're using the
Redis adapter with the same logical keys as the booking application.

**I don't know any transaction IDs.** Read the directory of affected keys.

```redis
LRANGE __swytch::conflict::__swytch 0 -1
```

**I know the seat.** Read the list of transaction identifiers associated with that key.

```redis
LRANGE __swytch::conflict::seat/12A 0 -1
```

**I know a transaction ID.** Substitute that identifier for `<txid>` and read the document.

```redis
JSON.GET __swytch::conflicts::<txid> $
```

Notice the extra **s** in `conflicts`. The first two commands read entire lists, which may contain duplicates. The third
requests the root of a JSON document. The document identifies the transaction, its bind, the keys it touched, their
before and after states, the tips it consumed and its effects. Use the transaction ID to identify a transaction.

For our pair, the seat can lead to both IDs. Bob's private booking leads to Bob's ID. This is a report of competing
winning decisions. It can't tell us whether the printer worked or the client received the last packet. The earlier case
where Bob definitely aborted doesn't create two winners.

These are logical key examples. Internal database addresses have a separate indexing scheme. Sharing the engine code
between a SQL service and a Redis service doesn't put two separate databases in the same namespace.

A later change that depends on a booking can resolve the competition for reporting purposes. Choosing Alice can settle
the seat while the application still has a right to discover the conflict. When the report independently preserves what
the application needs, the original binds can cease to be necessary for this purpose. The discovery obligation itself
has to remain covered for its promised lifetime.

#### I wrote both documents. Am I done?

Pretend you don't have Bob's transaction ID. Try finding Bob's conflict from a directory that doesn't list a single
affected key.

For a concrete example take one shared key, two transactions and four yes-or-no questions.

| Question                                 | After publishing just the documents | After complete publication |
|------------------------------------------|-------------------------------------|----------------------------|
| Can I read Alice's document by ID?       | Yes                                 | Yes                        |
| Can I read Bob's document by ID?         | Yes                                 | Yes                        |
| Does the seat index give me both IDs?    | No                                  | Yes                        |
| Does the directory give me the seat key? | No                                  | Yes                        |

A retry reads the first two answers. If they're both yes, it returns immediately. How many times will we have to retry
to make this conflict discoverable from the directory?

Forever won't do it. The first retry leaves the table unchanged. Every subsequent retry sees the same two answers and
makes the same decision. That's induction again.

Now consider a pass that successfully supplies each missing part. The four answers all become yes. Doing that twice
leaves them all yes. We can check this for all sixteen possible starting combinations. We're counting whether each link
works. We haven't promised a particular list length, or that a repair will ever get to run.

#### Four questions for the owner of any interface

1. **Existence.** Did enough information survive to distinguish the histories?
2. **Access.** Can the consumer get it starting with what we told them they'd know?
3. **Meaning.** Can they tell what it proves and which transaction it belongs to?
4. **Progress.** Under the agreed operating conditions, can they finish in the time or manner we promised?

A directory lookup and a lookup by known ID test different promises. Likewise, returning an error for missing evidence
may prevent us from selling a seat twice. It still fails a promise to return the correct booking when that evidence
should have been available.

### 10. What survives a restart?

I write Alice's booking and get a definite success. I close my disk-backed database successfully. I reopen it. The
booking should be there even if I never read it before closing.

To see why the qualifications matter, change one word. I **unplug** my database.

Does the same proof work?

Start with a disk containing zero. In one execution I acknowledge a write of one, then lose power before leaving any
recoverable evidence of the write. In a second execution there's no write and I lose power. Restart with just the disk.
What input would let the recovery code return one in the first execution and zero in the second?

There isn't one. A promise that covers this power failure would require us to ensure the two disks, or some other
information available at recovery, could distinguish those executions.

#### Write down what survived

**Durability** says which promises I can still rely on after specified failures or shutdowns. Let $B$ be the set of
events we cover. For each event $b$, let $P_b$ be all the facts the recovering node can establish. Let $Q_d$ be the
questions we've promised to answer across this boundary.

$$
\forall b\in B,\quad\operatorname{Ready}_h(P_b,Q_d).
$$

Pick any covered event, take what survives and run the test from §3. Does the evidence still fit the actual history?
Does it rule out every wrong answer we promised to distinguish?

Derive the list of questions from what we told the caller **before** looking at what the writer happened to save.
Otherwise, dropping a booking from disk and dropping it from the test would appear to be a perfectly successful restart.

The list can include a promise Dana made earlier about which transactions Dana would refuse. If the same identity
resumes that responsibility, it has to recover the constraint or establish that the responsibility ended.

A memory-only cache and a disk-backed database can use the same graph engine. The configured service determines what
belongs in $B$ and $Q_d$. A promise about successful orderly shutdown covers that event. Extending it to power loss at
the instant a write is acknowledged requires the recovery test to hold at that earlier point.

#### What should the writer follow?

**Eviction** drops a copy from memory. For a database that still owes the answer, eviction has to leave a way to get the
information back. Reclamation can retire the information itself when the remaining promises allow it.

Return to Alice's bind. The booking still owns its projection. The seat now starts at a state snapshot. Assume all other
uses of the old seat projection have ended.

Should the disk writer follow the bind's reference to that old seat record?

| What happened                                 | What shutdown owes us                                                     |
|-----------------------------------------------|---------------------------------------------------------------------------|
| The booking still relies on an earlier record | Include it or sufficient replacement evidence in the recoverable history. |
| The seat legitimately released its projection | Respect that boundary even though the booking still owns the shared bind. |
| We lost a record that was still essential     | Report the failure. A successful durable close would be false.            |

Following every reference in memory can fail on a legitimately retired record. Ignoring every missing record can
silently lose a live booking. Ownership tells the writer which work it accepted.

#### Am I closed yet?

You call `Close()`. I set a flag saying the store is closed to new work. I start writing to disk. A second caller sees
the flag and returns success. The disk write fails.

The flag was right the entire time.

When success promises persistence, every caller getting success is entitled to rely on it. A concurrent caller can wait
for the outcome. A repeat can return that outcome. An interface could explicitly decline to give the second caller a
result. The promise fails if the caller is told synchronization succeeded merely because it started.

The same applies to a service wrapping the engine. If it forgets the first failure when it discards the engine object,
its own next call to `Stop()` might claim a success nobody established.

### 11. Who owns the promise?

When a test fails, start with the answer the caller was entitled to get. Find the agent promising that answer. Then work
backwards through the promises that agent used. The last column lists guarantees the agent must never offer on the
strength of the middle column alone. A stronger promise needs its own justification.

| Agent               | What it offers and to whom                                                     | Never infer that…                                    |
|---------------------|--------------------------------------------------------------------------------|------------------------------------------------------|
| Membership          | The participants in scope for the replication code                             | Every member is reachable or serves this key.        |
| Subscription        | Responsibility for a key, advertised to peers after accounting for the handoff | No change can arrive during bootstrap.               |
| Routing             | Likely sources for acquisition                                                 | The requested record is there.                       |
| Acquisition         | A checked record for the requesting operation                                  | Every participating key must own it.                 |
| Vertex pool         | Temporary protection to a pin holder                                           | Release removes the record immediately.              |
| Closure             | Required dependencies secured for the publisher                                | Every record encountered belongs to this key.        |
| Frontier publisher  | Supported starting tips for readers                                            | No smaller set would work.                           |
| Horizon             | Eligibility of a bind for a reader under the visibility rules                  | That bind wins.                                      |
| Transaction context | The agreed view for the adapter                                                | Repeating reads prevents write skew.                 |
| Adapter             | A command result and the checks its meaning requires                           | The final stored value proves the reply was correct. |
| Admission           | Permission to issue an attempt under the selected rules                        | The attempt will commit.                             |
| Certifier           | An assessment using the applicable competition and responses                   | An open win is sufficient for final success.         |
| Fork choice         | The same decision from equivalent evidence and rules                           | Missing evidence proves there was no competitor.     |

One component can play several roles. When the transaction context asks for a read, it's a consumer of reconstruction.
When the adapter asks for a stable view, the same context is a provider. Following the two arrows from §1 keeps those
roles separate.

#### After the decision

| Agent                     | What it offers and to whom                                            | Never infer that…                                        |
|---------------------------|-----------------------------------------------------------------------|----------------------------------------------------------|
| Reconstruction            | The answer for the reader's view and supplied starting tips           | A later index lookup can silently replace those tips.    |
| Verdict publisher         | Evidence of a decision to consumers who can use it                    | Every sibling key already has it.                        |
| Compaction                | A summary covering specified history for future consumers             | Every question about that history has been answered.     |
| Replication               | A delivery attempt and the responses actually obtained for the sender | A silent peer refused the update.                        |
| Acknowledging participant | Its own stated constraint to the party relying on it                  | Other participants made the same promise.                |
| Conflict reporter         | A way for the application to discover incompatible wins               | The application saw the report or remedied the conflict. |
| Progress tracking         | Bounds and witnesses for the specified consumers and uses             | Every dependency on a different key has ended.           |
| Reclamation               | Preservation of continuing claims during any release                  | Reclamation will run at all.                             |
| Storage                   | Recoverable answers for the agreed events and identity                | Every acknowledged write survives sudden power loss.     |

#### A change I should be able to make without telling you

Suppose I replace an engine that keeps every effect it sees with one that discards history at the earliest legal
opportunity.

Both have to give Alice the booking we promised her. Both have to honor the same established decisions. Both have to
expose a reportable conflict. We might see very different memory use, different walks through the graph and different
choices where either choice was legal.

If your code breaks because it could always find a retired effect in the first implementation, show me the promise that
kept it there.

If the second implementation released the only evidence that Bob lost, I can show you the promise it broke. Ask it for
Bob's booking.

### 12. What have we actually proved?

The companion file [`SwytchPromises.lean`](SwytchPromises.lean) contains proofs you can check with Lean 4.19.0 and its
standard library.

```sh
lean -DwarningAsError=true SwytchPromises.lean
```

Lean checks that a conclusion follows from its stated assumptions. If we leave a customer out of the list of people we
promised to serve, Lean can prove we serve every customer on the list.

#### Read one proof with me

Search for `namespace Fork`. In that example the shared key is `x`, Bob's private key is `z` and `B` is Bob's bind. The
two histories from §8 fit in a boolean. Did Bob survive?

Start with `same_x`. Both histories give us the same seat assignment. Now look at `unknown_z`. With only the seat
assignment and Bob's bind, the model can't tell which booking to return. The proof supplies both histories and asks any
proposed answer to agree with both.

Next read `ready_iff`. The suffix `iff` means “if and only if.” In this example we can answer both questions precisely
when the original competition evidence or an applicable verdict remains available. Finally `stale_checks` uses that
result three times. Drop either source by itself and the check passes. Drop both and it fails.

To use this result in a code review, find what the engine is using as each source. Check whether both example histories
are possible, whether another source exists, and what keeps the last usable source from disappearing. None of those
facts comes from the boolean.

#### How many times did we walk it?

In `Closure`, let $D$ count requests to explore one vertex during one uninterrupted stay in memory. Let $N$ count
successful claims to do the exploration. A claim is an indivisible check and update. The first request claims the work.
All later requests see the claim. With no requests there are no claims.

$$
N=\mathbf 1[D>0].
$$

The brackets give us one if the test is true and zero otherwise. This is a performance property of this implementation
strategy. It says nothing about whether the claimant finished or which keys must acquire ownership. A different engine
could explore the vertex twice and keep every protocol promise.

#### Proof index

All 61 public theorems below are in the `Swytch` namespace. The two private helper proofs are checked with them. Use the
names in the right column to find the corresponding examples.

| Claim                                                | Checked statements                                                                                                                                      |
|------------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------|
| Same input, different required support               | `cannot_decide`, `receipt_alone`                                                                                                                        |
| Answering from evidence                              | `separation_iff`, `incompatible`                                                                                                                        |
| Restricting legal choices                            | `Choice.refine`, `Choice.strict_refinement`, `Choice.fixed`, `Choice.using_constraint`                                                                  |
| Preserving an answer over several steps              | `preserve`, `every_prefix`, `unique_answer`                                                                                                             |
| Forgetting everything and the cache example          | `Duty.erase_all`, `Duty.cache_or_store`                                                                                                                 |
| Keeping live promises covered                        | `Duty.covered`, `Duty.cannot_erase`, `Duty.promised`                                                                                                    |
| Protection, claiming work and accepting ownership    | `handoff`, `Closure.first_claim_wins`, `Closure.discovery_count`, `Closure.once_iff_requested`, `Closure.adoption_neutral`, `Closure.adoption_recorded` |
| Stable answers and one common view                   | `View.common_cut_iff`, `View.repeats_without_common_cut`                                                                                                |
| Publication, encounter order and repeated close      | `Publication.horizon`, `Publication.first_wins`, `Publication.started_alone`                                                                            |
| The history named by one vertex and a valid boundary | `History.identified`, `Boundary.valid_iff`                                                                                                              |
| Preserving a bit and its winner                      | `Summary.verdict_alone`, `Summary.ready_iff`, `Summary.replacement_iff`, `Summary.chain`                                                                |
| Additional starting points and a bypassing branch    | `add_projection`, `Coverage.common_bypass`, `Coverage.observed_fits`, `Coverage.snapshot_alone`                                                         |
| Accounting for both paths                            | `Coverage.path_cover`, `Coverage.both_paths`                                                                                                            |
| Stopping, safe release and least cost                | `Evidence.stop`, `Evidence.release_iff`, `Evidence.least_walk`                                                                                          |
| Safety without a reclamation schedule                | `idle`, `no_schedule`                                                                                                                                   |
| Delayed evidence and simultaneous releases           | `Fork.same_x`, `Fork.unknown_z`, `Fork.ready_iff`, `Fork.legal_iff`, `Fork.delay_then_release`, `Fork.stale_checks`                                     |
| A common bound and a missing consumer                | `Progress.greatest_common`, `Watermark.local_only`                                                                                                      |
| Applying sound watermarks                            | `Watermark.below`, `Watermark.release`                                                                                                                  |
| Majorities and missing replies                       | `Reply.majority_gap`, `Reply.missing_reply`                                                                                                             |
| Shared support and the duration of a promise         | `Admission.safe_exclusion`, `Admission.intersection_alone`                                                                                              |
| Why a winning value can't establish a conflict       | `Admission.winner_alone`                                                                                                                                |
| Incomplete and complete discovery paths              | `Exposure.shortcut_stalls`, `Exposure.complete_pass`                                                                                                    |

#### What the engine still has to demonstrate

This appendix compares the contract with [engine pull request 44](https://github.com/swytchdb/engine/pull/44), revision
`7107fd8` of `optimizations`, and adapter revision `752cb9b`. The links pin the exact source reviewed. These are source
observations and proposed experiments. The examples below are tests a reviewer can run against the code.

**Before emission.**
The [SafeMode precheck](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/context.go#L1334-L1358)
tests regional reachability, then starts establishing subscriptions.
The [subscriber collection](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/subscribers.go#L195-L218)
gathers distinct peers across affected keys.
The [transaction path](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/context.go#L1471-L1488)
freezes that list by recording it on the bind. Where is the majority of affected subscribers established before
emission?

Run the five-node example from §9 with a fully established subscription. Observe whether a bind is emitted. A later
error to the client would leave that question unanswered. The different counts alone don't show that the full path
permits emission.

**During the
wait.** [The response check](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/subscribers.go#L220-L238)
permits certification with replies missing if the origin has a regional majority and the missing peers have all been
declared
dead. [The decision path](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/context.go#L1678-L1727)
can record a win with subscribers outstanding.
The [outstanding list](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/subscribers.go#L242-L310)
can include unanswered participants from earlier competitions. It needn't identify a failure during this particular
wait.

Start fully connected. Let one subscriber's response reach another participant, withhold it from the origin, then let
the origin lose contact. Repeat with the subscriber already unreachable at admission. Record the frozen subscriber list,
the responses seen at each node, the decision and the client reply. For the transition into UnsafeMode described in §9,
require an ambiguous reply. For any definite SafeMode success, challenge it with a competitor already in flight.

**What the ACK constrains.**
The [admission check](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/context.go#L1365-L1379)
explicitly accounts for a hidden bind that may already have received this node's
response. [Final validation](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/context.go#L1504-L1536)
rechecks the frontier before publication. Test both a fresh competitor and one that was already running when the node
responded. Repeat across eviction and a covered restart.

**After the decision.**
A [verdict publication error](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/context.go#L1787-L1828)
can overwrite the decision used for local completion and visibility. Interrupt publication after certification. Compare
the certified fact, what can still be reconstructed and the response.
The [MySQL mapping](https://github.com/swytchdb/swytch/blob/752cb9b3605c2217dd0ce6f8eaae466371a6950b/mysql/txn.go#L213-L225)
distinguishes an unknown outcome from a deadlock.
The [Redis mapping](https://github.com/swytchdb/swytch/blob/752cb9b3605c2217dd0ce6f8eaae466371a6950b/redis/command_execution.go#L9-L20)
uses `AMBIGUOUS`. A caller's uncertainty doesn't erase evidence peers already received.

**Without a bind.**
The [standalone path](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/context.go#L1225-L1306)
can skip waiting if the filters indicate no other owner. Otherwise it can log a failed wait after publishing locally and
return success. Check explicit refusals separately from peers that stopped responding.

#### What can the reader actually see?

**Which view?** The
MySQL [session](https://github.com/swytchdb/swytch/blob/752cb9b3605c2217dd0ce6f8eaae466371a6950b/mysql/session.go#L63-L95)
selects
an [isolation policy](https://github.com/swytchdb/swytch/blob/752cb9b3605c2217dd0ce6f8eaae466371a6950b/mysql/policy.go#L92-L108).
Its [transaction constructor](https://github.com/swytchdb/swytch/blob/752cb9b3605c2217dd0ce6f8eaae466371a6950b/mysql/txn.go#L92-L105)
accepts a transaction-wide view for Repeatable Read and Serializable. It refuses the other two policies at this
revision. Here the two supported policies differ in what ordinary reads record for certification. Both select the
transaction view.

The
engine's [transaction snapshot](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/transaction_snapshot.go#L122-L157)
compares a record's time with the transaction boundary using a range of possible differences. When the range straddles
the boundary, this code includes the record and remembers the choice.
A [live read](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/snapshot_batch.go#L86-L105)
can remember a bind's visibility on first inspection. These mechanisms answer different questions.

Run the transfer from §6. Read Alice, complete the transfer, then access Bob for the first time in the same transaction.
Check the returned balances. A test that simply reads Alice twice misses the difference.

**When is a bind
usable?** [Remote ingestion](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/effect.go#L1307-L1320)
registers visibility before installing projections.
The [local path](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/context.go#L1548-L1592)
updates the index first and registers with the horizon later on the path that waits for replies. Establish what an
ordinary reader can observe in between. Check the ordering and the returned value separately.

[Remote registration](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/effect.go#L1608-L1618)
also schedules
a [fallback](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/horizon.go#L85-L96).
The [group operation](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/horizon.go#L229-L281)
can release several binds. Test both. A released bind becomes visible and usable. Check the value through
reconstruction.

**Do the same facts always yield the same
result?** [Response merging](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/evidence.go#L77-L97)
treats contradictory decisions as
ambiguous. [Reconstruction](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/snapshot.go#L311-L353)
can keep the first of two equally authoritative contradictory verdicts and log a warning.

Try them in both orders. Keeping the first gives opposite answers. If the combination is impossible in a valid history,
establish the invariant and handle its violation. If it's possible, a reader needs a rule that justifies its answer
independently of arrival order. The source establishes the difference between the two handlers. It doesn't establish
that a legal execution delivers the contradictory pair.

#### What can still be recovered?

**Two keys.**
The [snapshot search](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/dag.go#L1118-L1141)
compares the stopping points contributed by dependency
paths. [Reclamation](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/dag.go#L861-L900)
checks for sibling projections owned
locally. [Temporal bounds](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/history_watermark.go#L412-L439)
can cover peers that don't subscribe to that key.

Run the delayed-verdict example with a participant that serves only Bob's booking. Exchange real progress information.
Allow compaction. Check what protects the evidence before reading. Require both `GetSnapshot` and `GetSnapshots` to
return the right value while the verdict is in transit. Once independent support arrives, exercise release in the test
harness and read again. Nobody promised a deadline.

**Conflict
reporting.** [Reconstruction](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/snapshot.go#L2223-L2254)
requests a report when it encounters a reportable pair.
The [publisher](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/conflicts.go#L180-L292)
writes documents, indexes and directory in separate steps. When both documents exist it can return before checking
either list.
The [existing tests](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/conflicts_test.go#L100-L246)
illustrate the layout and duplicate notifications.

Interrupt after each step. Retry, then start with the directory alone. The examples in §9 follow
the [engine's addresses](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/conflicts.go#L294-L319)
and the
adapter's [list](https://github.com/swytchdb/swytch/blob/752cb9b3605c2217dd0ce6f8eaae466371a6950b/redis/list/core.go#L542-L570)
and [JSON](https://github.com/swytchdb/swytch/blob/752cb9b3605c2217dd0ce6f8eaae466371a6950b/redis/json/core.go#L154-L238)
readers.
The [reporting rules](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/conflicts.go#L73-L159)
also check whether later changes resolved the conflict. The early return explains how the publishing routine can miss a
repair. Test whether any other path supplies it.

**Shutdown.** [Engine.Close](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/effects/effect.go#L1943-L1971)
sets the closed flag before synchronization. A second call can return success during synchronization or after a failure.
The [runtime wrapper](https://github.com/swytchdb/engine/blob/7107fd8f595daf3e4a398854e43c98388a2eabf4/beacon/runtime.go#L406-L426)
clears its engine reference even on failure. Hold synchronization open, issue a second close, force a failure and repeat
both calls. Also reopen after a successful close with a key nobody has read.

#### One last question for the test

If your test fails because I didn't follow a particular edge, show me the question I can no longer answer. If your test
passes because I returned an error, show me where I promised you an error was good enough.

And if your test requires reclamation to have run by Thursday, find the agent that promised Thursday.

[pt]: https://markburgess.org/PromiseMethod.pdf "Mark Burgess, Some Notes About Promise Theory and How to Apply It to Systems (2015), chapters 1 and 2"
