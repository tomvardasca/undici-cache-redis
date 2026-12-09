---- MODULE Lookup ----
\* The variants of one URL: ucvSetEntry and findEntry() of lib/entries.ts,
\* and what get() of lib/valkey-cache-store.ts remembers of a lookup.
\*
\* The URL has three variants for one method: G has no Vary, A1 and A2 vary
\* on a header `a` with the values 1 and 2. A request has a = 1 or a = 2, so
\* it matches G and one of A1 and A2, and the more specific A wins.
\*
\* The server keeps the variants as fields of one hash, and in the field
\* `names` the sets of Vary header names of the variants written ("" for G,
\* "a" for A1 and A2). A store guesses the fields of a request from the sets
\* of names it saw before (`known`, bounded), reads them and `names` with
\* one command, and reads the fields of the sets it did not know with a
\* second command. A store runs several lookups at once.
\*
\* Tracking is ideal here: a change of the key empties the store's memory
\* and makes the lookups in flight forget their result at once. Tracking.tla
\* checks how close the store gets to that. A field that expires is not a
\* change of the key: the store checks deleteAt itself.
\*
\* What is checked:
\*  - NamesComplete: `names` lists the names of every live variant.
\*  - LookupsAreRight: a lookup that ran while nothing changed returns the
\*    most specific live variant of its request, or nothing if there is none.
\*  - MemoryIsRight: a variant in memory that matches a request is the most
\*    specific live variant for that request, and a remembered miss means
\*    that nothing is cached for the URL.
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
  MaxKnown,  \* how many sets of names a store keeps (8 in the code)
  Lookups,   \* the lookups a store can have in flight
  Requests,  \* the values of the header `a` that requests have: 1, 2 or both
  Bug        \* "none", or the name of a mistake the model must catch

VARIABLES
  live,      \* the variants on the server
  names,     \* the `names` field. Empty: there is no key.
  known,     \* #knownNames, oldest first
  memory,    \* the variants in the tracking cache
  miss,      \* the tracking cache remembers that the URL has nothing
  lookup,    \* per lookup: [pc, r, cand, vals, listed, valid, stable]
  lookupOk   \* no lookup returned a wrong result so far

vars == <<live, names, known, memory, miss, lookup, lookupOk>>

NamesOf(f) == IF f = "G" THEN "" ELSE "a"
Count(n) == IF n = "" THEN 0 ELSE 1
\* entryField(): the field a request has for a set of names
Field(n, r) == IF n = "" THEN "G" ELSE (IF r = 1 THEN "A1" ELSE "A2")
Matches(f, r) == f = "G" \/ f = Field("a", r)
Variants == {"G"} \union {Field("a", r) : r \in Requests}
Best(r) == IF Field("a", r) \in live THEN Field("a", r) ELSE (IF "G" \in live THEN "G" ELSE "none")

Range(s) == {s[j] : j \in 1..Len(s)}
Without(s, n) == SelectSeq(s, LAMBDA x : x /= n)
Trim(s) == IF Len(s) > MaxKnown THEN SubSeq(s, Len(s) - MaxKnown + 1, Len(s)) ELSE s
\* The names of a set, in the order they are listed
AsSeq(S) == (IF "" \in S THEN <<"">> ELSE <<>>) \o (IF "a" \in S THEN <<"a">> ELSE <<>>)

Idle == [pc |-> "idle", r |-> 1, cand |-> <<>>, vals |-> <<>>, listed |-> {}, valid |-> FALSE, stable |-> FALSE]

Init ==
  /\ live = {}
  /\ names = {}
  /\ known = <<"">>
  /\ memory = {}
  /\ miss = FALSE
  /\ lookup = [i \in Lookups |-> Idle]
  /\ lookupOk = TRUE

\* The key changed: the server tells the store, see the note on tracking
Changed(lk) == [i \in Lookups |-> [lk[i] EXCEPT !.valid = FALSE, !.stable = FALSE]]
Disturbed(lk) == [i \in Lookups |-> [lk[i] EXCEPT !.stable = FALSE]]

\* What ucvSetEntry leaves in `names` after it stored or removed a field.
\* HLEN counts the variants and the `names` field.
NamesAfter(f, liveAfter) ==
  LET hlen == Cardinality(liveAfter) + (IF names = {} THEN 0 ELSE 1)
  IN IF hlen <= 2 THEN {NamesOf(f)} ELSE names \union {NamesOf(f)}

\* ucvSetEntry stores a variant. `stale`: HLEN also counts fields that
\* expired and that the server did not remove yet, so `names` is not reset.
Write(f, stale) ==
  /\ live' = live \union {f}
  /\ names' = (IF stale THEN names \union {NamesOf(f)} ELSE NamesAfter(f, live \union {f}))
  /\ memory' = {}
  /\ miss' = FALSE
  /\ lookup' = Changed(lookup)
  /\ UNCHANGED <<known, lookupOk>>

\* ucvSetEntry with a deleteAt that is already past on the server's clock:
\* HSETEX stores nothing and removes the variant that was there
WriteExpired(f) ==
  /\ live' = live \ {f}
  /\ names' = (IF Bug = "expiredWriteResetsNames" THEN NamesAfter(f, live \ {f}) ELSE names)
  /\ memory' = {}
  /\ miss' = FALSE
  /\ lookup' = Changed(lookup)
  /\ UNCHANGED <<known, lookupOk>>

\* HDEL of a variant: deleteKeys(), a purge, the manager
Delete(f) ==
  /\ f \in live
  /\ live' = live \ {f}
  /\ memory' = {}
  /\ miss' = FALSE
  /\ lookup' = Changed(lookup)
  /\ UNCHANGED <<names, known, lookupOk>>

\* A variant expires. The store drops it from memory by its deleteAt.
Expire(f) ==
  /\ f \in live
  /\ live' = live \ {f}
  /\ memory' = memory \ {f}
  /\ lookup' = Disturbed(lookup)
  /\ UNCHANGED <<names, known, miss, lookupOk>>

\* The key goes: delete(), eviction, or its expiration after the last variant
KeyGone ==
  /\ names /= {}
  /\ live' = {}
  /\ names' = {}
  /\ memory' = {}
  /\ miss' = FALSE
  /\ lookup' = Changed(lookup)
  /\ UNCHANGED <<known, lookupOk>>

\* get() that memory can't answer sends HMGET key names <fields of known>
Start(i, r) ==
  /\ lookup[i].pc = "idle"
  /\ ~miss
  /\ ~\E f \in memory : Matches(f, r)
  /\ lookup' = [lookup EXCEPT ![i] =
       [pc |-> "sent", r |-> r, cand |-> known, vals |-> <<>>, listed |-> {}, valid |-> TRUE, stable |-> TRUE]]
  /\ UNCHANGED <<live, names, known, memory, miss, lookupOk>>

\* The server answers the first or the second command of a lookup
ServerRuns(i) ==
  /\ lookup[i].pc \in {"sent", "sentMore"}
  /\ LET l == lookup[i]
         asked == SubSeq(l.cand, Len(l.vals) + 1, Len(l.cand))
         found == [j \in 1..Len(asked) |-> Field(asked[j], l.r) \in live]
     IN lookup' = [lookup EXCEPT ![i] =
          [l EXCEPT !.vals = l.vals \o found,
                    !.listed = (IF l.pc = "sent" THEN names ELSE l.listed),
                    !.pc = (IF l.pc = "sent" THEN "reply" ELSE "replyMore")]]
  /\ UNCHANGED <<live, names, known, memory, miss, lookupOk>>

\* The names of the candidate that findEntry() picks: a value was returned
\* for it and no other candidate with a value has more names
BestNames(cand, vals) ==
  LET n == IF Len(cand) < Len(vals) THEN Len(cand) ELSE Len(vals)
  IN IF \E j \in 1..n : vals[j] /\ cand[j] = "a" THEN "a"
     ELSE (IF \E j \in 1..n : vals[j] THEN "" ELSE "none")

\* The end of findEntry() and of get(), with the candidates `cand` and the
\* sets of names `knownNow` the store knows at this point
Finishes(i, cand, knownNow) ==
  LET l == lookup[i]
      best == BestNames(cand, l.vals)
      entry == IF best = "none" THEN "none" ELSE Field(best, l.r)
      \* The variant expired since the server returned it
      result == IF entry \in live THEN entry ELSE "none"
      mostNames == IF "a" \in l.listed THEN 1 ELSE 0
      mostSpecific == best /= "none" /\ Count(best) >= mostNames
      touched == IF best = "none" THEN knownNow ELSE Append(Without(knownNow, best), best)
  IN
  /\ known' = (IF Bug = "neverForgetsNames" THEN touched ELSE Trim(touched))
  /\ memory' = (IF l.valid /\ result /= "none" /\ (mostSpecific \/ Bug = "remembersLessSpecific")
                THEN memory \union {result} ELSE memory)
  /\ lookupOk' = (lookupOk /\ (l.stable => result = Best(l.r)))
  /\ lookup' = [lookup EXCEPT ![i] = Idle]
  /\ UNCHANGED <<live, names, miss>>

\* The candidates of a lookup when its first reply arrives. The fix of a
\* race: they are the sets of names the lookup was sent with, whatever other
\* lookups did to `known` since.
Candidates(i) == IF Bug = "sharesKnownNames" THEN known ELSE lookup[i].cand
Unknown(i) == AsSeq(lookup[i].listed \ Range(Candidates(i)))
KnownNow(i) == known \o AsSeq(lookup[i].listed \ Range(known))

\* The first reply has no `names`: nothing is cached for the URL
ReplyNoKey(i) ==
  /\ lookup[i].pc = "reply"
  /\ lookup[i].listed = {}
  /\ miss' = (miss \/ lookup[i].valid)
  /\ lookupOk' = (lookupOk /\ (lookup[i].stable => Best(lookup[i].r) = "none"))
  /\ lookup' = [lookup EXCEPT ![i] = Idle]
  /\ UNCHANGED <<live, names, known, memory>>

\* The first reply lists only sets of names the lookup asked for
ReplyComplete(i) ==
  /\ lookup[i].pc = "reply"
  /\ lookup[i].listed /= {}
  /\ Unknown(i) = <<>>
  /\ Finishes(i, Candidates(i), KnownNow(i))

\* The first reply lists sets of names that are new: a second command reads
\* their fields
ReplyIncomplete(i) ==
  /\ lookup[i].pc = "reply"
  /\ lookup[i].listed /= {}
  /\ Unknown(i) /= <<>>
  /\ known' = KnownNow(i)
  /\ lookup' = [lookup EXCEPT ![i] = [lookup[i] EXCEPT !.cand = Candidates(i) \o Unknown(i), !.pc = "sentMore"]]
  /\ UNCHANGED <<live, names, memory, miss, lookupOk>>

\* The reply of the second command arrives
SecondReply(i) ==
  /\ lookup[i].pc = "replyMore"
  /\ Finishes(i, lookup[i].cand, known)

Next ==
  \/ \E f \in Variants, stale \in BOOLEAN : Write(f, stale)
  \/ \E f \in Variants : WriteExpired(f) \/ Delete(f) \/ Expire(f)
  \/ KeyGone
  \/ \E i \in Lookups, r \in Requests : Start(i, r)
  \/ \E i \in Lookups : ServerRuns(i) \/ ReplyNoKey(i) \/ ReplyComplete(i) \/ ReplyIncomplete(i) \/ SecondReply(i)

Spec == Init /\ [][Next]_vars

NamesComplete == \A f \in live : NamesOf(f) \in names

LookupsAreRight == lookupOk

MemoryIsRight ==
  /\ \A f \in memory, r \in Requests : Matches(f, r) => f = Best(r)
  /\ miss => (live = {} /\ memory = {})

\* A lookup that waits for its second reply can hold one more
KnownIsBounded ==
  (\A i \in Lookups : lookup[i].pc \notin {"sentMore", "replyMore"}) => Len(known) <= MaxKnown
====
