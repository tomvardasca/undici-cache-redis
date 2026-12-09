---- MODULE Versions ----
\* The version of a group in lib/tracking-cache.ts (version(), deleteGroup()
\* and clear()).
\*
\* A lookup reads the version of its group when it starts and only remembers
\* its result if the version is the same when the reply arrives. This is
\* safe if the version of a group changes whenever the group is invalidated.
\* The map of the last invalidation of each group is bounded: when it is
\* full it is emptied, and `clearedAt` then changes the version of every
\* group.
\*
\* Tracking.tla and Lookup.tla use the result: an invalidation of a group
\* makes the lookups of that group that are in flight forget their result.
EXTENDS Naturals, FiniteSets

CONSTANTS
  Groups,      \* the URLs
  MaxEntries,  \* the bound of the map (10 000 in the code)
  MaxSteps,    \* bounds the counter, to keep the model finite
  Bug          \* "none", or the name of a mistake the model must catch

VARIABLES
  invalidations,  \* #invalidations
  groupInv,       \* #groupInvalidations, 0 for a group that is not in the map
  clearedAt,      \* #clearedAt
  watched,        \* the group of a lookup in flight, or "none"
  captured,       \* the version that lookup read when it started
  touched         \* whether its group was invalidated since

vars == <<invalidations, groupInv, clearedAt, watched, captured, touched>>

Max(a, b) == IF a > b THEN a ELSE b

Version(g) == Max(clearedAt, groupInv[g])

InMap == {g \in Groups : groupInv[g] > 0}

Init ==
  /\ invalidations = 0
  /\ groupInv = [g \in Groups |-> 0]
  /\ clearedAt = 0
  /\ watched = "none"
  /\ captured = 0
  /\ touched = FALSE

\* A lookup starts
Start(g) ==
  /\ watched = "none"
  /\ watched' = g
  /\ captured' = Version(g)
  /\ touched' = FALSE
  /\ UNCHANGED <<invalidations, groupInv, clearedAt>>

\* Its reply arrives
Finish ==
  /\ watched /= "none"
  /\ watched' = "none"
  /\ UNCHANGED <<invalidations, groupInv, clearedAt, captured, touched>>

\* deleteGroup()
DeleteGroup(g) ==
  LET full == Cardinality(InMap) >= MaxEntries /\ Bug /= "mapKeepsGrowing"
      last == invalidations + (IF full THEN 2 ELSE 1)
  IN
  /\ last <= MaxSteps
  /\ groupInv' = [h \in Groups |-> IF h = g THEN last ELSE (IF full THEN 0 ELSE groupInv[h])]
  /\ clearedAt' = (IF full /\ Bug /= "resetKeepsVersions" THEN invalidations + 1 ELSE clearedAt)
  /\ invalidations' = last
  /\ touched' = (touched \/ watched = g)
  /\ UNCHANGED <<watched, captured>>

\* clear()
Clear ==
  /\ invalidations + 1 <= MaxSteps
  /\ groupInv' = [g \in Groups |-> 0]
  /\ clearedAt' = invalidations + 1
  /\ invalidations' = invalidations + 1
  /\ touched' = (touched \/ watched /= "none")
  /\ UNCHANGED <<watched, captured>>

Next ==
  \/ \E g \in Groups : Start(g) \/ DeleteGroup(g)
  \/ Finish
  \/ Clear

Spec == Init /\ [][Next]_vars

\* A lookup whose group was invalidated sees another version
VersionChanges == (watched /= "none" /\ touched) => Version(watched) /= captured

\* The map stays within its bound
MapIsBounded == Cardinality(InMap) <= MaxEntries
====
